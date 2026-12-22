import asyncio
import logging
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Iterable
from enum import StrEnum
from functools import partial
from typing import Any, cast

from aiostream.stream import chain
from datashare_python.dependencies import lifespan_es_client, lifespan_worker_config
from datashare_python.objects import (
    DatashareLanguage,
    Document,
    Language,
    Translation,
    WorkerPaths,
)
from datashare_python.types_ import AsyncProgressRateHandler
from datashare_python.utils import (
    ActivityWithProgress,
    activity_defn,
    config_cache_key,
    publish_and_consume,
    to_raw_async_progress,
    update_manifests,
)
from elasticsearch.helpers import async_bulk
from icij_common.es import (
    ASC,
    DOC_CONTENT,
    DOC_CONTENT_TRANSLATED,
    DOC_EXTRACTION_LEVEL,
    DOC_LANGUAGE,
    DOC_ROOT_ID,
    ES_DOCUMENT_TYPE,
    HITS,
    ID_,
    QUERY,
    SOURCE,
    ESClient,
    ESSort,
    and_query,
    has_id,
    has_type,
)
from icij_common.iter_utils import before_and_after, once

from .config import TranslationWorkerConfig
from .dependencies import lifespan_sentence_splitter_cache, lifespan_translator_cache
from .objects import (
    SentenceBatcher,
    SentenceSplitterConfig,
    TranslationArgs,
    TranslationManifestEntry,
    TranslatorConfig,
)
from .processors import SentenceSplitter, Translator

logger = logging.getLogger(__name__)

DocId = str
Batch = list[DocId]


_DOC_CONTENT_TEXT_LENGTH = "contentTextLength"


class Activity(StrEnum):
    LOAD_WORKER_CONFIG = "translation.worker-config"
    CREATE_TRANSLATION_BATCHES = "translation.create-translation-batches"
    TRANSLATE_DOCS = "translation.translate-docs"


class TranslationActivities(ActivityWithProgress):
    @activity_defn(name=Activity.LOAD_WORKER_CONFIG)
    async def translation_worker_config(self) -> TranslationWorkerConfig:
        logger.info("loading worker configuration...")
        worker_config = cast(TranslationWorkerConfig, lifespan_worker_config())
        return worker_config

    @activity_defn(name=Activity.CREATE_TRANSLATION_BATCHES)
    async def create_translation_batches(
        self, project: str, query: dict[str, Any], max_docs: int | None = None
    ) -> list[tuple[Language, list[Batch]]]:
        es_client = lifespan_es_client()
        worker_config = cast(TranslationWorkerConfig, lifespan_worker_config())
        batch_text_length = worker_config.batch_text_length
        logger.info("creating translation batches...")
        batches = [
            b
            async for b in create_translation_batches_act(
                project,
                query,
                batch_text_length=batch_text_length,
                max_docs=max_docs,
                es_client=es_client,
            )
        ]
        logger.info("translation batches created !")
        return batches

    @activity_defn(name=Activity.TRANSLATE_DOCS)
    async def translate_docs(
        self,
        batches: list[Batch],
        *,
        source: DatashareLanguage,
        target: Language,
        args: TranslationArgs,
        progress: AsyncProgressRateHandler | None = None,
    ) -> int:
        es_client = lifespan_es_client()
        worker_config = cast(TranslationWorkerConfig, lifespan_worker_config())
        logger.debug("loading %s -> %s translator...", source, target)
        translator_factory = partial(
            _load_translator_from_config,
            config=args.config.translator,
            source=source,
            target=target,
            worker_config=worker_config,
        )
        translator_key = config_cache_key(args.config.translator)
        translator_cache = lifespan_translator_cache()
        splitter_config = args.config.sentence_splitter_for(source)
        splitter_factory = partial(
            _load_splitter_from_config, config=splitter_config, language=source
        )
        splitter_key = config_cache_key(splitter_config)
        splitter_cache = lifespan_sentence_splitter_cache()
        with translator_cache.get_or_cache_resource(
            translator_key, translator_factory
        ) as translator:
            logger.debug("loading %s sentence splitter...", source)
            with splitter_cache.get_or_cache_resource(
                splitter_key, splitter_factory
            ) as sentence_splitter:
                logger.info("translating %s batches...", len(batches))
                n_translated = await translate_docs_act(
                    batches,
                    args=args,
                    es_client=es_client,
                    progress=progress,
                    worker_config=worker_config,
                    translator=translator,
                    sentence_splitter=sentence_splitter,
                )
        logger.info("done translating !")
        return n_translated


def _load_translator_from_config(
    config: TranslatorConfig,
    source: DatashareLanguage,
    target: Language,
    worker_config: TranslationWorkerConfig,
) -> Translator:
    translator = Translator.from_config(config)
    translator.load(source, target=target, worker_config=worker_config)
    return translator


def _load_splitter_from_config(
    config: SentenceSplitterConfig, language: DatashareLanguage
) -> SentenceSplitter:
    splitter = SentenceSplitter.from_config(config)
    splitter.load(language)
    return splitter


_TRANSLATION_DOC_SOURCES = [
    DOC_CONTENT,
    DOC_ROOT_ID,
    DOC_LANGUAGE,
    DOC_EXTRACTION_LEVEL,
]
_BATCHING_DOC_SOURCES = _TRANSLATION_DOC_SOURCES[1:] + [_DOC_CONTENT_TEXT_LENGTH]


async def create_translation_batches_act(
    project: str,
    query: dict[str, Any],
    batch_text_length: int = 1000000,
    max_docs: int | None = None,
    es_client: ESClient | None = None,
) -> AsyncGenerator[tuple[DatashareLanguage, list[Batch]], None]:
    # retrieve unprocessed docs
    query = _with_doc_type(query)
    async with es_client.pit(index=project) as pit:
        es_docs = _get_es_docs_by_language(
            es_client, pit, query, source_includes=_BATCHING_DOC_SOURCES
        )
        n_docs = 0
        async for language_docs in es_docs:
            language_batches: list[Batch] = []
            current_batch = []
            current_length = 0
            current_language = None

            async for doc in language_docs:
                if max_docs is not None and n_docs >= max_docs:
                    break
                n_docs += 1
                doc_id: str = doc[ID_]
                doc_length = doc[SOURCE][_DOC_CONTENT_TEXT_LENGTH]
                if current_language is None:
                    current_language = DatashareLanguage(doc[SOURCE][DOC_LANGUAGE])
                    logger.debug("creating batches for %s docs...", current_language)

                next_length = current_length + doc_length
                if next_length > batch_text_length:
                    language_batches.append(list(current_batch))
                    current_batch = []

                current_batch.append(doc_id)
                current_length = next_length

            if current_batch:
                language_batches.append(list(current_batch))
            if current_language is None:
                continue
            yield current_language, language_batches
            if max_docs is not None and n_docs >= max_docs:
                return


async def translate_docs_act(
    batches: list[Batch],
    *,
    args: TranslationArgs,
    translator: Translator,
    sentence_splitter: SentenceSplitter,
    worker_config: TranslationWorkerConfig,
    es_client: ESClient,
    progress: AsyncProgressRateHandler | None = None,  # noqa: F821
) -> int:
    # TODO: this should not happen
    es_queue = asyncio.Queue()
    publisher = _translate_and_queue(
        batches,
        es_queue,
        args.project,
        translator,
        sentence_splitter,
        worker_config,
        es_client,
        progress,
        args.config.sentence_batcher,
    )
    publisher = asyncio.create_task(publisher)
    publisher_callback = lambda: es_queue.put_nowait(None)  # noqa: E731
    consumer = asyncio.create_task(
        _write_translations_to_es(
            es_client, queue=es_queue, paths=worker_config.paths, args=args
        )
    )
    n_docs, _ = await publish_and_consume(
        publisher, publisher_callback, consumer=consumer
    )
    return n_docs


# TODO: avoid all the args by passing a poller object that returns docs given batch of
#  ids (rather than passing the client + project)
async def _translate_and_queue(  # noqa: PLR0917
    batches: list[Batch],
    queue: asyncio.Queue,
    project: str,
    translator: Translator,
    sentence_splitter: SentenceSplitter,
    worker_config: TranslationWorkerConfig,
    es_client: ESClient,
    progress: AsyncProgressRateHandler | None = None,  # noqa: F821
    sentence_batcher: SentenceBatcher = SentenceBatcher.BY_LENGTH,
) -> int:
    n_docs = sum(len(b) for b in batches)
    if not n_docs:
        return n_docs
    if progress is not None:
        progress = to_raw_async_progress(progress, max_progress=n_docs)
    source = translator.source
    target = translator.target
    model = translator.registered_name
    translation_factory = partial(
        Translation, source_language=source, target_language=target, translator=model
    )
    match sentence_batcher:
        case SentenceBatcher.BY_LENGTH:
            translate_sentences = _translate_by_length
        case SentenceBatcher.IN_ORDER:
            translate_sentences = _translate_in_order
        case _:
            raise ValueError(f"unsupported sentence batcher {sentence_batcher}")
    seen = 0
    buffer = []
    n_batches = len(batches)
    for batch_i, doc_ids in enumerate(batches):
        logger.debug("translating batch %s / %s", batch_i, n_batches)
        async with es_client.pit(index=project) as pit:
            docs = _poll_from_es(
                es_client,
                pit,
                body={QUERY: has_id(doc_ids)},
                source_includes=_TRANSLATION_DOC_SOURCES,
            )
            doc_sents = _split_sentences(docs, sentence_splitter)
            translated_docs = translate_sentences(
                doc_sents, translator, batch_size=worker_config.batch_size
            )
            async for doc, translated_sents in translated_docs:
                buffer.append((doc, translation_factory(content=translated_sents)))
                if len(buffer) >= worker_config.es_buffer_size:
                    queue.put_nowait(buffer)
                    buffer = []
                seen += 1
                if progress is not None:
                    await progress(seen)
            logger.debug("batch %s / %s translated !", batch_i, n_batches)
    if buffer:
        queue.put_nowait(buffer)
    return n_docs


async def _translate_by_length(
    doc_sents: AsyncIterable[tuple[Document, list[str]]],
    translator: Translator,
    *,
    batch_size: int,
) -> AsyncGenerator[tuple[Document, list[str]], None]:
    # all sentences are kept in memory to be sorted by length
    docs: dict[str, Document] = {}
    translations: dict[str, list[str | None]] = {}
    remaining: dict[str, int] = {}
    sents: list[tuple[str, int, str]] = []
    async for doc, doc_sentences in doc_sents:
        if not doc_sentences:
            yield doc, []
            continue
        docs[doc.id] = doc
        translations[doc.id] = [None] * len(doc_sentences)
        remaining[doc.id] = len(doc_sentences)
        sents.extend((doc.id, i, sent) for i, sent in enumerate(doc_sentences))
    sents.sort(key=lambda s: len(s[2]))
    for start in range(0, len(sents), batch_size):
        batch = sents[start : start + batch_size]
        translated_sents = await asyncio.to_thread(
            translator.translate, [sent for _, _, sent in batch]
        )
        completed = []
        for (doc_id, i, _), translated_sent in zip(
            batch, translated_sents, strict=True
        ):
            translations[doc_id][i] = translated_sent
            remaining[doc_id] -= 1
            if not remaining[doc_id]:
                completed.append(doc_id)
        for doc_id in completed:
            yield docs.pop(doc_id), translations.pop(doc_id)


async def _translate_in_order(
    doc_sents: AsyncIterable[tuple[Document, list[str]]],
    translator: Translator,
    *,
    batch_size: int,
) -> AsyncGenerator[tuple[Document, list[str]], None]:
    # sentences are streamed, only the current doc's sentences and batch are held in
    # memory
    pending: deque[tuple[Document, int]] = deque()
    to_translate: list[str] = []
    translated: list[str] = []
    async for doc, doc_sentences in doc_sents:
        pending.append((doc, len(doc_sentences)))
        to_translate.extend(doc_sentences)
        while len(to_translate) >= batch_size:
            batch, to_translate = to_translate[:batch_size], to_translate[batch_size:]
            translated += await asyncio.to_thread(translator.translate, batch)
        for translated_doc in _pop_translated_docs(pending, translated):
            yield translated_doc
    if to_translate:
        translated += await asyncio.to_thread(translator.translate, to_translate)
    for translated_doc in _pop_translated_docs(pending, translated):
        yield translated_doc


def _pop_translated_docs(
    pending: deque[tuple[Document, int]], translated: list[str]
) -> list[tuple[Document, list[str]]]:
    docs = []
    while pending and pending[0][1] <= len(translated):
        doc, n_sents = pending.popleft()
        docs.append((doc, translated[:n_sents]))
        del translated[:n_sents]
    return docs


async def _write_translations_to_es(
    es_client: ESClient, queue: asyncio.Queue, paths: WorkerPaths, args: TranslationArgs
) -> None:
    manifest_entry = TranslationManifestEntry.complete(args)
    while True:
        translated_docs = await queue.get()
        if translated_docs is None:
            logger.debug("popped poison pill from the queue, exiting !")
            queue.task_done()
            return
        logger.debug("writing translations to the index..")
        doc_ids = [doc.id for doc, _ in translated_docs]
        await _update_docs_translation(es_client, translated_docs, project=args.project)
        update_manifests(paths, doc_ids, project=args.project, entry=manifest_entry)
        logger.debug("translation written !")
        queue.task_done()


async def _split_sentences(
    doc_iter: AsyncGenerator[dict, None], sentence_splitter: SentenceSplitter
) -> AsyncGenerator[tuple[Document, list[str]], None]:
    async for doc in doc_iter:
        es_doc = Document.from_es(doc)
        sentences = await asyncio.to_thread(
            sentence_splitter.split_sentences, es_doc.content
        )
        yield es_doc, sentences


async def _get_es_docs_by_language(
    es_client: ESClient,
    pit: dict[str, Any],
    query: dict[str, Any],
    source_includes: list[str],
) -> AsyncGenerator[AsyncIterator[dict], None]:
    docs = _poll_from_es(
        es_client,
        pit,
        body=query,
        source_includes=source_includes,
        sort=[{DOC_LANGUAGE: ASC}, {"_doc": ASC}],
    )
    while True:
        try:
            next_doc = await anext(aiter(docs))
        except StopAsyncIteration:
            return
        current_language = next_doc[SOURCE][DOC_LANGUAGE]
        # consume the iterator until we find a doc with a different language
        language_docs, docs = before_and_after(
            docs, predicate=partial(_has_language, language=current_language)
        )
        # group all docs of same language
        grouped_docs = chain(once(next_doc), language_docs)
        yield aiter(grouped_docs)


_SCRIPT_SOURCES = f"""
if (ctx._source.{DOC_CONTENT_TRANSLATED} == null) {{
    ctx._source.{DOC_CONTENT_TRANSLATED} = [params.translation];
}} else {{
    def existing = ctx._source.{DOC_CONTENT_TRANSLATED};
    for (int i = 0; i < existing.size(); i++) {{
        if (existing[i].source_language == params.translation.source_language
            && existing[i].target_language == params.translation.target_language) {{
            if (existing[i].content == params.translation.content) {{
                ctx.op = 'none';  // skip write if identical
                return;
            }}
            existing[i] = params.translation;
            return;
        }}
    }}
    existing.add(params.translation);
}}
"""


async def _update_docs_translation(
    es_client: ESClient,
    translated_docs: Iterable[tuple[Document, Translation]],
    project: str,
) -> None:
    actions = (
        {
            "_op_type": "update",
            "_index": project,
            "_routing": doc.root_document,
            ID_: doc.id,
            "script": {
                "source": _SCRIPT_SOURCES,
                "lang": "painless",
                "params": {"translation": translation.model_dump(by_alias=True)},
            },
        }
        for doc, translation in translated_docs
    )
    await async_bulk(es_client, actions, raise_on_error=True, refresh="wait_for")


async def _poll_from_es(
    es_client: ESClient,
    pit: dict[str, Any],
    *,
    body: dict,
    source_includes: list[str] | None = None,
    sort: ESSort | None = None,
) -> AsyncGenerator[dict, None]:
    async for res in es_client.poll_search_pages(
        pit=pit, body=body, _source_includes=source_includes, sort=sort
    ):
        for hit in res[HITS][HITS]:
            yield hit


def _has_language(doc: dict, language: str) -> bool:
    return doc[SOURCE][DOC_LANGUAGE] == language


def _with_doc_type(query: dict[str, Any]) -> dict[str, Any]:
    return and_query(query, has_type(type_field="type", type_value=ES_DOCUMENT_TYPE))


ACTIVITIES = [
    TranslationActivities.translation_worker_config,
    TranslationActivities.create_translation_batches,
    TranslationActivities.translate_docs,
]
