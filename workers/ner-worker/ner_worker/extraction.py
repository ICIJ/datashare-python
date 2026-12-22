import asyncio
import json
import logging
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from contextlib import aclosing
from dataclasses import dataclass, field
from pathlib import Path

from datashare_python.objects import ErrorReport, ProcessingReport
from datashare_python.types_ import AsyncProgressRateHandler
from datashare_python.utils import to_raw_async_progress

from .config import GLiNERInferenceConfig
from .entities import (
    Mention,
    RawSpan,
    Window,
    WindowText,
    clean_mention,
    keep_owned,
    split_windows,
    to_named_entities,
)
from .inference import InferenceRunner
from .objects import (
    DocId,
    MentionFilters,
    NERArgs,
    NERDoc,
    NERError,
    NERResponse,
)

logger = logging.getLogger(__name__)


@dataclass
class _Windows:
    windows: list[Window] = field(default_factory=list)
    texts: list[WindowText] = field(default_factory=list)


async def extract_entities_act(
    docs: list[NERDoc],
    runner: InferenceRunner,
    *,
    args: NERArgs,
    inference_config: GLiNERInferenceConfig,
    filters: MentionFilters,
    output_path: Path,
    progress: AsyncProgressRateHandler | None = None,
) -> tuple[NERResponse, dict[DocId, DocId]]:
    docs = [_truncated(d, inference_config.max_content_chars) for d in docs]
    windowed = _split_docs(docs, inference_config)
    n_windows = len(windowed.texts)
    if progress is not None:
        progress = to_raw_async_progress(progress, max_progress=max(1, n_windows))
    spans: list[list[RawSpan]] = [[] for _ in range(n_windows)]
    failures: dict[int, BaseException] = dict()
    n_done = 0
    batches = runner.predict_batches(windowed.texts, list(args.labels), args.threshold)
    async with aclosing(_iterate_in_thread(batches)) as predictions:
        async for batch in predictions:
            for i, window_spans in zip(batch.indices, batch.spans, strict=True):
                spans[i] = window_spans
            if batch.error is not None:
                failures.update(dict.fromkeys(batch.indices, batch.error))
            n_done += len(batch.indices)
            if progress is not None:
                await progress(n_done)
    return _write_entities(
        docs,
        windowed,
        spans,
        failures,
        args=args,
        filters=filters,
        output_path=output_path,
    )


async def _iterate_in_thread[T](it: Iterator[T]) -> AsyncIterator[T]:
    """Iterate a blocking iterator from a thread, closing it when done"""
    sentinel = object()
    pending: asyncio.Future | None = None
    try:
        while True:
            pending = asyncio.ensure_future(asyncio.to_thread(next, it, sentinel))
            item = await asyncio.shield(pending)
            if item is sentinel:
                return
            yield item
    finally:
        if pending is not None and not pending.done():
            await asyncio.wait({pending})
            pending.exception()
        close = getattr(it, "close", None)
        if close is not None:
            close()


def _truncated(doc: NERDoc, max_chars: int | None) -> NERDoc:
    if max_chars is None or len(doc.content) <= max_chars:
        return doc
    return doc.model_copy(update={"content": doc.content[:max_chars]})


def _split_docs(docs: list[NERDoc], config: GLiNERInferenceConfig) -> _Windows:
    windowed = _Windows()
    for doc_i, doc in enumerate(docs):
        language = doc.language.alpha2 or config.default_language
        for w in split_windows(
            doc.content,
            size=config.window_chars,
            overlap=config.window_overlap_chars,
            doc_index=doc_i,
        ):
            windowed.windows.append(w)
            windowed.texts.append(WindowText(doc.content[w.start : w.end], language))
    return windowed


def _write_entities(  # noqa: PLR0913
    docs: list[NERDoc],
    windowed: _Windows,
    spans: list[list],
    failures: dict[int, BaseException],
    *,
    args: NERArgs,
    filters: MentionFilters,
    output_path: Path,
) -> tuple[NERResponse, dict[DocId, DocId]]:
    mentions: list[list[Mention]] = [[] for _ in docs]
    errors: dict[int, BaseException] = dict()
    n_raw = 0
    unknown_labels: Counter[str] = Counter()
    for window_i, window in enumerate(windowed.windows):
        if window_i in failures:
            errors.setdefault(window.doc_index, failures[window_i])
            continue
        absolute = (
            Mention(window.start + s.start, window.start + s.end, s.label, s.score)
            for s in spans[window_i]
        )
        for m in keep_owned(window, absolute):
            n_raw += 1
            if m.label not in args.labels:
                unknown_labels[m.label] += 1
                continue
            text = docs[window.doc_index].content
            cleaned = clean_mention(text, m.start, m.end, filters)
            if cleaned is not None:
                start, end = cleaned
                mentions[window.doc_index].append(Mention(start, end, m.label, m.score))
    if unknown_labels:
        logger.warning(
            "dropped %s mentions with unrequested labels: %s",
            unknown_labels.total(),
            dict(unknown_labels.most_common(10)),
        )
    n_mentions, n_entities, n_chars = 0, 0, 0
    successes = []
    with output_path.open("w") as f:
        for doc_i, doc in enumerate(docs):
            if doc_i in errors:
                continue
            # dedupe spans falling in the overlap between windows
            doc_mentions = list(
                {(m.start, m.end, m.label): m for m in mentions[doc_i]}.values()
            )
            entities = to_named_entities(
                doc, doc_mentions, labels=args.labels, extractor=args.extractor
            )
            for ne in entities:
                f.write(json.dumps(ne, ensure_ascii=False))
                f.write("\n")
            n_mentions += len(doc_mentions)
            n_entities += len(entities)
            n_chars += len(doc.content)
            successes.append(doc)
    ner_errors = [NERError.from_exception(docs[i], e) for i, e in errors.items()]
    response = NERResponse(
        processed=ProcessingReport(n_docs=len(docs)),
        successes=ProcessingReport(n_docs=len(successes)),
        errors=ErrorReport.from_errors(*ner_errors),
        n_chars=n_chars,
        n_mentions=n_mentions,
        n_filtered_mentions=n_raw - sum(len(m) for m in mentions),
        n_entities=n_entities,
    )
    routes = {d.doc_id: d.root_document for d in successes}
    return response, routes
