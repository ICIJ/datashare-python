import json
import logging
from collections.abc import AsyncIterable, Iterator
from pathlib import Path
from typing import Any

from datashare_python.objects import DatashareLanguage
from datashare_python.utils import write_batches
from elasticsearch.helpers import async_bulk
from icij_common.es import (
    BOOL,
    DOC_CONTENT,
    DOC_LANGUAGE,
    DOC_ROOT_ID,
    ES_DOCUMENT_TYPE,
    HITS,
    ID_,
    QUERY,
    SOURCE,
    ESClient,
    has_id,
    has_type,
)
from pydantic import ValidationError

from .constants import (
    DOC_NER_TAGS,
    ES_NAMED_ENTITY_TYPE,
    NE_DOCUMENT_ID,
    NE_EXTRACTOR,
)
from .entities import parent_update_script
from .objects import DocId, DocumentSearchQuery, NERDoc

logger = logging.getLogger(__name__)

_DELETE_GROUP_SIZE = 1024
_DOC_SORT = [{DOC_LANGUAGE: "asc"}, "_doc"]
_DOC_SOURCES = [DOC_CONTENT, DOC_LANGUAGE, DOC_ROOT_ID]


def build_ner_doc_query(
    docs: list[DocId] | DocumentSearchQuery | None,
    *,
    extractor: str,
    skip_processed: bool,
) -> dict[str, Any]:
    must = [
        has_type(type_field="type", type_value=ES_DOCUMENT_TYPE),
        {"exists": {"field": DOC_CONTENT}},
    ]
    match docs:
        case dict():
            if docs:
                must.append(docs)
        case list():
            must.append(has_id(docs))
        case None:
            pass
        case _:
            raise ValueError(f"unsupported format {docs.__class__.__name__}")
    bool_query: dict[str, Any] = {"must": must}
    if skip_processed:
        bool_query["must_not"] = [{"term": {DOC_NER_TAGS: extractor}}]
    return {QUERY: {BOOL: bool_query}}


async def search_ner_docs(
    es_client: ESClient,
    project: str,
    query: dict[str, Any],
    *,
    max_content_chars: int | None = None,
) -> AsyncIterable[NERDoc]:
    async for page in es_client.poll_search_pages(
        index=project,
        body=query,
        sort=_DOC_SORT,
        _source_includes=_DOC_SOURCES,
    ):
        for hit in page[HITS][HITS]:
            source = hit[SOURCE]
            content = source.get(DOC_CONTENT)
            if not content or not content.strip():
                continue
            if max_content_chars is not None:
                content = content[:max_content_chars]
            try:
                yield NERDoc(
                    doc_id=hit[ID_],
                    project=project,
                    root_document=source.get(DOC_ROOT_ID) or hit[ID_],
                    language=DatashareLanguage(source.get(DOC_LANGUAGE)),
                    content=content,
                )
            except ValidationError:
                logger.warning(
                    "skipping %s, invalid language %s",
                    hit[ID_],
                    source.get(DOC_LANGUAGE),
                )


async def batch_by_chars(
    docs: AsyncIterable[NERDoc], *, target_chars: int, max_docs: int
) -> AsyncIterable[list[NERDoc]]:
    batch, n_chars = [], 0
    async for doc in docs:
        batch.append(doc)
        n_chars += len(doc.content)
        if n_chars >= target_chars or len(batch) >= max_docs:
            yield batch
            batch, n_chars = [], 0
    if batch:
        yield batch


async def create_ner_batches_act(  # noqa: PLR0913
    docs: list[DocId] | DocumentSearchQuery | None,
    project: str,
    *,
    extractor: str,
    skip_processed: bool,
    es_client: ESClient,
    output_dir: Path,
    target_chars_per_task: int,
    max_docs_per_task: int,
    max_content_chars: int | None = None,
) -> AsyncIterable[Path]:
    query = build_ner_doc_query(
        docs, extractor=extractor, skip_processed=skip_processed
    )
    ner_docs = search_ner_docs(
        es_client,
        project,
        query,
        max_content_chars=max_content_chars,
    )
    batches = batch_by_chars(
        ner_docs, target_chars=target_chars_per_task, max_docs=max_docs_per_task
    )
    async for p in write_batches(batches, output_dir, prefix="ner_"):
        yield p


async def index_entities_act(
    entities_path: Path,
    routes: dict[DocId, DocId],
    *,
    es_client: ESClient,
    project: str,
    extractor: str,
    bulk_size: int,
) -> int:
    if not routes:
        return 0
    await _delete_extractor_entities(es_client, project, list(routes), extractor)
    n_indexed, _ = await async_bulk(
        es_client,
        _index_actions(entities_path, project),
        chunk_size=bulk_size,
        stats_only=True,
        raise_on_error=True,
    )
    script = parent_update_script(extractor)
    updates = (
        {
            "_op_type": "update",
            "_index": project,
            ID_: doc_id,
            "_routing": root,
            "script": script,
        }
        for doc_id, root in routes.items()
    )
    await async_bulk(
        es_client,
        updates,
        chunk_size=bulk_size,
        stats_only=True,
        raise_on_error=True,
        refresh="wait_for",
    )
    logger.debug("indexed %s entities for %s docs", n_indexed, len(routes))
    return n_indexed


def _index_actions(entities_path: Path, project: str) -> Iterator[dict[str, Any]]:
    with entities_path.open() as f:
        for line in f:
            ne = json.loads(line)
            yield {
                "_op_type": "index",
                "_index": project,
                ID_: ne.pop(ID_),
                "_routing": ne.pop("_routing"),
                SOURCE: ne,
            }


async def _delete_extractor_entities(
    es_client: ESClient, project: str, doc_ids: list[DocId], extractor: str
) -> None:
    # entity ids depend on offsets, otherwise entities from a previous run with other
    # results would be left behind
    for start in range(0, len(doc_ids), _DELETE_GROUP_SIZE):
        group = doc_ids[start : start + _DELETE_GROUP_SIZE]
        query = {
            BOOL: {
                "filter": [
                    has_type(type_field="type", type_value=ES_NAMED_ENTITY_TYPE),
                    {"term": {NE_EXTRACTOR: extractor}},
                    {"terms": {NE_DOCUMENT_ID: group}},
                ]
            }
        }
        await es_client.delete_by_query(
            index=project, body={QUERY: query}, conflicts="proceed", refresh=True
        )
