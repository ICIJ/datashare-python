import json
from pathlib import Path

from datashare_python.objects import Document
from datashare_python.utils import read_jsonl_as
from icij_common.es import HITS, ESClient
from ner_worker.entities import Mention, to_named_entities
from ner_worker.es import create_ner_batches_act, index_entities_act
from ner_worker.objects import NERDoc

from tests.conftest import TEST_PROJECT, as_ner_doc, index_docs

_KEYWORDS = ("extractor", "nerTags", "status", "mentionNorm", "category")
_LABELS = {"person": "PERSON", "location": "LOCATION"}


async def _index(es_client: ESClient, *docs: Document) -> None:
    properties = {f: {"type": "keyword"} for f in _KEYWORDS}
    await es_client.indices.put_mapping(
        index=TEST_PROJECT, body={"properties": properties}
    )
    async for _ in index_docs(es_client, docs=list(docs), index_name=TEST_PROJECT):
        pass
    await es_client.update_by_query(
        index=TEST_PROJECT,
        body={"script": {"source": "ctx._source.join = ['name': 'Document']"}},
        refresh=True,
    )


def _write_entities(path: Path, doc: NERDoc, *mentions: str) -> None:
    ms = []
    for mention in mentions:
        start = doc.content.index(mention)
        ms.append(Mention(start, start + len(mention), "person", 0.9))
    entities = to_named_entities(doc, ms, labels=_LABELS, extractor="GLINER")
    path.write_text("".join(json.dumps(ne) + "\n" for ne in entities))


async def _entities(es_client: ESClient) -> list[dict]:
    body = {"query": {"term": {"type": "NamedEntity"}}}
    res = await es_client.search(index=TEST_PROJECT, body=body, size=100)
    return [hit["_source"] for hit in res[HITS][HITS]]


async def test_create_ner_batches_act(
    test_es_client: ESClient,
    fr_doc: Document,
    en_doc: Document,
    empty_doc: Document,
    tmp_path: Path,
) -> None:
    # Given
    await _index(test_es_client, fr_doc, en_doc, empty_doc)

    # When
    batches = [
        p
        async for p in create_ner_batches_act(
            None,
            TEST_PROJECT,
            extractor="GLINER",
            skip_processed=True,
            es_client=test_es_client,
            output_dir=tmp_path,
            target_chars_per_task=1,
            max_docs_per_task=10,
        )
    ]

    # Then
    docs = [d for b in batches for d in read_jsonl_as(b, NERDoc)]
    assert len(batches) == 2
    assert sorted(d.doc_id for d in docs) == ["doc-en", "doc-fr"]
    en = next(d for d in docs if d.doc_id == "doc-en")
    assert en.root_document == "root-en"
    assert en.content == en_doc.content
    assert en.language == "ENGLISH"


async def test_index_entities_act(
    test_es_client: ESClient,
    fr_doc: Document,
    en_doc: Document,
    tmp_path: Path,
) -> None:
    # Given
    await _index(test_es_client, fr_doc, en_doc)
    doc = as_ner_doc(fr_doc)
    routes = {doc.doc_id: doc.root_document}
    first_run = tmp_path / "first.jsonl"
    _write_entities(first_run, doc, "Emmanuel Macron", "Angela Merkel")
    second_run = tmp_path / "second.jsonl"
    _write_entities(second_run, doc, "Emmanuel Macron")

    # When
    n_first = await index_entities_act(
        first_run,
        routes,
        es_client=test_es_client,
        project=TEST_PROJECT,
        extractor="GLINER",
        bulk_size=10,
    )
    n_second = await index_entities_act(
        second_run,
        routes,
        es_client=test_es_client,
        project=TEST_PROJECT,
        extractor="GLINER",
        bulk_size=10,
    )

    # Then
    assert (n_first, n_second) == (2, 1)
    entities = await _entities(test_es_client)
    assert [ne["mention"] for ne in entities] == ["Emmanuel Macron"]
    assert entities[0]["join"] == {"name": "NamedEntity", "parent": "doc-fr"}
    body = {
        "query": {
            "has_child": {
                "type": "NamedEntity",
                "query": {"term": {"mentionNorm": "emmanuel macron"}},
            }
        }
    }
    res = await test_es_client.search(index=TEST_PROJECT, body=body)
    (hit,) = res[HITS][HITS]
    assert hit["_id"] == "doc-fr"
    assert hit["_source"]["nerTags"] == ["GLINER"]
    assert hit["_source"]["status"] == "DONE"
    batches = [
        p
        async for p in create_ner_batches_act(
            None,
            TEST_PROJECT,
            extractor="GLINER",
            skip_processed=True,
            es_client=test_es_client,
            output_dir=tmp_path,
            target_chars_per_task=10_000,
            max_docs_per_task=10,
        )
    ]
    docs = [d for b in batches for d in read_jsonl_as(b, NERDoc)]
    assert [d.doc_id for d in docs] == ["doc-en"]
