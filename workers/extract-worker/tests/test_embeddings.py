import contextlib

import pytest
from datashare_python.conftest import TEST_PROJECT
from datashare_python.exceptions import ArtifactNotFound
from datashare_python.objects import (
    DatashareFile,
    Document,
    ProcessedFile,
)
from elasticsearch import BadRequestError
from icij_common.es import ESClient

from extract_worker.config import ExtractWorkerConfig
from extract_worker.embeddings import (
    Embedder,
    EmbeddingSizeMismatch,
    _read_structure_pages,
    build_embedding_doc_query,
    ensure_embeddings_index,
)
from extract_worker.objects import DocId, DocumentSearchQuery, Vector

from .conftest import DOC_0_PAGES, PAGE_SEP, TINY_EMBEDDING_DIM


class _FakeEmbedder(Embedder):
    model = "fake-model"

    def __init__(self, config: None = None) -> None:
        self._config = config

    async def embed(self, texts: list[str], dim: int) -> list[Vector]:
        return [[float(len(t))] * dim for t in texts]


async def test_read_structure_pages(
    doc_with_structure: ProcessedFile, test_worker_config: ExtractWorkerConfig
) -> None:
    # When
    pages = [
        p
        async for p in _read_structure_pages(
            doc_with_structure, test_worker_config.paths
        )
    ]

    # Then
    expected = [(1, (DOC_0_PAGES[0] + PAGE_SEP).encode()), (2, DOC_0_PAGES[1].encode())]
    assert pages == expected


async def test_read_structure_pages_should_raise_for_missing_structure(
    doc_2: Document, test_worker_config: ExtractWorkerConfig
) -> None:
    # Given
    doc = DatashareFile.from_parent(doc_2)

    # When/Then
    with pytest.raises(ArtifactNotFound):
        _ = [p async for p in _read_structure_pages(doc, test_worker_config.paths)]


@pytest.mark.parametrize(
    ("docs", "expected"),
    [
        (None, {"query": {"term": {"type": "Document"}}}),
        ({}, {"query": {"term": {"type": "Document"}}}),
        (
            ["a", "b"],
            {
                "query": {
                    "bool": {
                        "must": [
                            {"term": {"type": "Document"}},
                            {"ids": {"values": ["a", "b"]}},
                        ]
                    }
                }
            },
        ),
    ],
)
def test_build_embedding_doc_query(
    docs: list[DocId] | DocumentSearchQuery | None, expected: dict
) -> None:
    # When
    query = build_embedding_doc_query(docs)

    # Then
    assert query == expected


@pytest.mark.integration
@pytest.mark.usefixtures("tiny_embedding_index")
async def test_ensure_embeddings_index(test_es_client: ESClient) -> None:
    # Given
    index = f"{TEST_PROJECT}-embeddings"

    # When/Then
    await ensure_embeddings_index(test_es_client, index, dim=TINY_EMBEDDING_DIM)


@pytest.mark.integration
@pytest.mark.usefixtures("tiny_embedding_index")
async def test_ensure_embeddings_index_should_raise_for_size_mismatch(
    test_es_client: ESClient,
) -> None:
    # Given
    index = f"{TEST_PROJECT}-embeddings"
    # When/Then
    with pytest.raises(EmbeddingSizeMismatch) as exc:
        await ensure_embeddings_index(test_es_client, index, dim=TINY_EMBEDDING_DIM + 1)
    assert exc.value.expected == TINY_EMBEDDING_DIM + 1
    assert exc.value.actual == TINY_EMBEDDING_DIM


@pytest.mark.integration
async def test_ensure_embeddings_index_should_raise_for_missing_vector_field(
    test_es_client: ESClient,
) -> None:
    # Given
    index = f"{TEST_PROJECT}-missing-vector-field"
    body = {"mappings": {"properties": {"text": {"type": "text"}}}}
    with contextlib.suppress(BadRequestError):
        await test_es_client.indices.create(index=index, body=body)

    # When/Then
    with pytest.raises(EmbeddingSizeMismatch) as exc:
        await ensure_embeddings_index(test_es_client, index, dim=TINY_EMBEDDING_DIM)
    assert exc.value.actual is None
