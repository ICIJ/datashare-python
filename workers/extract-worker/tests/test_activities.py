import json
import shutil
from collections.abc import AsyncIterable, Iterable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from datashare_python.conftest import TEST_PROJECT, has_manifest_entry
from datashare_python.constants import TIKA_METADATA_RESOURCENAME
from datashare_python.objects import (
    PROCESSED_FILE_TA,
    ArtifactType,
    DatashareFile,
    DatashareLanguage,
    DocProcessingErrors,
    Document,
    Error,
    ErrorReportWithPages,
    ManifestEntryStatus,
    ProcessedFile,
    ProcessingReportWithPages,
    WorkerFile,
    WorkerPaths,
)
from datashare_python.utils import read_jsonl_as, read_manifest_entry
from docling_core.transforms.chunker import HierarchicalChunker
from elasticsearch._async.helpers import async_bulk
from extract_core import (
    InputDoc,
    InputPages,
    OutputFormat,
    Pipeline,
    PlaceholderBuffer,
    Result,
    ResultBuffer,
    Status,
)
from extract_core.objects import ConversionOutput, Pages, SupportedExt
from extract_core.objects import Error as ExtractCoreError
from icij_common.es import ASC, HITS, ID_, ESClient, ids_query, match_all
from icij_common.registrable import FromConfig, RegistrableConfig
from pytest import MonkeyPatch
from temporalio import activity

from extract_worker.activities import (
    _build_doc_query,
    create_embedding_batches_act,
    create_markdown_extract_batches_act,
    ext_to_mime_types,
    extract_markdown_content_act,
)
from extract_worker.config import ExtractWorkerConfig
from extract_worker.constants import CHUNK_ID
from extract_worker.embeddings import (
    Embedder,
    MissingEmbeddingsIndex,
    embed_documents_act,
    index_embeddings_act,
    make_md_converter,
)
from extract_worker.objects import (
    DocEmbeddingManifestEntry,
    DocId,
    DocumentSearchQuery,
    EmbeddedChunk,
    EmbeddingArgs,
    MarkdownExtractArgs,
    MarkdownExtractResponse,
    StructureManifestEntry,
    Vector,
)
from tests import DOCS_PATH

from .conftest import DOC_3_CONTENT, TINY_EMBEDDING_DIM


class MockPipeline(Pipeline):
    def __init__(self, results: list[ConversionOutput | list[Error]]) -> None:
        self._results = iter(results)

    async def extract_content(
        self,
        docs: Iterable[InputDoc],  # noqa: ARG002
        output_format: OutputFormat,  # noqa: ARG002
        output_path: Path,  # noqa: ARG002
    ) -> AsyncIterable[Result]:
        for doc in docs:
            res = next(self._results)
            match res:
                case list():
                    yield Result(
                        input=doc, status=Status.FAILURE, output=None, errors=res
                    )
                case ConversionOutput():
                    shutil.copytree(DOCS_PATH / "markdown", output_path / res.path)
                    yield Result(input=doc, status=Status.SUCCESS, output=res)
                case _:
                    raise TypeError(f"unexpected result type {res}")

    async def extract_pages_content(
        self,
        pages: Iterable[InputPages],  # noqa: ARG002
        output_format: OutputFormat,  # noqa: ARG002
        output_path: Path,  # noqa: ARG002
    ) -> AsyncIterable[Result]:
        return

    @classmethod
    def _from_config(cls, config: RegistrableConfig, **extras) -> FromConfig: ...

    def result_buffer(self) -> ResultBuffer:
        return PlaceholderBuffer()


DOC_0 = Document(
    id="doc-0",
    root_document="root-0",
    path=Path("root-0.eml"),
    language=DatashareLanguage("ENGLISH"),
    index=TEST_PROJECT,
    metadata={
        TIKA_METADATA_RESOURCENAME: "doc-0.pdf",
        "tika_metadata_xmptpg_npages": 2,
    },
    extraction_level=1,
)

DOC_2 = Document(
    id="doc-2",
    root_document="doc-2",
    path=Path("doc-2.docx"),
    language=DatashareLanguage("ENGLISH"),
    index=TEST_PROJECT,
    metadata={
        TIKA_METADATA_RESOURCENAME: "doc-2.docx",
        "tika_metadata_xmptpg_npages": 1,
    },
)


@pytest.mark.parametrize(
    ("docs", "expected_batches"),
    [
        # Supports empty query
        ({}, [[(WorkerFile, "doc-0")], [(DatashareFile, "doc-2")]]),
        # By ID
        (["doc-0"], [[(WorkerFile, "doc-0")]]),
        # Return all supported docs
        (match_all(), [[(WorkerFile, "doc-0")], [(DatashareFile, "doc-2")]]),
        (ids_query(["doc-0"]), [[(WorkerFile, "doc-0")]]),
        # Should filter non supported content type
        (ids_query(["doc-1"]), []),
    ],
)
async def test_create_markdown_extraction_batches_act(  # noqa: PLR0917
    docs_with_cached_artifacts: list[ProcessedFile],  # noqa: ARG001
    test_worker_config: ExtractWorkerConfig,
    test_es_client: ESClient,
    docs: list[DocId] | DocumentSearchQuery | None,
    expected_batches: list[list[tuple[type, DocId]]],
    tmpdir: Path,
) -> None:
    # Given
    paths = test_worker_config.paths
    tmpdir = Path(tmpdir)
    target_n_pages_per_batch = 1
    client = test_es_client
    supported_exts = {SupportedExt.PDF, SupportedExt.DOCX}
    # When
    batch_paths = [
        batch
        async for batch in create_markdown_extract_batches_act(
            docs,
            TEST_PROJECT,
            supported_exts,
            paths,
            output_dir=tmpdir,
            target_n_pages_per_task=target_n_pages_per_batch,
            es_client=client,
        )
    ]
    # Then
    results = []
    for b in batch_paths:
        results.append(list(read_jsonl_as(b, PROCESSED_FILE_TA)))
    types = [[type(i) for i in batch] for batch in results]
    expected_types = [[t for t, _ in batch] for batch in expected_batches]
    assert types == expected_types
    expected_ids = [[i for _, i in batch] for batch in expected_batches]
    ids = [[i.doc_id for i in batch] for batch in results]
    assert ids == expected_ids


_RES_0 = ConversionOutput(
    path=Path("markdown"),
    pages=Pages(total=2, byte_ranges=[(0, 1), (1, 2)]),
    confidence=None,
)
_RES_2 = [ExtractCoreError(id="error-id", title="error-title", detail="error-detail")]


async def test_extract_markdown_content_act(
    test_worker_config: ExtractWorkerConfig,
) -> None:
    # Given
    paths = test_worker_config.paths
    args = MarkdownExtractArgs(project=TEST_PROJECT, docs=[])
    symlink_path = paths.workdir.joinpath(
        TEST_PROJECT, "symlinks", "do", "-c", "doc-0", "doc-0.pdf"
    )
    symlinked_doc_0 = WorkerFile.from_parent(
        DatashareFile.from_parent(DOC_0), symlink_path, paths
    )
    doc_2 = DatashareFile.from_parent(DOC_2)
    batch = [symlinked_doc_0, doc_2]
    extract_results = [_RES_0, _RES_2]
    pipeline = MockPipeline(extract_results)
    workdir = paths.workdir
    output_dir = workdir / "output_dir"
    output_dir.mkdir()

    batch_path = workdir / "0.jsonl"
    with batch_path.open("w") as f:
        for doc in batch:
            f.write(f"{doc.model_dump_json()}\n")

    # When
    res = await extract_markdown_content_act(
        pipeline,
        args=args,
        batch=batch_path,
        worker_config=test_worker_config,
        output_dir=output_dir,
    )
    # Then
    expected_errors = Error(title=_RES_2[0].title, detail=None)
    errors = ErrorReportWithPages(
        n_docs=1,
        n_pages=1,
        errors=[
            DocProcessingErrors(
                doc_id=doc_2.doc_id,
                project=doc_2.project,
                root_document=doc_2.root_document,
                errors=[expected_errors],
            )
        ],
    )
    expected_res = MarkdownExtractResponse(
        processed=ProcessingReportWithPages(n_docs=2, n_pages=3),
        successes=ProcessingReportWithPages(n_docs=1, n_pages=2),
        errors=errors,
    )
    assert res == expected_res
    artifacts_path = test_worker_config.paths.artifacts
    d = artifacts_path / TEST_PROJECT / "do" / "c-" / "doc-0"
    assert d.exists()
    assert d.is_dir()
    meta_path = d / "manifest.json"
    assert meta_path.exists()
    manifest = json.loads(meta_path.read_text())
    entry = StructureManifestEntry.model_validate(
        manifest[ArtifactType.STRUCTURE.value]
    )
    assert entry.status is ManifestEntryStatus.COMPLETE
    assert entry.pages.pagination.byte_ranges
    assert entry.pages.total == 2
    md_dir = d / "structure"
    assert md_dir.exists()
    assert md_dir.is_dir()


class _FakeEmbedder(Embedder):
    model = "fake-model"

    def __init__(self, config: None = None) -> None:
        self._config = config

    async def embed(self, texts: list[str], dim: int) -> list[Vector]:
        return [[float(len(t))] * dim for t in texts]


def _temporal_activity_mock(monkeypatch: MonkeyPatch) -> MagicMock:
    monkeypatch.setattr(activity, "in_activity", lambda: True)
    mocked_info = MagicMock()
    mocked_info.workflow_id = "some_task_id"
    monkeypatch.setattr(activity, "info", lambda: mocked_info)


async def test_embed_documents_act(
    doc_with_structure: ProcessedFile,
    doc_2: Document,
    test_worker_config: ExtractWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    missing = DatashareFile.from_parent(doc_2)
    batch = tmp_path / "batch.jsonl"
    with batch.open("w") as f:
        for d in [doc_with_structure, missing]:
            f.write(PROCESSED_FILE_TA.dump_json(d).decode() + "\n")
    output_path = tmp_path / "chunks.jsonl"

    # When
    response, n_chunks_by_doc = await embed_documents_act(
        batch,
        chunker=HierarchicalChunker(),
        md_converter=make_md_converter(),
        embedder=_FakeEmbedder(),
        dim=TINY_EMBEDDING_DIM,
        paths=test_worker_config.paths,
        output_path=output_path,
    )

    # Then
    assert response.processed == ProcessingReportWithPages(n_docs=2, n_pages=3)
    assert response.successes == ProcessingReportWithPages(n_docs=1, n_pages=2)
    assert response.errors.n_docs == 1
    assert response.errors.errors[0].doc_id == missing.doc_id
    assert response.n_chunks == 2
    assert n_chunks_by_doc == {doc_with_structure.doc_id: 2}
    chunks = list(read_jsonl_as(output_path, EmbeddedChunk))
    assert [c.chunk_index for c in chunks] == [0, 1]
    assert [c.page for c in chunks] == [1, 2]
    assert all(c.doc_id == doc_with_structure.doc_id for c in chunks)
    assert all(c.root_document == "root-0" for c in chunks)
    assert chunks[0].headings == ["Offshore leaks"]
    # stored text shouldn't contain the headings used as embedding context
    assert chunks[0].text == "Shell companies registered in the islands."
    assert chunks[1].headings == ["Beneficial owners"]
    assert all(len(c.embedding) == TINY_EMBEDDING_DIM for c in chunks)
    assert all(c.model == "fake-model" for c in chunks)


@pytest.mark.usefixtures("tiny_embedding_index")
async def test_embed_documents_act_should_fallback_to_content(
    doc_without_md: Document, test_worker_config: ExtractWorkerConfig, tmp_path: Path
) -> None:
    # Given
    batch = tmp_path / "batch.jsonl"
    batch.write_text(PROCESSED_FILE_TA.dump_json(doc_without_md).decode() + "\n")
    output_path = tmp_path / "chunks.jsonl"

    # When
    response, n_chunks_by_doc = await embed_documents_act(
        batch,
        chunker=HierarchicalChunker(),
        md_converter=make_md_converter(),
        embedder=_FakeEmbedder(),
        dim=TINY_EMBEDDING_DIM,
        paths=test_worker_config.paths,
        output_path=output_path,
    )

    # Then
    assert response.successes == ProcessingReportWithPages(n_docs=1, n_pages=1)
    assert response.errors.n_docs == 0
    assert n_chunks_by_doc == {doc_without_md.doc_id: 2}
    chunks = list(read_jsonl_as(output_path, EmbeddedChunk))
    expected_texts = ["The vote is on Sunday.", "Polls close at eight."]
    assert [c.text for c in chunks] == expected_texts
    assert [c.page for c in chunks] == [1, 1]
    assert all(c.headings is None for c in chunks)
    assert all(c.root_document == "root-3" for c in chunks)


def _chunk(doc_id: str, chunk_index: int) -> EmbeddedChunk:
    return EmbeddedChunk(
        doc_id=doc_id,
        root_document=doc_id,
        chunk_index=chunk_index,
        page=0,
        text=f"chunk {chunk_index}",
        model="fake-model",
        embedding=[0.5] * TINY_EMBEDDING_DIM,
    )


async def _indexed_ids(es_client: ESClient, index: str) -> list[str]:
    body = {"query": {"match_all": {}}}
    sort = {CHUNK_ID: ASC}
    ids = []
    async for res in es_client.poll_search_pages(index=index, body=body, sort=sort):
        ids.extend(hit[ID_] for hit in res[HITS][HITS])
    return ids


@pytest.mark.integration
async def test_create_embedding_batches_act(  # noqa: PLR0917
    populate_es: list[Document],  # noqa: ARG001
    doc_with_structure: ProcessedFile,
    doc_3: Document,
    test_es_client: ESClient,
    test_worker_config: ExtractWorkerConfig,
) -> None:
    # Given
    worker_paths = test_worker_config.paths
    paths = worker_paths
    output_dir = paths.workdir / "some-dir"
    # When
    batches = [
        b
        async for b in create_embedding_batches_act(
            None,
            TEST_PROJECT,
            paths=paths,
            output_dir=output_dir,
            target_n_docs_per_task=10,
            es_client=test_es_client,
        )
    ]

    # Then
    assert len(batches) == 1
    docs = list(read_jsonl_as(batches[0], PROCESSED_FILE_TA))
    by_id = {d.doc_id: d for d in docs}
    assert sorted(by_id) == [doc_with_structure.doc_id, doc_3.doc_id]
    assert by_id[doc_with_structure.doc_id].parent.content is None
    doc3_content_path = by_id[doc_3.doc_id].value.locate(worker_paths)
    assert doc3_content_path.read_text() == DOC_3_CONTENT


def _chunk(doc_id: str, chunk_index: int) -> EmbeddedChunk:
    return EmbeddedChunk(
        doc_id=doc_id,
        root_document=doc_id,
        chunk_index=chunk_index,
        page=0,
        text=f"chunk {chunk_index}",
        model="fake-model",
        embedding=[0.5] * TINY_EMBEDDING_DIM,
    )


@pytest.mark.integration
@pytest.mark.usefixtures("tiny_embedding_index")
async def test_index_embeddings_act(
    test_es_client: ESClient, tmp_path: Path, test_worker_config: ExtractWorkerConfig
) -> None:
    # Given
    paths = test_worker_config.paths
    index = f"{TEST_PROJECT}-embeddings"
    stale = tmp_path / "stale.jsonl"
    stale.write_text("\n".join(_chunk("doc-0", i).model_dump_json() for i in range(3)))
    chunks_path = tmp_path / "chunks.jsonl"
    chunks = [_chunk("doc-0", 0), _chunk("doc-0", 1), _chunk("doc-1", 0)]
    chunks_path.write_text("\n".join(c.model_dump_json() for c in chunks))
    doc_ids = ["doc-0", "doc-1"]
    args = EmbeddingArgs(dim=TINY_EMBEDDING_DIM, project=TEST_PROJECT, docs=doc_ids)
    for doc_id in doc_ids:
        assert not has_manifest_entry(
            paths, DocEmbeddingManifestEntry, doc_id=doc_id, project=TEST_PROJECT
        )

    # When
    n_chunks_by_doc = {"doc-0": 3}
    await index_embeddings_act(
        stale,
        n_chunks_by_doc,
        bulk_size=2,
        es_client=test_es_client,
        paths=paths,
        args=args,
        index=index,
    )
    with patch("extract_worker.embeddings.async_bulk", wraps=async_bulk) as bulk:
        n_chunks_by_doc = {"doc-0": 2, "doc-1": 1}
        n_indexed = await index_embeddings_act(
            chunks_path,
            n_chunks_by_doc,
            bulk_size=2,
            es_client=test_es_client,
            paths=paths,
            args=args,
            index=index,
        )

    # Then
    assert n_indexed == 3
    assert bulk.await_count == 1
    bulk_args = bulk.await_args.args
    assert len(bulk_args) == 2
    assert bulk_args[0] is test_es_client
    assert len(bulk_args[1]) == 3
    expected_bulk_kwargs = {
        "chunk_size": 2,
        "raise_on_error": True,
        "refresh": "wait_for",
        "stats_only": True,
    }
    assert bulk.await_args.kwargs == expected_bulk_kwargs
    indexed = await _indexed_ids(test_es_client, index)
    # doc-0 stale chunk 2 should have been removed
    assert indexed == ["doc-0-0", "doc-0-1", "doc-1-0"]
    res = await test_es_client.search(
        index=index, body={"query": {"match_all": {}}, "sort": [CHUNK_ID]}, size=1
    )
    hits = res[HITS][HITS]
    assert hits[0]["_routing"] == "doc-0"
    assert hits[0]["_source"] == chunks[0].model_dump(by_alias=True)
    expected_manifest_entry = DocEmbeddingManifestEntry.complete(args)
    for doc_id in ["doc-0", "doc-1"]:
        entry = read_manifest_entry(
            paths, DocEmbeddingManifestEntry, doc_id=doc_id, project=TEST_PROJECT
        )
        assert entry == expected_manifest_entry


@pytest.mark.integration
async def test_index_embeddings_act_should_raise_for_missing_index(
    test_es_client: ESClient, tmp_path: Path
) -> None:
    # Given
    index = f"{TEST_PROJECT}-embeddings-missing"
    chunks_path = tmp_path / "chunks.jsonl"
    chunks_path.write_text(_chunk("doc-0", 0).model_dump_json())
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=tmp_path, workdir=Path("")
    )

    # When/Then
    with pytest.raises(MissingEmbeddingsIndex):
        await index_embeddings_act(
            chunks_path,
            {"doc-0": 1},
            es_client=test_es_client,
            index=index,
            bulk_size=2,
            args=EmbeddingArgs(project=TEST_PROJECT, dim=TINY_EMBEDDING_DIM, docs=None),
            paths=mocked_paths,
        )
    assert not await test_es_client.indices.exists(index=index)


@pytest.mark.integration
@pytest.mark.parametrize("delete_group_size", [1, 256])
@pytest.mark.usefixtures("tiny_embedding_index")
async def test_index_embeddings_act_should_only_replace_embedded_docs_chunks(
    test_es_client: ESClient, tmp_path: Path, delete_group_size: int
) -> None:
    # Given
    index = f"{TEST_PROJECT}-embeddings"
    previous = tmp_path / "previous.jsonl"
    previous_chunks = [_chunk("doc-0", 0), _chunk("doc-1", 0), _chunk("doc-2", 0)]
    previous.write_text("\n".join(c.model_dump_json() for c in previous_chunks))
    chunks = {"doc-0": 1, "doc-1": 1, "doc-2": 1}
    args = EmbeddingArgs(project=TEST_PROJECT, dim=TINY_EMBEDDING_DIM, docs=None)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=tmp_path, workdir=Path("")
    )
    await index_embeddings_act(
        previous,
        chunks,
        es_client=test_es_client,
        bulk_size=10,
        index=index,
        args=args,
        paths=mocked_paths,
    )
    chunks_path = tmp_path / "chunks.jsonl"
    chunks_path.write_text(_chunk("doc-0", 0).model_dump_json())

    # When
    with patch("extract_worker.embeddings._DELETE_GROUP_SIZE", delete_group_size):
        chunks = {"doc-0": 1, "doc-1": 0}
        await index_embeddings_act(
            chunks_path,
            chunks,
            es_client=test_es_client,
            bulk_size=10,
            index=index,
            args=args,
            paths=mocked_paths,
        )

    # Then
    assert await _indexed_ids(test_es_client, index) == ["doc-0-0", "doc-2-0"]


@pytest.mark.integration
@pytest.mark.usefixtures("tiny_embedding_index")
async def test_index_embeddings_act_should_keep_previous_chunks_on_write_failure(
    test_es_client: ESClient, tmp_path: Path
) -> None:
    # Given
    index = f"{TEST_PROJECT}-embeddings"
    previous = tmp_path / "previous.jsonl"
    previous.write_text(
        "\n".join(_chunk("doc-0", i).model_dump_json() for i in range(2))
    )
    chunks = {"doc-0": 2}
    first_args = EmbeddingArgs(project=TEST_PROJECT, dim=TINY_EMBEDDING_DIM, docs=None)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=tmp_path, workdir=Path("")
    )
    await index_embeddings_act(
        previous,
        chunks,
        es_client=test_es_client,
        bulk_size=10,
        index=index,
        args=first_args,
        paths=mocked_paths,
    )
    chunks_path = tmp_path / "chunks.jsonl"
    chunks_path.write_text(_chunk("doc-0", 0).model_dump_json())
    second_args = EmbeddingArgs(project=TEST_PROJECT, dim=TINY_EMBEDDING_DIM, docs=None)

    # When
    chunks = {"doc-0": 1}
    with (
        patch("extract_worker.embeddings.async_bulk", side_effect=RuntimeError("boom")),
        pytest.raises(RuntimeError),
    ):
        await index_embeddings_act(
            chunks_path,
            chunks,
            bulk_size=10,
            es_client=test_es_client,
            index=index,
            args=second_args,
            paths=mocked_paths,
        )

    # Then
    assert await _indexed_ids(test_es_client, index) == ["doc-0-0", "doc-0-1"]


_DEFAULT_PDF_QUERY = {
    "query": {
        "bool": {
            "must": [
                {"terms": {"contentType": ["application/pdf"]}},
                {"term": {"type": "Document"}},
            ]
        }
    }
}

_EXPECTED_TERM_QUERY = {
    "query": {
        "bool": {
            "must": [
                {
                    "bool": {
                        "must": [
                            {"terms": {"contentType": ["application/pdf"]}},
                            {"term": {"type": "Document"}},
                        ]
                    }
                },
                {"term": {"some": "query"}},
            ]
        }
    }
}


_EXPECTED_BY_ID_QUERY = {
    "query": {
        "bool": {
            "must": [
                {
                    "bool": {
                        "must": [
                            {"terms": {"contentType": ["application/pdf"]}},
                            {"term": {"type": "Document"}},
                        ]
                    }
                },
                {"ids": {"values": ["doc-id-0"]}},
            ]
        }
    }
}


@pytest.mark.parametrize(
    ("docs", "expected_query"),
    [
        (None, _DEFAULT_PDF_QUERY),
        ({"term": {"some": "query"}}, _EXPECTED_TERM_QUERY),
        (["doc-id-0"], _EXPECTED_BY_ID_QUERY),
    ],
)
def test_build_doc_query(
    docs: list[DocId] | DocumentSearchQuery | None, expected_query: dict[str, Any]
) -> None:
    # Given
    supported_formats = {SupportedExt.PDF}
    # When
    query = _build_doc_query(docs, supported_formats)
    # Then
    assert query == expected_query


@pytest.mark.parametrize(
    ("ext", "expected_mime_types"),
    [
        (SupportedExt.PDF, {"application/pdf"}),
        (
            SupportedExt.DOCX,
            {"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
        ),
        (SupportedExt.JPG, {"image/jpg", "image/jpeg"}),
    ],
)
def test_ext_to_mime_type(ext: SupportedExt, expected_mime_types: set[str]) -> None:
    # When
    supported_mime_types = ext_to_mime_types(ext)
    # Then
    assert supported_mime_types == expected_mime_types


def test_all_supported_ext_should_have_mime_type() -> None:
    # Given
    for ext in SupportedExt:
        # When
        mtypes = ext_to_mime_types(ext)
        # Then
        assert isinstance(mtypes, set)
