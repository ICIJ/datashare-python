from pathlib import Path
from typing import Self

import pytest
from datashare_python.conftest import TEST_PROJECT
from datashare_python.objects import (
    DatashareFile,
    Document,
    FileLocation,
    WorkerFile,
    WorkerFilePath,
)
from datashare_python.utils import safe_dir
from icij_common.pydantic_utils import safe_copy
from icij_common.registrable import FromConfig, RegistrableConfig
from passport_service.constants import GOTENBERG_SUPPORTED_EXTS
from passport_service.exceptions import InvalidPDF, UnsupportedDocExtension
from PIL import Image

from passport_worker.config import PassportWorkerConfig
from passport_worker.objects import ProcessedPage
from passport_worker.preprocessing import (
    DefaultImagePreprocessor,
    ImagePreprocessor,
    PDFConverter,
    PDFPreprocessor,
    convert_to_pdfs_act,
    is_valid_pdf,
    preprocess_images_act,
    preprocess_pdfs_act,
)
from tests import DOCS_PATH, TEST_RESOURCE_PATH
from tests.conftest import (
    DS_FILE_0,
    DS_FILE_1,
    DS_FILE_2,
    SYMLINKED_DS_FILE_0,
)


class MockImageProcessor(ImagePreprocessor):
    def __init__(self, res: list[list[Path] | Exception]):
        self._res = iter(res)
        self.processed = []

    def __call__(
        self,
        image_path: Path,
        *,
        output_dir: Path,  # noqa: ARG002
        force_reprocessing: bool,
    ) -> list[Path]:
        r = next(self._res)
        if isinstance(r, Exception):
            raise r
        for im_path in r:
            if force_reprocessing and not im_path.exists():
                self.processed.append(image_path)
        return r

    @classmethod
    def _from_config(cls, config: RegistrableConfig, **extras) -> FromConfig: ...


class MockConverter(PDFConverter):
    def __init__(self, conversion_results: dict[str, bytes | Exception]):
        self._conversion_results = conversion_results
        self.call_count = 0

    async def __call__(self, doc: DatashareFile, doc_bytes: bytes) -> bytes:  # noqa: ARG002
        res = self._conversion_results[doc.doc_id]
        if isinstance(res, Exception):
            raise res
        self.call_count += 1
        return res

    @classmethod
    def _from_config(cls, config: RegistrableConfig, **extras) -> FromConfig:
        pass


class MockPDFPreprocessor(PDFPreprocessor):
    def __init__(self, res: list[list[Path] | Exception]):
        self._res = iter(res)
        self.processed = []

    async def __call__(
        self,
        pdf_path: Path,
        output_dir: Path,  # noqa: ARG002
        *,
        force_reprocessing: bool,
    ) -> list[Path]:
        r = next(self._res)
        if isinstance(r, Exception):
            raise r
        for im_path in r:
            if force_reprocessing and not im_path.exists():
                self.processed.append(pdf_path)
        return r

    @classmethod
    def _from_config(cls, config: RegistrableConfig, **extras) -> Self: ...


@pytest.fixture
def symlinked_doc_0() -> DatashareFile:
    # Let's test with a symlinked file
    symlink_path = Path(TEST_PROJECT, "symlinks", "do", "c-", "not_a_passport.jpg")
    path = WorkerFilePath(path=symlink_path, location=FileLocation.ARTIFACTS)
    symlinked_doc = safe_copy(DS_FILE_0, {"value": path})
    return symlinked_doc


@pytest.fixture
def symlinked_doc_0_pages(
    test_worker_config: PassportWorkerConfig, symlinked_doc_0: DatashareFile
) -> list[Path]:
    worker_paths = test_worker_config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    doc_0_page_dir = (
        output_root / safe_dir(symlinked_doc_0.doc_id) / symlinked_doc_0.doc_id
    )
    doc_0_pages = [doc_0_page_dir / "page_1.png", doc_0_page_dir / "page_2.png"]
    return doc_0_pages


def test_preprocess_images_act(
    test_worker_config: PassportWorkerConfig,
    symlinked_doc_0_pages: list[Path],
) -> None:
    # Given
    config = test_worker_config
    executor = test_worker_config.to_image_preprocessing_executor()
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    doc_0_pages = symlinked_doc_0_pages
    processor = MockImageProcessor([doc_0_pages])
    batch_path = output_root / "batch.jsonl"
    batch = [SYMLINKED_DS_FILE_0, DS_FILE_1]
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))

    # When
    successes, errors = preprocess_images_act(
        batch_path,
        worker_paths,
        output_root=output_root,
        executor=executor,
        image_preprocessor=processor,
        force_reprocessing=True,
    )

    # Then
    expected_successes = [
        ProcessedPage.from_parent(
            SYMLINKED_DS_FILE_0, p, worker_paths, page=page_number + 1
        )
        for page_number, p in enumerate(doc_0_pages)
    ]
    assert successes == expected_successes
    assert len(errors) == 1
    processing_error = errors[0]
    assert processing_error.source.doc_id == DS_FILE_1.doc_id
    assert processing_error.error.title == "UnsupportedDocExtension"


async def test_preprocess_images_act_caching(
    test_worker_config: PassportWorkerConfig,
    symlinked_doc_0_pages: list[Path],
) -> None:
    # Given
    config = test_worker_config
    executor = test_worker_config.to_image_preprocessing_executor()
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    doc_0_pages = symlinked_doc_0_pages
    processor = MockImageProcessor([doc_0_pages])
    batch_path = output_root / "batch.jsonl"
    batch = [SYMLINKED_DS_FILE_0]
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))

    # When
    successes, errors = preprocess_images_act(
        batch_path,
        worker_paths,
        output_root=output_root,
        executor=executor,
        image_preprocessor=processor,
        force_reprocessing=False,
    )

    # Then
    assert not processor.processed
    expected_successes = [
        ProcessedPage.from_parent(
            SYMLINKED_DS_FILE_0, p, worker_paths, page=page_number + 1
        )
        for page_number, p in enumerate(doc_0_pages)
    ]
    assert successes == expected_successes
    assert not errors


async def test_convert_to_pdfs_act(
    test_worker_config: PassportWorkerConfig,
    docs_with_cached_artifacts: list[DatashareFile],  # noqa: ARG001
) -> None:
    # Given
    config = test_worker_config
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True)
    max_concurrency = 1
    batch = [DS_FILE_2, DS_FILE_1]
    conversion_results = {
        DS_FILE_2.doc_id: b"doc_2_as_pdf",
        DS_FILE_1.doc_id: UnsupportedDocExtension(
            ".weirdext", sorted(GOTENBERG_SUPPORTED_EXTS)
        ),
    }
    gotenberg_client = MockConverter(conversion_results=conversion_results)
    batch_path = output_root / "batch.jsonl"
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))
    # When
    successes, errors = await convert_to_pdfs_act(
        batch_path,
        gotenberg_client,
        worker_paths,
        max_concurrency=max_concurrency,
        output_root=output_root,
        force_reprocessing=True,
    )
    # Then
    doc_2_as_pdf_path = (
        output_root / safe_dir(DS_FILE_2.doc_id) / f"{DS_FILE_2.doc_id}.pdf"
    )
    expected_successes = [
        WorkerFile.from_parent(DS_FILE_2, doc_2_as_pdf_path, worker_paths)
    ]
    assert successes == expected_successes
    assert len(errors) == 1
    processing_error = errors[0]
    assert processing_error.source.doc_id == DS_FILE_1.doc_id
    assert processing_error.error.title == "UnsupportedDocExtension"


async def test_convert_to_pdfs_act_caching(
    test_worker_config: PassportWorkerConfig,
    docs_with_cached_artifacts: list[DatashareFile],  # noqa: ARG001
) -> None:
    # Given
    config = test_worker_config
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True)
    max_concurrency = 1
    batch = [DS_FILE_2]
    conversion_results = {DS_FILE_2.doc_id: b"doc_2_as_pdf"}
    pdf_converter = MockConverter(conversion_results=conversion_results)
    batch_path = output_root / "batch.jsonl"
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))
    doc_2_as_pdf_path = (
        output_root / safe_dir(DS_FILE_2.doc_id) / f"{DS_FILE_2.doc_id}.pdf"
    )
    doc_2_as_pdf_path.parent.mkdir(parents=True, exist_ok=True)
    doc_2_as_pdf_path.write_bytes((DOCS_PATH / "passport.pdf").read_bytes())
    # When
    successes, errors = await convert_to_pdfs_act(
        batch_path,
        pdf_converter,
        worker_paths,
        max_concurrency=max_concurrency,
        output_root=output_root,
        force_reprocessing=False,
    )
    # Then
    assert not pdf_converter.call_count
    expected_successes = [
        WorkerFile.from_parent(DS_FILE_2, doc_2_as_pdf_path, worker_paths)
    ]
    assert successes == expected_successes
    assert not errors


@pytest.fixture
def doc_1_pages(
    test_worker_config: PassportWorkerConfig, doc_1: Document
) -> list[Path]:
    worker_paths = test_worker_config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    doc_1_page_dir = output_root / safe_dir(doc_1.id) / doc_1.id
    doc_0_pages = [doc_1_page_dir / "page_0.png", doc_1_page_dir / "page_1.png"]
    return doc_0_pages


async def test_preprocess_pdfs_act(
    test_worker_config: PassportWorkerConfig,
    doc_1_pages: list[Path],
    docs_with_cached_artifacts: list[DatashareFile],  # noqa: ARG001
) -> None:
    # Given
    config = test_worker_config
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    batch = [DS_FILE_1, DS_FILE_0]
    results = [doc_1_pages, InvalidPDF(DS_FILE_0.doc_id)]
    preprocessor = MockPDFPreprocessor(results)
    batch_path = output_root / "pdfs.jsonl"
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))
    # When
    successes, errors = await preprocess_pdfs_act(
        preprocessor,
        batch_path,
        worker_paths,
        output_root=output_root,
        force_reprocessing=True,
    )
    # Then
    expected_successes = [
        ProcessedPage.from_parent(
            DS_FILE_1,
            p,
            worker_paths,
            page=page_number + 1,
        )
        for page_number, p in enumerate(doc_1_pages)
    ]
    assert successes == expected_successes
    assert len(errors) == 1
    processing_error = errors[0]
    assert processing_error.source.doc_id == DS_FILE_0.doc_id
    assert processing_error.error.title == "InvalidPDF"


async def test_preprocess_pdfs_act_caching(
    test_worker_config: PassportWorkerConfig,
    doc_1_pages: list[Path],
    docs_with_cached_artifacts: list[DatashareFile],  # noqa: ARG001
) -> None:
    # Given
    config = test_worker_config
    worker_paths = config.paths
    workdir = worker_paths.workdir
    output_root = workdir.joinpath(TEST_PROJECT, "workflow_id")
    output_root.mkdir(parents=True, exist_ok=True)
    batch = [DS_FILE_1]
    results = [doc_1_pages]
    preprocessor = MockPDFPreprocessor(results)
    batch_path = output_root / "pdfs.jsonl"
    batch_path.write_text("\n".join(d.model_dump_json() for d in batch))
    for p in doc_1_pages:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes((DOCS_PATH / "passport.png").read_bytes())
    # When
    successes, errors = await preprocess_pdfs_act(
        preprocessor,
        batch_path,
        worker_paths,
        output_root=output_root,
        force_reprocessing=False,
    )
    # Then
    assert not preprocessor.processed
    expected_successes = [
        ProcessedPage.from_parent(DS_FILE_1, p, worker_paths, page=page_number + 1)
        for page_number, p in enumerate(doc_1_pages)
    ]
    assert successes == expected_successes
    assert not errors


def test_default_image_preprocessor(tmpdir: Path) -> None:
    # Given
    output_dir = Path(tmpdir)
    im_path = DOCS_PATH / "not_a_passport.jpg"
    preprocessor = DefaultImagePreprocessor()
    # When
    paths = preprocessor(im_path, output_dir=output_dir, force_reprocessing=True)
    assert len(paths) == 1
    processed_path = paths[0]
    assert processed_path.name.endswith(".png")
    im = Image.open(processed_path)
    assert im.mode == "RGB"


@pytest.mark.parametrize(
    ("filename", "expected_is_valid"),
    [("not_a_passport.jpg", False), ("idontexist", False), ("passport.pdf", True)],
)
async def test_is_valid_pdf(filename: str, *, expected_is_valid: bool) -> None:
    # When
    is_valid = await is_valid_pdf(DOCS_PATH / filename)
    # Then
    assert is_valid == expected_is_valid


def test_default_processor_should_process_truncated_image(tmpdir: Path) -> None:
    # Given
    output_dir = Path(tmpdir)
    processor = DefaultImagePreprocessor()
    im_path = TEST_RESOURCE_PATH / "truncated_image.png"
    # When
    expected_msg = "broken data stream when reading image file"
    with pytest.raises(OSError) as ctx:  # noqa: PT011
        processor(im_path, output_dir=output_dir, force_reprocessing=True)
    # Then
    assert ctx.value.args[0] == expected_msg
    # When
    with processor:
        paths = processor(im_path, output_dir=output_dir, force_reprocessing=True)
    # Then
    assert len(paths) == 1
