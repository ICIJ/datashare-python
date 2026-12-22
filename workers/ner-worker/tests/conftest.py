from pathlib import Path

import datashare_python
import pytest
from _pytest.tmpdir import TempPathFactory
from datashare_python.config import (
    DatashareClientConfig,
    LogFormat,
    LoggingConfig,
    TemporalClientConfig,
)
from datashare_python.conftest import (  # noqa: F401
    TEST_PROJECT,
    index_docs,
    pytest_collection_modifyitems,
    test_es_client,
    test_es_client_session,
)
from datashare_python.objects import DatashareLanguage, Document, WorkerPaths
from ner_worker.config import GLiNERInferenceConfig, NERWorkerConfig
from ner_worker.objects import NERDoc

FR_TEXT = (
    "Emmanuel Macron a rencontré Angela Merkel à Berlin. "
    "La réunion était organisée par la Commission européenne."
)
EN_TEXT = "Cédric O met the Uber executives in Paris."


@pytest.fixture(scope="session")
def test_worker_config(tmp_path_factory: TempPathFactory) -> NERWorkerConfig:
    tmp_path = Path(tmp_path_factory.mktemp("test-"))
    paths = WorkerPaths(
        filesystem=tmp_path / "docs",
        artifacts=tmp_path / "artifacts",
        workdir=tmp_path / "workdir",
    )
    for p in (paths.filesystem, paths.artifacts, paths.workdir):
        p.mkdir()
    logging_config = LoggingConfig(
        loggers={datashare_python.__name__: "INFO", "ner_worker": "DEBUG"},
        format=LogFormat.DEFAULT,
    )
    return NERWorkerConfig(
        logging=logging_config,
        datashare=DatashareClientConfig(url="http://localhost:8080"),
        temporal=TemporalClientConfig(host="localhost:7233"),
        paths=paths,
        inference=GLiNERInferenceConfig(
            window_chars=200, window_overlap_chars=40, preprocessing_workers=0
        ),
        target_chars_per_task=100,
    )


@pytest.fixture(scope="session")
def fr_doc() -> Document:
    return Document(
        id="doc-fr",
        root_document="doc-fr",
        index=TEST_PROJECT,
        language=DatashareLanguage("FRENCH"),
        content=FR_TEXT,
    )


@pytest.fixture(scope="session")
def en_doc() -> Document:
    return Document(
        id="doc-en",
        root_document="root-en",
        extraction_level=1,
        index=TEST_PROJECT,
        language=DatashareLanguage("ENGLISH"),
        content=EN_TEXT,
    )


@pytest.fixture(scope="session")
def empty_doc() -> Document:
    return Document(
        id="doc-empty",
        root_document="doc-empty",
        index=TEST_PROJECT,
        language=DatashareLanguage("ENGLISH"),
        content="   ",
    )


def as_ner_doc(doc: Document) -> NERDoc:
    return NERDoc(
        doc_id=doc.id,
        project=TEST_PROJECT,
        root_document=doc.root_document,
        language=doc.language,
        content=doc.content,
    )
