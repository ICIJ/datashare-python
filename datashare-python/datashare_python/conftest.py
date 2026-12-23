import asyncio
import contextlib
import faulthandler
import logging
import multiprocessing
import shutil
from asyncio import AbstractEventLoop
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from multiprocessing import Event
from pathlib import Path

import pytest
from aiohttp.helpers import encode_basic_auth
from elasticsearch import NotFoundError
from icij_common.es import DOC_ROOT_ID, ES_DOCUMENT_TYPE, ID, ESClient
from icij_common.test_utils import reset_env  # noqa: F401
from pytest_asyncio import is_async_test
from temporalio import workflow
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from temporalio.service import RPCError, RPCStatusCode

from datashare_python.config import (
    DatashareClientConfig,
    ESClientConfig,
    LogFormat,
    LoggingConfig,
    TemporalClientConfig,
    WorkerConfig,
)
from datashare_python.discovery import discover
from datashare_python.exceptions import ArtifactNotFound
from datashare_python.objects import Document, ManifestEntry, TaskState, WorkerPaths
from datashare_python.task_client import DatashareTaskClient
from datashare_python.types_ import TemporalClient
from datashare_python.utils import (
    PYDANTIC_DATA_CONVERTER,
    activity_defn,
    read_manifest_entry,
)
from datashare_python.worker import create_worker_id, worker_context

try:
    from elasticsearch._async.helpers import async_streaming_bulk
except ImportError:
    from elasticsearch.helpers import async_streaming_bulk

logger = logging.getLogger(__name__)

RABBITMQ_TEST_PORT = 5672
RABBITMQ_TEST_HOST = "localhost"
RABBITMQ_DEFAULT_VHOST = "%2F"

_RABBITMQ_MANAGEMENT_PORT = 15672
TEST_MANAGEMENT_URL = f"http://localhost:{_RABBITMQ_MANAGEMENT_PORT}"
_DEFAULT_BROKER_URL = (
    f"amqp://guest:guest@{RABBITMQ_TEST_HOST}:{RABBITMQ_TEST_PORT}/"
    f"{RABBITMQ_DEFAULT_VHOST}"
)
_DEFAULT_AUTH = encode_basic_auth(login="guest", password="guest", encoding="utf-8")

TEST_PROJECT = "test-project"
DS_URL = "https://datashare.org"

ES_SETTINGS = {
    "number_of_replicas": 0,
    "analysis": {
        "analyzer": {
            "path_analyzer": {"type": "custom", "tokenizer": "path_tokenizer"},
            "path_parts_analyzer": {
                "type": "custom",
                "tokenizer": "path_parts_tokenizer",
                "filter": ["lowercase"],
            },
            "folding": {
                "type": "custom",
                "tokenizer": "standard",
                "filter": ["lowercase", "asciifolding"],
            },
        },
        "tokenizer": {
            "path_tokenizer": {
                "type": "path_hierarchy",
                "delimiter": "/",
                "replacement": "/",
                "buffer_size": 1024,
                "reverse": False,
                "skip": 0,
            },
            "path_parts_tokenizer": {
                "type": "pattern",
                "pattern": "[/\\\\. ]+",
                "flags": "",
                "group": -1,
            },
        },
        "normalizer": {
            "keyword_lowercase": {"type": "custom", "filter": ["lowercase"]}
        },
    },
}
_INDEX_BODY = {
    "settings": ES_SETTINGS,
    "mappings": {
        "properties": {
            "type": {"type": "keyword"},
            "language": {"type": "keyword"},
            "documentId": {"type": "keyword"},
            "rootDocument": {"type": "keyword"},
            "join": {"type": "join", "relations": {"Document": "NamedEntity"}},
            "contentType": {"type": "keyword"},
            "content": {
                "type": "text",
                "index_options": "offsets",
                "analyzer": "folding",
            },
        }
    },
}
_EMBEDDING_INDEX_BODY = {
    "settings": ES_SETTINGS,
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "chunkIndex": {"type": "integer"},
            "id": {"type": "keyword"},
            "docId": {"type": "keyword"},
            "embedding": {
                "type": "dense_vector",
                "dims": 64,
                "index": True,
                "similarity": "cosine",
                "index_options": {"type": "bbq_hnsw"},
            },
            "headings": {"type": "text"},
            "model": {"type": "keyword"},
            "page": {"type": "integer"},
            "project": {"type": "keyword"},
            "rootDocument": {"type": "keyword"},
            "text": {"type": "text", "index_options": "offsets", "analyzer": "folding"},
        },
    },
}


def pytest_collection_modifyitems(items: list) -> None:
    pytest_asyncio_tests = (item for item in items if is_async_test(item))
    session_scope_marker = pytest.mark.asyncio(loop_scope="session")
    for async_test in pytest_asyncio_tests:
        async_test.add_marker(session_scope_marker, append=False)


@activity_defn(name="mocked-act")
def mocked_act() -> None:
    pass


@activity_defn(name="mocked-async-act")
async def mocked_async_act() -> None:
    pass


@workflow.defn(name="mocked-workflow", sandboxed=False)
class MockedWorkflow:
    @workflow.run
    async def run(self) -> None:
        return None


@pytest.fixture(scope="session")
def test_worker_config() -> WorkerConfig:
    loggers = {
        "datashare_python": "DEBUG",
        "icij_common": "DEBUG",
        "worker_template": "DEBUG",
    }
    logging_config = LoggingConfig(format=LogFormat.DEFAULT, loggers=loggers)
    return WorkerConfig(
        logging=logging_config,
        elasticsearch=ESClientConfig(default_page_size=1),
        datashare=DatashareClientConfig(url="http://localhost:8080"),
        temporal=TemporalClientConfig(host="localhost:7233"),
    )


@pytest.fixture
def test_worker_config_path(test_worker_config: WorkerConfig, tmpdir: Path) -> Path:
    config_path = Path(tmpdir) / "config.json"
    config_path.write_text(test_worker_config.model_dump_json())
    return config_path


@pytest.fixture(scope="session")
async def test_es_client_session(test_worker_config: WorkerConfig) -> ESClient:
    embedding_index = f"{TEST_PROJECT}-embeddings"
    es = test_worker_config.to_es_client()
    with contextlib.suppress(NotFoundError):
        await es.indices.delete(index=TEST_PROJECT)
    with contextlib.suppress(NotFoundError):
        await es.indices.delete(index=embedding_index)
    await es.indices.create(index=TEST_PROJECT, body=_INDEX_BODY)
    await es.indices.create(index=embedding_index, body=_EMBEDDING_INDEX_BODY)
    return es


@pytest.fixture
async def test_es_client(test_es_client_session: ESClient) -> ESClient:
    embedding_index = f"{TEST_PROJECT}-embeddings"
    es = test_es_client_session
    with contextlib.suppress(NotFoundError):
        await es.indices.delete(index=TEST_PROJECT)
    with contextlib.suppress(NotFoundError):
        await es.indices.delete(index=embedding_index)
    await es.indices.create(index=TEST_PROJECT, body=_INDEX_BODY)
    await es.indices.create(index=embedding_index, body=_EMBEDDING_INDEX_BODY)
    return es


@pytest.fixture(scope="session")
async def test_task_client_session(
    test_worker_config: WorkerConfig,
) -> AsyncGenerator[DatashareTaskClient]:
    task_client = test_worker_config.to_task_client()
    async with task_client:
        await task_client.authenticate_with_yes_cookie_filter()
        await task_client.delete_all_tasks()
        yield task_client


@pytest.fixture
async def test_task_client(
    test_task_client_session: DatashareTaskClient,
) -> DatashareTaskClient:
    await test_task_client_session.delete_all_tasks()
    return test_task_client_session


@pytest.fixture(scope="session")
async def test_temporal_client_session(
    test_worker_config: WorkerConfig,
) -> TemporalClient:  # noqa: ANN001
    return await test_worker_config.to_temporal_client()


@pytest.fixture
async def test_temporal_client(
    test_temporal_client_session: TemporalClient,
) -> TemporalClient:  # noqa: ANN001
    client = test_temporal_client_session
    async for wf in client.list_workflows():
        try:
            await client.get_workflow_handle(wf.id).terminate()
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise

    return client


@pytest.fixture
async def indexed_docs(  # noqa: PLR0917
    doc_0: Document,
    doc_1: Document,
    doc_2: Document,
    doc_3: Document,
) -> list[Document]:
    return [doc_0, doc_1, doc_2, doc_3]


@pytest.fixture
async def populate_es(
    test_es_client: ESClient, indexed_docs: list[Document]
) -> list[Document]:
    async for _ in index_docs(
        test_es_client, docs=indexed_docs, index_name=TEST_PROJECT
    ):
        pass
    return indexed_docs


def index_docs_ops(
    docs: list[Document], index_name: str
) -> Generator[dict, None, None]:
    for doc in docs:
        op = {"_op_type": "index", "_index": index_name}
        doc = doc.model_dump(by_alias=True)  # noqa: PLW2901
        op.update(doc)
        if "path" in op:
            op["path"] = str(op["path"])
        op["_id"] = doc[ID]
        op["routing"] = doc[DOC_ROOT_ID]
        op["type"] = ES_DOCUMENT_TYPE
        yield op


async def index_docs(
    client: ESClient, *, docs: list[Document], index_name: str = TEST_PROJECT
) -> AsyncGenerator[dict, None]:
    ops = index_docs_ops(docs, index_name)
    # Let's wait to make this operation visible to the search
    refresh = "wait_for"
    async for res in async_streaming_bulk(client, actions=ops, refresh=refresh):
        yield res


@pytest.fixture(scope="session")
def text_0() -> str:
    return """In this first sentence I'm speaking about a person named Dan.

Then later I'm speaking about Paris and Paris again

To finish I'm speaking about a company named Intel.
"""


@pytest.fixture(scope="session")
def text_1() -> str:
    return "some short document"


@pytest.fixture(scope="session")
def doc_0(text_0: str) -> Document:
    return Document(
        id="doc-0",
        root_document="root-0",
        extraction_level=1,
        language="ENGLISH",
        content=text_0,
    )


@pytest.fixture(scope="session")
def doc_1(text_1: str) -> Document:
    return Document(
        id="doc-1",
        root_document="root-1",
        extraction_level=1,
        language="ENGLISH",
        content=text_1,
    )


@pytest.fixture(scope="session")
def doc_2() -> Document:
    return Document(
        id="doc-2",
        root_document="root-2",
        extraction_level=1,
        language="FRENCH",
        content="traduis ce texte en anglais",
    )


@pytest.fixture(scope="session")
def doc_3() -> Document:
    return Document(
        id="doc-3",
        index=TEST_PROJECT,
        root_document="root-3",
        extraction_level=1,
        language="SPANISH",
        content="traduce este texto al inglés",
    )


async def has_state(
    task_client: DatashareTaskClient,
    task_id: str,
    expected_state: TaskState | Sequence[TaskState],
    fail_early: TaskState | Sequence[TaskState] | None = None,
) -> bool:
    if isinstance(expected_state, TaskState):
        expected_state = (expected_state,)
    if isinstance(fail_early, TaskState):
        fail_early = (fail_early,)
    expected_state = set(expected_state)
    if fail_early:
        fail_early = set(fail_early)
    state = await task_client.get_task_state(task_id)
    if fail_early and state in fail_early:
        raise ValueError(f"Found invalid state {state}, expected {expected_state}")
    return state in expected_state


async def all_done(task_client: DatashareTaskClient, not_done: list[str]) -> bool:
    while not_done:
        for t_id in not_done:
            is_done = await has_state(
                task_client, t_id, TaskState.DONE, fail_early=TaskState.ERROR
            )
            if not is_done:
                return False
            not_done.remove(t_id)
    return True


@pytest.fixture  # noqa: F405
def typer_asyncio_patch() -> None:
    import nest_asyncio  # noqa: PLC0415

    nest_asyncio.apply()


def clear_dirs(config: WorkerConfig) -> None:
    shutil.rmtree(str(config.paths.filesystem))
    config.paths.filesystem.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(str(config.paths.artifacts))
    config.paths.artifacts.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(str(config.paths.workdir))
    config.paths.workdir.mkdir(parents=True, exist_ok=True)


def dev_worker_context(
    worker_id_prefix: str,
    *,
    is_async: bool,
    client: TemporalClient,
    activities: list[str] | None = None,
    workflows: list[str] | None = None,
    worker_config: WorkerConfig,
    event_loop: AbstractEventLoop | None = None,
    task_queue: str,
    dependencies: str | None = None,
    sandboxed: bool = True,
) -> AbstractAsyncContextManager[None]:
    worker_id = create_worker_id(worker_id_prefix)
    if not is_async:
        return _run_worker_in_separate_process(
            worker_id=worker_id,
            activities=activities,
            workflows=workflows,
            worker_config=worker_config.model_dump(),
            task_queue=task_queue,
            dependencies=dependencies,
            sandboxed=sandboxed,
        )
    registered_wfs, registered_acts, registered_deps, worker_config_cls = discover(
        workflows,
        act_names=activities,
        deps_name=dependencies,
    )
    cm = _erase_type(
        worker_context(
            worker_id,
            activities=registered_acts,
            workflows=registered_wfs,
            dependencies=registered_deps,
            worker_config=worker_config,
            client=client,
            event_loop=event_loop,
            task_queue=task_queue,
        )
    )
    return cm


def has_manifest_entry(
    paths: WorkerPaths, entry_type: type[ManifestEntry], *, doc_id: str, project: str
) -> bool:
    try:
        read_manifest_entry(paths, entry_type, doc_id=doc_id, project=project)
    except ArtifactNotFound:
        return False
    return True


@asynccontextmanager
async def _erase_type(cm: AbstractAsyncContextManager) -> AsyncGenerator[None, None]:
    async with cm:
        yield


@asynccontextmanager
async def _run_worker_in_separate_process(
    worker_id: str,
    *,
    activities: list[str] | None = None,
    workflows: list[str] | None = None,
    worker_config: dict,
    task_queue: str,
    dependencies: str | None = None,
    sandboxed: bool = True,
) -> AsyncGenerator[None, None]:
    ctx = multiprocessing.get_context("spawn")
    shutdown_event = ctx.Event()
    faulthandler.enable()
    kwargs = {
        "worker_id": worker_id,
        "activities": activities,
        "workflows": workflows,
        "worker_config": worker_config,
        "task_queue": task_queue,
        "dependencies": dependencies,
        "sandboxed": sandboxed,
        "shutdown_event": shutdown_event,
    }
    p = ctx.Process(target=_run_worker_process, kwargs=kwargs)
    p.start()
    try:
        yield
    finally:
        shutdown_event.set()
        p.join()
        if p.is_alive():
            p.terminate()


def _run_worker_process(
    worker_id: str,
    *,
    activities: list[str] | None = None,
    workflows: list[str] | None = None,
    worker_config: dict,
    event_loop: AbstractEventLoop | None = None,
    task_queue: str,
    dependencies: str | None = None,
    sandboxed: bool = True,
    shutdown_event: Event,
) -> None:
    async def _run() -> None:
        registered_wfs, registered_acts, registered_deps, worker_config_cls = discover(
            workflows,
            act_names=activities,
            deps_name=dependencies,
        )
        loaded_config = worker_config_cls.model_validate(worker_config)
        temporal_config = loaded_config.temporal
        runtime = Runtime(telemetry=TelemetryConfig())
        # We don't use config.to_temporal_client since we get a problem with the
        # temporal runtime not being properly recreated, we create it explicitely
        if temporal_config.prometheus_address is not None:
            telemetry_config = TelemetryConfig(
                metrics=PrometheusConfig(bind_address="0.0.0.0:9000")
            )
            runtime = Runtime(telemetry=telemetry_config)
        client = await TemporalClient.connect(
            target_host=temporal_config.host,
            namespace=temporal_config.namespace,
            runtime=runtime,
            data_converter=PYDANTIC_DATA_CONVERTER,
        )
        worker_ctx = worker_context(
            worker_id,
            activities=registered_acts,
            workflows=registered_wfs,
            worker_config=loaded_config,
            client=client,
            event_loop=event_loop,
            task_queue=task_queue,
            dependencies=registered_deps,
            sandboxed=sandboxed,
        )
        async with worker_ctx as worker:
            aws = [
                asyncio.create_task(asyncio.to_thread(shutdown_event.wait)),
                asyncio.create_task(worker.is_done()),
            ]
            await asyncio.wait(aws, return_when=asyncio.FIRST_COMPLETED)

    asyncio.run(_run())
