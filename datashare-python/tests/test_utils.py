import asyncio
import fcntl
import json
import os
import threading
import uuid
from concurrent.futures import ProcessPoolExecutor
from datetime import timedelta
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import AsyncMock, MagicMock, PropertyMock

import pytest
import temporalio
from _pytest.monkeypatch import MonkeyPatch

with temporalio.workflow.unsafe.imports_passed_through():
    from datashare_python.conftest import TEST_PROJECT
from temporalio import activity, workflow
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError

from datashare_python.constants import MANIFEST_JSON
from datashare_python.objects import (
    ArtifactType,
    DatashareModel,
    DocArtifact,
    ManifestEntry,
    TaskArgs,
    WorkerPaths,
)
from datashare_python.types_ import TemporalClient
from datashare_python.utils import (
    _LOCKED,
    SharedResources,
    activity_defn,
    activity_workdir,
    artifact_lock,
    artifacts_dir,
    positional_args_only,
    write_artifact,
)
from datashare_python.worker import datashare_worker


@positional_args_only
def hello_world_keyword(*, who: str) -> str:
    return f"hello {who}"


def test_keyword_safe_activity() -> None:
    # When
    try:
        activity.defn(hello_world_keyword)
    except Exception as e:
        raise AssertionError(
            "couldn't create activity from keyword only function "
        ) from e


@activity_defn(name="non_retriable")
async def non_retriable() -> None:
    raise ValueError("non retriable error occurred")


class DeserArg(DatashareModel):
    value: str


@activity_defn(name="non_retriable")
async def deser_test_act(arg: DeserArg) -> str:
    return arg.value


@workflow.defn(name="non_retriable_workflow")
class NonRetriableWorkflow:
    @workflow.run
    async def run(self) -> None:
        await workflow.execute_activity(
            non_retriable,
            task_queue="io",
            schedule_to_close_timeout=timedelta(seconds=30),
        )


@workflow.defn(name="test-deserialization-error")
class TestDeserializationErrorWorkflow:
    @workflow.run
    async def run(self, args: DeserArg) -> None:
        await workflow.execute_activity(
            deser_test_act,
            args=[args],
            task_queue="deser",
            schedule_to_close_timeout=timedelta(seconds=30),
        )


async def test_retriable(test_temporal_client_session: TemporalClient) -> None:
    # Given
    client = test_temporal_client_session
    workflow_id = f"workflow_{uuid.uuid4().hex}"
    worker_id = f"worker-{uuid.uuid4().hex}"
    worker = datashare_worker(
        client,
        worker_id=worker_id,
        task_queue="io",
        workflows=[NonRetriableWorkflow],
        activities=[non_retriable],
    )
    async with worker:
        with pytest.raises(WorkflowFailureError) as ctx:
            await client.execute_workflow(
                NonRetriableWorkflow.run, id=workflow_id, task_queue="io"
            )
        cause = ctx.value.cause.__cause__
        assert isinstance(cause, ApplicationError)
        assert cause.message == "non retriable error occurred"
        assert cause.non_retryable


async def test_deserialization_error(
    test_temporal_client_session: TemporalClient,
) -> None:
    # Given
    wrong_args = {"valueee": "some-value"}
    client = test_temporal_client_session
    workflow_id = f"workflow_{uuid.uuid4().hex}"
    worker_id = f"worker-{uuid.uuid4().hex}"
    worker = datashare_worker(
        client,
        worker_id=worker_id,
        task_queue="deser",
        workflows=[TestDeserializationErrorWorkflow],
        activities=[deser_test_act],
    )
    async with worker:
        with pytest.raises(WorkflowFailureError) as ctx:
            await client.execute_workflow(
                TestDeserializationErrorWorkflow.run,
                args=[wrong_args],
                id=workflow_id,
                task_queue="deser",
            )
        assert ctx.value.cause.non_retryable
        root_cause = ctx.value.cause.__cause__
        assert isinstance(root_cause, ApplicationError)
        assert "2 validation errors for DeserArg" in root_cause.message


class MockedArgs(TaskArgs):
    some_value: str

    def as_fingerprint(self) -> dict[str, Any]:
        return self._as_fingerprint()


class MockedManifestEntry(ManifestEntry):
    @classmethod
    def key(cls) -> str:
        return "mocked"


class MockedArtifact(DocArtifact):
    filename: ClassVar[str] = "mocked-structure"
    type: ClassVar[ArtifactType] = ArtifactType.STRUCTURE


def test_write_artifact(tmp_path: Path) -> None:
    from datashare_python.conftest import TEST_PROJECT  # noqa: PLC0415

    # Given
    args = MockedArgs(some_value="value")
    artifact_root = Path(tmp_path)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=artifact_root, workdir=Path("")
    )
    artifact_bytes = b"artifacts"
    manifest_entry = MockedManifestEntry.complete(args)
    artifact = MockedArtifact(
        project=TEST_PROJECT,
        doc_id="doc_id",
        artifact=artifact_bytes,
        manifest_entry=manifest_entry,
    )
    # When
    artifact_path = write_artifact(mocked_paths, artifact)
    # Then
    expected_artifact_cache = (
        Path(TEST_PROJECT) / "do" / "c_" / "doc_id" / "mocked-structure"
    )
    assert artifact_path == expected_artifact_cache
    artifact_dir = (artifact_root / artifact_path).parent
    assert artifact_dir.exists()
    assert artifact_dir.is_dir()
    manifest_path = artifact_dir / "manifest.json"
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text())
    expected_manifest = {
        "mocked": {
            "fingerprint": {"someValue": "value", "user": None},
            "label": None,
            "status": "complete",
            "taskId": None,
        }
    }
    assert manifest == expected_manifest
    artifact_path = artifact_dir / "mocked-structure"
    assert artifact_path.exists()
    assert artifact_path.read_bytes() == artifact_bytes


def test_write_artifact_with_existing_metadata(tmp_path: Path) -> None:
    from datashare_python.conftest import TEST_PROJECT  # noqa: PLC0415

    # Given
    args = MockedArgs(some_value="value")
    artifact_root = Path(tmp_path)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=artifact_root, workdir=Path("")
    )
    artifact_bytes = b"artifacts"
    manifest_entry = MockedManifestEntry.complete(args)
    artifact = MockedArtifact(
        project=TEST_PROJECT,
        doc_id="doc_id",
        artifact=artifact_bytes,
        manifest_entry=manifest_entry,
    )
    existing_manifest = {"some": "value"}
    artifact_dir = artifact_root / TEST_PROJECT / "do" / "c_" / "doc_id"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = artifact_dir / "manifest.json"
    manifest_path.write_text(json.dumps(existing_manifest))
    # When
    write_artifact(mocked_paths, artifact)
    # Then
    artifact_dir = artifact_root / TEST_PROJECT / "do" / "c_" / "doc_id"
    assert artifact_dir.exists()
    assert artifact_dir.is_dir()
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text())
    expected_manifest = {
        "mocked": {
            "fingerprint": {"someValue": "value", "user": None},
            "label": None,
            "status": "complete",
            "taskId": None,
        },
        "some": "value",
    }
    assert manifest == expected_manifest
    assert manifest == expected_manifest
    artifact_path = artifact_dir / "mocked-structure"
    assert artifact_path.exists()
    assert artifact_path.read_bytes() == artifact_bytes


def test_write_artifact_with_existing_legacy_metadata(tmp_path: Path) -> None:
    from datashare_python.conftest import TEST_PROJECT  # noqa: PLC0415

    # Given
    args = MockedArgs(some_value="value")
    artifact_root = Path(tmp_path)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=artifact_root, workdir=Path("")
    )
    artifact_bytes = b"artifacts"
    manifest_entry = MockedManifestEntry.complete(args)
    artifact = MockedArtifact(
        project=TEST_PROJECT,
        doc_id="doc_id",
        artifact=artifact_bytes,
        manifest_entry=manifest_entry,
    )
    existing_metadata = {"structure": "existing-structure"}
    artifact_dir = artifact_root / TEST_PROJECT / "do" / "c_" / "doc_id"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    meta_path = artifact_dir / "metadata.json"
    meta_path.write_text(json.dumps(existing_metadata))
    # When
    artifact_path = write_artifact(mocked_paths, artifact)
    # Then
    expected_artifact_path = (
        Path(TEST_PROJECT) / "do" / "c_" / "doc_id" / "mocked-structure"
    )
    assert artifact_path == expected_artifact_path
    artifact_dir = (artifact_root / artifact_path).parent
    assert artifact_dir.exists()
    assert artifact_dir.is_dir()
    meta_path = artifact_dir / "metadata.json"
    assert meta_path.exists()
    meta = json.loads(meta_path.read_text())
    assert meta == {"structure": MockedArtifact.filename}
    artifact_name = meta.get(ArtifactType.STRUCTURE)
    assert artifact_name is not None
    artifact_path = artifact_dir / artifact_name
    assert artifact_path.exists()
    assert artifact_path.read_bytes() == artifact_bytes


def test_overwrite_artifact(tmp_path: Path) -> None:
    from datashare_python.conftest import TEST_PROJECT  # noqa: PLC0415

    # Given
    args = MockedArgs(some_value="value")
    artifact_root = Path(tmp_path)
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=artifact_root, workdir=Path("")
    )
    manifest_entry = MockedManifestEntry.complete(args)
    first = MockedArtifact(
        project=TEST_PROJECT,
        doc_id="doc_id",
        artifact=b"first",
        manifest_entry=manifest_entry,
    )
    second = MockedArtifact(
        project=TEST_PROJECT,
        doc_id="doc_id",
        artifact=b"second",
        manifest_entry=manifest_entry,
    )
    write_artifact(mocked_paths, first)
    # When
    write_artifact(mocked_paths, second)
    # Then
    artifact_dir = artifact_root / TEST_PROJECT / "do" / "c_" / "doc_id"
    assert artifact_dir.exists()
    assert artifact_dir.is_dir()
    manifest_path = artifact_dir / "manifest.json"
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text())
    expected_manifest = {
        "mocked": {
            "fingerprint": {"someValue": "value", "user": None},
            "label": None,
            "status": "complete",
            "taskId": None,
        }
    }
    assert manifest == expected_manifest
    assert manifest == expected_manifest
    artifact_path = artifact_dir / "mocked-structure"
    assert artifact_path.exists()
    assert artifact_path.read_bytes() == b"second"


def _acquire_lock(
    paths: WorkerPaths, timeout_ms: int, *, doc_id: str, project: str
) -> str:
    with artifact_lock(paths, timeout_ms, doc_id=doc_id, project=project):
        return "acquired"


def test_artifact_lock_file(tmp_path: Path) -> None:
    # Given
    doc_id = "doc_id"
    project = TEST_PROJECT
    timeout_ms = 100
    artifact_dir = Path(tmp_path)
    paths = WorkerPaths(
        artifacts=artifact_dir, filesystem=artifact_dir, workdir=artifact_dir
    )
    lock_path = (
        paths.artifacts
        / artifacts_dir(doc_id, project=project)
        / f"{MANIFEST_JSON}.lock"
    )
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_CREAT | os.O_WRONLY)
    # The file lock is a POSIX file lock and doesn't work intra process
    pool = ProcessPoolExecutor(max_workers=1)
    # When
    with pool:
        fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        f = pool.submit(
            _acquire_lock, paths, timeout_ms, doc_id=doc_id, project=project
        )
    # Then
    expected = "failed to acquire lock"
    with pytest.raises(TimeoutError, match=expected):
        f.result()


def test_artifact_lock_file_is_freed(tmp_path: Path) -> None:
    # When
    timeout_ms = 100
    doc_id = "doc_id"
    project = TEST_PROJECT
    mocked_paths = WorkerPaths(
        filesystem=Path(""), artifacts=tmp_path, workdir=Path("")
    )
    with artifact_lock(mocked_paths, timeout_ms, doc_id=doc_id, project=project):
        pass
    # Then
    lock_path = mocked_paths.artifacts / f"{MANIFEST_JSON}.lock"
    assert not lock_path.exists()


async def _sleep_with_lock(
    sleep_s: int, paths: WorkerPaths, *, timeout_ms: int, doc_id: str, project: str
) -> None:
    with artifact_lock(paths, timeout_ms, doc_id=doc_id, project=project):
        await asyncio.sleep(sleep_s)


async def test_artifact_lock_in_process(tmp_path: Path) -> None:
    # Given
    sleep_s = 1
    timeout_ms = 100
    doc_id = "doc_id"
    paths = WorkerPaths(
        artifacts=Path(tmp_path), workdir=Path("workdir"), filesystem=Path("filesystem")
    )
    # When
    asyncio.create_task(
        _sleep_with_lock(
            sleep_s, paths, timeout_ms=timeout_ms, doc_id=doc_id, project=TEST_PROJECT
        )
    )
    # Then
    completed_without_timeout = _LOCKED.wait(sleep_s / 2)
    assert not completed_without_timeout


def test_get_or_cache_resource_new_key() -> None:
    # Given
    shared = SharedResources()
    new_key = "k"

    def factory() -> str:
        return "cached"

    # When
    with shared.get_or_cache_resource(new_key, factory) as from_cache:
        # Then
        assert from_cache == "cached"


def test_get_or_cache_resource_existing_key() -> None:
    # Given
    shared = SharedResources()
    existing_key = "k"

    def factory() -> str:
        return uuid.uuid4().hex

    # When
    with shared.get_or_cache_resource(existing_key, factory) as first:
        pass
    with shared.get_or_cache_resource(existing_key, factory) as second:
        pass
    # Then
    assert second == first


def test_get_or_cache_resource_released_resource_stays_cached() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    factory = MagicMock(side_effect=object)
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)
    # When
    with shared.get_or_cache_resource("k", factory) as first:
        pass
    with shared.get_or_cache_resource("k", factory) as second:
        pass
    # Then
    assert second is first
    factory.assert_called_once()
    eviction_callback.assert_not_called()


def test_get_or_cache_eviction_callback_is_called_on_exit() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    key = "k"
    factory = lambda: "value"  # noqa: E731
    shared = SharedResources(eviction_callback=eviction_callback)
    # When
    with shared, shared.get_or_cache_resource(key, factory):
        pass
    # Then
    eviction_callback.assert_called_once_with(key, "value")


def test_get_or_cache_resource_evicted_while_leased_defers_eviction_callback() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)
    # When
    with shared.get_or_cache_resource("k0", lambda: "leased"):
        with shared.get_or_cache_resource("k1", lambda: "other"):
            pass
        # Then
        eviction_callback.assert_not_called()
    eviction_callback.assert_called_once_with("k0", "leased")


def test_get_or_cache_resource_eviction_callback_waits_for_last_lease() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)
    # When
    with shared.get_or_cache_resource("k0", lambda: "leased") as first:
        with (
            shared.get_or_cache_resource("k0", lambda: "not_called") as second,
            shared.get_or_cache_resource("k1", lambda: "other"),
        ):
            pass
        # Then
        eviction_callback.assert_not_called()
    assert first == second == "leased"
    eviction_callback.assert_called_once_with("k0", "leased")


def test_get_or_cache_resource_released_resource_is_evicted_immediately() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)
    # When
    with shared.get_or_cache_resource("k0", lambda: "leased"):
        pass
    with shared.get_or_cache_resource("k1", lambda: "other"):
        pass
    # Then
    eviction_callback.assert_called_once_with("k0", "leased")


def test_get_or_cache_resource_exit_defers_eviction_callback_of_leased_resource() -> (
    None
):
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)
    lease = shared.get_or_cache_resource("k0", lambda: "leased")
    # When
    with shared:
        lease.__enter__()
    # Then
    eviction_callback.assert_not_called()
    lease.__exit__(None, None, None)
    eviction_callback.assert_called_once_with("k0", "leased")


def test_get_or_cache_resource_is_not_closed_by_concurrent_eviction() -> None:
    # Given
    class Resource:
        def __init__(self) -> None:
            self.closed = False

    shared = SharedResources(
        cache_size=1, eviction_callback=lambda _, r: setattr(r, "closed", True)
    )
    leased, evicted = threading.Event(), threading.Event()
    closed_while_leased = []

    def use_resource() -> None:
        with shared.get_or_cache_resource("k0", Resource) as resource:
            leased.set()
            evicted.wait(5)
            closed_while_leased.append(resource.closed)

    # When
    thread = threading.Thread(target=use_resource)
    thread.start()
    leased.wait(5)
    with shared.get_or_cache_resource("k1", Resource):
        pass
    evicted.set()
    thread.join()
    # Then
    assert closed_while_leased == [False]


async def test_async_get_or_cache_resource_evicted_while_leased_defers_eviction() -> (
    None
):
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=1, eviction_callback=eviction_callback)

    async def factory() -> str:
        return "leased"

    async def other_factory() -> str:
        return "other"

    # When
    async with shared.async_get_or_cache_resource("k0", factory) as first:
        async with shared.async_get_or_cache_resource("k0", other_factory) as second:
            pass
        async with shared.async_get_or_cache_resource("k1", other_factory):
            pass
        # Then
        eviction_callback.assert_not_called()
    assert first == second == "leased"
    eviction_callback.assert_called_once_with("k0", "leased")


async def test_eviction_callback_should_be_called_on_shared_resources_exit() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    shared = SharedResources(cache_size=10, eviction_callback=eviction_callback)

    async def factory() -> str:
        return "leased"

    # When
    with shared, shared.get_or_cache_resource("k0", factory):
        pass
    eviction_callback.assert_called_once()


async def test_get_or_cache_resource_with_refresh_should_trigger_eviction() -> None:
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    refresh_interval = 1
    cache_size = refresh_interval + 1
    shared = SharedResources(
        cache_size=cache_size,
        eviction_callback=eviction_callback,
        refresh_interval=refresh_interval,
    )
    factory = MagicMock(side_effect=object)

    # When
    with shared.get_or_cache_resource("k0", factory):
        eviction_callback.assert_not_called()
        with shared.get_or_cache_resource("k0", factory):
            eviction_callback.assert_not_called()
    # Then
    assert factory.call_count == 2
    assert eviction_callback.call_count == 1


async def test_async_get_or_cache_resource_with_refresh_should_trigger_eviction() -> (
    None
):
    # Given
    mock = MagicMock()
    eviction_callback = mock.evict
    refresh_interval = 1
    cache_size = refresh_interval + 1
    shared = SharedResources(
        cache_size=cache_size,
        eviction_callback=eviction_callback,
        refresh_interval=refresh_interval,
    )
    factory = AsyncMock(side_effect=object)

    # When
    async with shared.async_get_or_cache_resource("k0", factory):
        eviction_callback.assert_not_called()
        async with shared.async_get_or_cache_resource("k0", factory):
            eviction_callback.assert_not_called()
    # Then
    assert factory.call_count == 2
    assert eviction_callback.call_count == 1


@pytest.mark.parametrize(
    ("wf_context", "act_context", "run_context", "expected_work_dir"),
    [
        (
            True,
            True,
            True,
            Path(
                "workdir",
                TEST_PROJECT,
                "wf_type",
                "act_type",
                "__cache__",
                "caching_key",
            ),
        ),
        (
            True,
            True,
            False,
            Path(
                "workdir",
                TEST_PROJECT,
                "wf_type",
                "act_type",
                "__cache__",
                "caching_key",
            ),
        ),
        (
            True,
            False,
            True,
            Path("workdir", TEST_PROJECT, "wf_type", "__cache__", "caching_key"),
        ),
        (
            True,
            False,
            False,
            Path("workdir", TEST_PROJECT, "wf_type", "__cache__", "caching_key"),
        ),
        (
            False,
            True,
            True,
            Path("workdir", TEST_PROJECT, "act_type", "__cache__", "caching_key"),
        ),
        (
            False,
            True,
            False,
            Path("workdir", TEST_PROJECT, "act_type", "__cache__", "caching_key"),
        ),
    ],
)
def test_cached_activity_workdir(
    *,
    wf_context: bool,
    act_context: bool,
    run_context: bool,
    expected_work_dir: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    # Given
    caching_key = "caching_key"
    mocked_paths = WorkerPaths(
        workdir=Path("workdir"),
        artifacts=Path("artifacts"),
        filesystem=Path("filesystem"),
    )
    mocked_info = MagicMock()
    type(mocked_info).workflow_type = PropertyMock(return_value="wf_type")
    type(mocked_info).activity_type = PropertyMock(return_value="act_type")
    monkeypatch.setattr(activity, "info", lambda: mocked_info)
    # When
    workdir = activity_workdir(
        mocked_paths,
        project=TEST_PROJECT,
        caching_key=caching_key,
        wf_context=wf_context,
        act_context=act_context,
        run_context=run_context,
    )
    # Then
    assert workdir == expected_work_dir
