import asyncio
import contextlib
import fcntl
import inspect
import json
import logging
import os
import shutil
import sys
import threading
import time
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterable,
    Sequence,
)
from copy import deepcopy
from dataclasses import dataclass
from functools import cache, wraps
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from typing import Any, Protocol, Self, TypeVar
from uuid import uuid4

import temporalio
from aiofile import async_open
from lru import LRU
from pydantic import TypeAdapter, ValidationError
from pydantic.alias_generators import to_snake
from temporalio import activity, workflow
from temporalio.api.common.v1 import Payload
from temporalio.client import Client
from temporalio.common import RetryPolicy, SearchAttributeKey
from temporalio.contrib.pydantic import PydanticJSONPlainPayloadConverter, ToJsonOptions
from temporalio.converter import (
    CompositePayloadConverter,
    DataConverter,
    DefaultPayloadConverter,
    JSONPlainPayloadConverter,
)
from temporalio.exceptions import ApplicationError

from datashare_python.config import ActivityTimeouts
from datashare_python.types_ import (
    AsyncProgressRateHandler,
    RawSyncProgressHandler,
    SyncProgressRateHandler,
)

from .constants import MANIFEST_JSON, METADATA_JSON
from .exceptions import (
    ArtifactNotFound,
    InvalidManifest,
    ManifestNotFound,
    ManifestUpdateFailure,
)
from .mimetypes_ import types_map
from .objects import (
    ArtifactType,
    BaseModel,
    ByteRangesPagination,
    DatashareFile,
    DocArtifact,
    Document,
    ErrorSource,
    FilesystemPagination,
    ManifestEntry,
    ProcessedFile,
    ProcessingError,
    StructureArtifact,
    StructureManifestEntry,
    WorkerFile,
    WorkerPaths,
)
from .types_ import RawAsyncProgressHandler

_CACHE_DIR = "__cache__"

logger = logging.getLogger(__name__)

DependencyLabel = str | None
DependencySetup = Callable[..., None]
DependencyAsyncSetup = Callable[..., Coroutine[None, None, None]]

PROGRESS_HANDLER_ARG = "progress"

_NEVER_RETRIABLES = {
    "ValidationError",
    "TypeError",
    "PydanticSchemaGenerationError",
    "PydanticSerializationError",
}

_ARTIFACT_LOCK = threading.Lock()
# For test
_LOCKED = threading.Event()


@dataclass(frozen=True)
class Progress:
    max_progress: float
    current: float = 0.0

    @property
    def progress(self) -> float:
        if self.max_progress == 0.0:
            return 0.0
        return self.current / self.max_progress


@dataclass(frozen=True)
class ProgressSignal:
    run_id: str
    activity_id: str
    progress: float = 0.0  # TODO: add validation that it should be between 0..1
    weight: float = 1.0

    def to_progress(self) -> Progress:
        return Progress(current=self.progress * self.weight, max_progress=self.weight)


class ActivityWithProgress:
    def __init__(
        self,
        temporal_client: Client,
        event_loop: asyncio.AbstractEventLoop | None = None,
    ):
        self._temporal_client = temporal_client
        self._event_loop = event_loop or asyncio.get_event_loop()


class WorkflowWithProgress:
    def __init__(self):
        self._progress: dict[tuple[str, str], Progress] = dict()
        self._update_lock = asyncio.Lock()

    @workflow.signal
    async def update_progress(self, signal: ProgressSignal) -> None:
        async with self._update_lock:
            # TODO: remove this log
            key = (signal.run_id, signal.activity_id)
            self._progress[key] = signal.to_progress()
            progress = sum(p.current for p in self._progress.values())
            max_progress = sum(p.max_progress for p in self._progress.values())
            attributes = [
                SearchAttributeKey.for_float("Progress").value_set(progress),
                SearchAttributeKey.for_float("MaxProgress").value_set(max_progress),
            ]
            workflow.upsert_search_attributes(attributes)


def _retry_policy_with_default(retry_policy: RetryPolicy | None) -> RetryPolicy:
    if retry_policy is None:
        retry_policy = RetryPolicy(non_retryable_error_types=[], maximum_attempts=3)
    retry_policy = deepcopy(retry_policy)
    non_retryable_error_types = (
        retry_policy.non_retryable_error_types
        if retry_policy.non_retryable_error_types is not None
        else []
    )
    non_retryable_error_types = set(non_retryable_error_types)
    non_retryable_error_types.update(_NEVER_RETRIABLES)
    retry_policy.non_retryable_error_types = list(non_retryable_error_types)
    return retry_policy


async def execute_activity(
    activity: Callable | str,
    task_queue: str,
    arg: Any = temporalio.common._arg_unset,
    *,
    args: list | None = None,
    timeouts: ActivityTimeouts | None = None,
    retry_policy: temporalio.common.RetryPolicy | None = None,
) -> Any:
    if timeouts is None:
        timeouts = ActivityTimeouts()
    if args is None:
        args = []
    retry_policy = _retry_policy_with_default(retry_policy)
    return await workflow.execute_activity(
        activity,
        arg=arg,
        args=args,
        task_queue=task_queue,
        retry_policy=retry_policy,
        start_to_close_timeout=timeouts.start_to_close,
        heartbeat_timeout=timeouts.heartbeat,
    )


def positional_args_only[**P, T](activity_fn: Callable[P, T]) -> Callable[P, T]:
    sig = inspect.signature(activity_fn)

    # Keep track of kwargs-only
    params = list(sig.parameters.values())
    keyword_only = {p.name for p in params if p.kind == inspect.Parameter.KEYWORD_ONLY}

    if inspect.iscoroutinefunction(activity_fn):

        @wraps(activity_fn)
        async def wrapper(*args, **kwargs) -> T:
            # recreate kwargs from pargs
            new_args, new_kwargs = _unpack_positional_args(args, keyword_only, params)
            return await activity_fn(*new_args, **new_kwargs, **kwargs)

    else:

        @wraps(activity_fn)
        def wrapper(*args, **kwargs) -> T:
            # recreate kwargs from pargs
            new_args, new_kwargs = _unpack_positional_args(args, keyword_only, params)
            return activity_fn(*new_args, **new_kwargs, **kwargs)

    # Update the decorated function signature to appear as p-args only
    new_params = [
        p.replace(kind=inspect.Parameter.POSITIONAL_OR_KEYWORD)
        if p.kind == inspect.Parameter.KEYWORD_ONLY
        else p
        for p in params
    ]
    wrapper.__signature__ = sig.replace(parameters=new_params)

    return wrapper


def _unpack_positional_args(
    args: tuple, keyword_only_names: set[str], params: list
) -> tuple[list, dict]:
    new_args = []
    new_kwargs = dict()
    for value, param in zip(args, params, strict=False):
        if param.name in keyword_only_names:
            new_kwargs[param.name] = value
        else:
            new_args.append(value)
    return new_args, new_kwargs


def with_retriables[**P, T](
    logger: logging.Logger, retriables: set[type[Exception]] = None
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    if retriables is None:

        def decorator(activity_fn: Callable[P, T]) -> Callable[P, T]:
            if inspect.iscoroutinefunction(activity_fn):

                @wraps(activity_fn)
                async def wrapper(*args, **kwargs) -> T:
                    try:
                        return await activity_fn(*args, **kwargs)
                    except Exception as e:
                        logger.exception("failing activity due to non retriable error")
                        raise fatal_error_from_exception(e) from e
            else:

                @wraps(activity_fn)
                def wrapper(*args, **kwargs) -> T:
                    try:
                        return activity_fn(*args, **kwargs)
                    except Exception as e:
                        logger.exception("failing activity due to non retriable error")
                        raise fatal_error_from_exception(e) from e

            return wrapper

        return decorator

    def decorator(activity_fn: Callable[P, T]) -> Callable[P, T]:
        if inspect.iscoroutinefunction(activity_fn):

            @wraps(activity_fn)
            async def wrapper(*args, **kwargs) -> T:
                try:
                    return await activity_fn(*args, **kwargs)
                except retriables:
                    logger.exception(
                        "retriable error occurred during activity, will retry !"
                    )
                    raise
                except Exception as e:
                    logger.exception("failing activity due to non retriable error")
                    raise fatal_error_from_exception(e) from e

        else:

            @wraps(activity_fn)
            def wrapper(*args, **kwargs) -> T:
                try:
                    return activity_fn(*args, **kwargs)
                except retriables:
                    logger.exception(
                        "retriable error occurred during activity, will retry !"
                    )
                    raise
                except Exception as e:
                    logger.exception("failing activity due to non retriable error")
                    raise fatal_error_from_exception(e) from e

        return wrapper

    return decorator


def activity_defn[**P, T](
    name: str,
    retriables: set[type[Exception]] = None,
    logger: logging.Logger | None = None,
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    if logger is None:
        frame = inspect.stack()[1]
        caller_module = inspect.getmodule(frame[0])
        logger = logging.getLogger(caller_module.__name__)

    def decorator(activity_fn: Callable[P, T]) -> Callable[P, T]:
        activity_fn = positional_args_only(activity_fn)
        activity_fn = with_retriables(logger, retriables)(activity_fn)
        activity_fn = activity.defn(activity_fn, name=name)

        is_async = inspect.iscoroutinefunction(activity_fn)
        if is_async:

            @wraps(activity_fn)
            async def wrapper(*args, **kwargs) -> T:
                return await activity_fn(*args, **kwargs)
        else:

            @wraps(activity_fn)
            def wrapper(*args, **kwargs) -> T:
                return activity_fn(*args, **kwargs)

        return wrapper

    return decorator


def fatal_error_from_exception(exc: Exception) -> ApplicationError:
    exc_type = exc.__class__.__name__
    details = f"{exc_type}: {exc}"
    return ApplicationError(str(exc), details, type=exc_type, non_retryable=True)


def to_raw_async_progress(
    progress: AsyncProgressRateHandler, max_progress: int
) -> RawAsyncProgressHandler:
    if not max_progress > 0:
        raise ValueError("max_progress must be > 0")

    async def raw(p: int, *, force: bool = False) -> None:
        await progress(p / max_progress, force=force)

    return raw


def to_incremental_async_progress(
    progress: RawAsyncProgressHandler,
) -> RawAsyncProgressHandler:
    offset = 0

    async def incremental(p: int, *, force: bool = False) -> None:
        nonlocal offset
        offset += p
        await progress(offset, force=force)

    return incremental


def to_raw_sync_progress(
    progress: SyncProgressRateHandler, max_progress: int
) -> RawSyncProgressHandler:
    if not max_progress > 0:
        raise ValueError("max_progress must be > 0")

    def raw(
        iteration: int, event_loop: asyncio.AbstractEventLoop, *, force: bool = False
    ) -> None:
        progress(iteration / max_progress, event_loop, force=force)

    return raw


def to_scaled_async_progress(
    progress: AsyncProgressRateHandler, *, start: float = 0.0, end: float = 1.0
) -> AsyncProgressRateHandler:
    if not 0 <= start < end:
        raise ValueError("start must be [0, end[")
    if not start < end <= 1.0:
        raise ValueError("end must be ]start, 1.0]")

    async def _scaled(p: float, *, force: bool = False) -> None:
        await progress(start + p * (end - start), force=force)

    return _scaled


def safe_dir(doc_id: str) -> Path:
    if len(doc_id) < 4:
        raise ValueError(f"expected doc_id to be at least 4, found {doc_id}")
    return Path(doc_id[:2], doc_id[2:4])


def artifacts_dir(doc_id: str, *, project: str) -> Path:
    return Path(project, safe_dir(doc_id), doc_id)


def read_manifest_entry[M: ManifestEntry](
    paths: WorkerPaths, entry_cls: type[M], *, doc_id: str, project: str
) -> M:
    _, manifest = _read_manifest_backward_compatible(
        paths.artifacts, doc_id=doc_id, project=project
    )
    key = entry_cls.key()
    manifest_entry = manifest.get(key)
    if manifest_entry is None:
        raise ArtifactNotFound(doc_id, entry_cls)
    return entry_cls.model_validate(manifest_entry)


async def async_read_artifact(
    paths: WorkerPaths, doc_id: str, artifact_type: type[DocArtifact], *, project: str
) -> bytes:
    # Reading the manifest can be long, we load it only if the artifact exists then
    # we check that the entry is in the manifest
    artifact_path = (
        paths.artifacts
        / artifacts_dir(doc_id, project=project)
        / artifact_type.filename
    )
    if not artifact_path.exists():
        raise ArtifactNotFound(doc_id, artifact_type)
    m_path = paths.artifacts / _manifest_path(doc_id, project=project)

    try:
        async with async_open(m_path, "r") as f:
            manifest_json = await f.read()
    except OSError as e:
        raise ArtifactNotFound(doc_id, artifact_type) from e

    manifest = json.loads(manifest_json)
    if artifact_type.type.value not in manifest:
        raise ArtifactNotFound(doc_id, artifact_type)

    try:
        async with async_open(artifact_path, "rb") as f:
            return await f.read()
    except OSError as e:
        raise ArtifactNotFound(doc_id, artifact_type) from e


async def async_has_artifact(
    paths: WorkerPaths, doc_id: str, artifact_type: type[DocArtifact], *, project: str
) -> bool:
    # Reading the manifest can be long, we load it only if the artifact exists then
    # we check that the entry is in the manifest
    artifact_path = (
        paths.artifacts
        / artifacts_dir(doc_id, project=project)
        / artifact_type.filename
    )
    if not artifact_path.exists():
        return False
    m_path = paths.artifacts / _manifest_path(doc_id, project=project)
    try:
        async with async_open(m_path, "r") as f:
            manifest_json = await f.read()
    except OSError as e:
        raise ManifestNotFound(doc_id) from e

    manifest = json.loads(manifest_json)
    return artifact_type.type.value in manifest


def _metadata_path(doc_id: str, *, project: str) -> Path:
    metadata_path = artifacts_dir(doc_id, project=project) / METADATA_JSON
    return metadata_path


def _manifest_path(doc_id: str, *, project: str) -> Path:
    manifest_path = artifacts_dir(doc_id, project=project) / MANIFEST_JSON
    return manifest_path


def _read_artifact_manifest(root: Path, *, doc_id: str, project: str) -> dict:
    m_path = root / _manifest_path(doc_id, project=project)
    if not m_path.exists():
        m_path = root / _metadata_path(doc_id, project=project)
        if not m_path.exists():
            msg = f"couldn't find manifest nor metadata for {doc_id}"
            raise FileNotFoundError(msg)
    try:
        return json.loads(m_path.read_text())
    except json.JSONDecodeError as e:
        raise InvalidManifest(doc_id) from e


def update_manifests(
    paths: WorkerPaths, doc_ids: Iterable[str], *, project: str, entry: ManifestEntry
) -> None:
    failures = []
    for d in doc_ids:
        # Failure to update may trigger inconsistencies between task output and
        # manifest state (for instance when task output is stored in the index).
        # Let's update what we can and raise only at the end
        try:
            _update_manifest(paths.artifacts, doc_id=d, project=project, entry=entry)
        except ManifestUpdateFailure as e:
            failures.append(e)
    if failures:
        failed_ids = [f.doc_id for f in failures]
        msg = f"failed to update manifest for docs {failed_ids}"
        raise ExceptionGroup(msg, failures)


def _update_manifest(
    root: Path, *, doc_id: str, project: str, entry: ManifestEntry
) -> None:
    as_dict = entry.model_dump(mode="json", by_alias=True)
    try:
        manifest_path, manifest = _read_manifest_backward_compatible(
            root, doc_id=doc_id, project=project
        )
    except OSError as e:
        raise ManifestUpdateFailure(doc_id) from e
    manifest[entry.key()] = as_dict
    manifest_path.parent.mkdir(exist_ok=True, parents=True)
    manifest_path.write_text(json.dumps(manifest))


def write_artifact(
    paths: WorkerPaths, artifact: DocArtifact, lock_timeout_ms: int = 30_000
) -> Path:
    # TODO: WARNING many writers could write at the time, to avoid inconsistent
    #  states we should handle this somehow
    artifact_root = paths.artifacts
    doc_id = artifact.doc_id
    project = artifact.project
    # We're using POSIX locks which are not exclusive to filedescriptors
    # but to processes, we hence have to ensure several threads from the same
    # Python process acquire the lock at the same time. We're using a python mutex lock
    with artifact_lock(
        paths, lock_timeout_ms, doc_id=doc_id, project=project
    ) as artifact_dir:
        artifact_path = artifact_dir / artifact.filename
        # Read the metadata first (things could go wrong here in case someone is reading
        # at the same time). We read in a backward compatible wat and write to that same
        # location. We don't take responsibility for migrating the data, the DS back
        # will do it
        manifest_path, manifest = _read_manifest_backward_compatible(
            artifact_root, doc_id=doc_id, project=project
        )
        is_legacy = manifest_path.name == "metadata.json"
        # Pop the status key from the manifest before writing
        manifest_entry = manifest.get(artifact.type)
        if manifest_entry is not None and not is_legacy:
            manifest[artifact.type].pop("status", None)
            manifest_path.write_text(json.dumps(manifest))
        # Write the artifact
        _write_artifact_bytes(artifact_path, artifact.artifact)
        # Update the manifest entry with details and new states
        if is_legacy:
            manifest_entry = str(artifact_path.relative_to(artifact_dir))
            manifest[artifact.type] = manifest_entry
            manifest_path.write_text(json.dumps(manifest))
        else:
            manifest_entry = artifact.manifest_entry
            _update_manifest(
                artifact_root,
                doc_id=doc_id,
                project=project,
                entry=manifest_entry,
            )
        return artifact_path.relative_to(artifact_root)


@contextlib.contextmanager
def _set_event() -> Generator[None, None, None]:
    try:
        _LOCKED.set()
        yield
    finally:
        _LOCKED.clear()


@contextlib.contextmanager
def artifact_lock(
    paths: WorkerPaths, lock_timeout_ms: int, *, doc_id: str, project: str
) -> Generator[Path, None, None]:
    artifact_root = paths.artifacts
    artifact_dir = artifact_root / artifacts_dir(doc_id, project=project)
    artifact_dir.mkdir(exist_ok=True, parents=True)
    lock_path = artifact_dir / f"{MANIFEST_JSON}.lock"
    acquired = False
    fd = os.open(lock_path, os.O_CREAT | os.O_WRONLY)
    try:
        with _ARTIFACT_LOCK, _set_event():
            start = time.time()
            timeout_s = lock_timeout_ms / 1000
            while time.time() - start < timeout_s:
                try:
                    _, acquired = fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB), True
                except OSError:
                    # TODO: we shouldn't block here, use asyncio instead
                    time.sleep(0.02)
                    continue
                yield artifact_dir
                return
            msg = (
                f"failed to acquire lock on {lock_path} in less than "
                f"{lock_timeout_ms} ms."
            )
            raise TimeoutError(msg)
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)
        if acquired:
            lock_path.unlink(missing_ok=True)


def _read_manifest_backward_compatible(
    root: Path, *, doc_id: str, project: str
) -> tuple[Path, dict[str, Any]]:
    manifest_path = root / _manifest_path(doc_id, project=project)
    if manifest_path.exists():
        return manifest_path, _read_artifact_manifest(
            root, doc_id=doc_id, project=project
        )
    meta_path = root / _metadata_path(doc_id, project=project)
    if meta_path.exists():
        return meta_path, _read_artifact_manifest(root, doc_id=doc_id, project=project)
    return manifest_path, dict()


def _write_artifact_bytes(path: Path, artifact: bytes | BytesIO | Path) -> None:
    match artifact:
        case bytes():
            path.write_bytes(artifact)
        case BytesIO():
            with path.open("wb") as f:
                f.write(artifact.read())
        case Path():
            _remove_previous_artifacts(path)
            shutil.move(artifact, path)
        case _:
            msg = f"unsupported artifact type: {artifact.__class__.__name__}"
            raise ValueError(msg)


def _remove_previous_artifacts(path: Path) -> None:
    if isinstance(path, Path) and path.exists():
        with contextlib.suppress(FileNotFoundError):
            shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def debuggable_name(
    path: str, component_size_limit: int = 10, *, deterministic: bool = False
) -> str:
    path = Path(path)
    displayable_file_name = [c[:component_size_limit] for c in path.parts]
    uuid = sha256(str(path).encode()).hexdigest() if deterministic else uuid4().hex
    uuid = uuid[:20]
    return f"{uuid}-{'--'.join(displayable_file_name)}"


def contextual_id(
    *, wf_context: bool = True, act_context: bool = False, run_context: bool = False
) -> str:
    contextual_id = []
    act_info = activity.info()
    if not wf_context and not act_context:
        raise ValueError("at least one of wf_context and act_context must be True")
    if wf_context:
        contextual_id.append(act_info.workflow_id)
        if run_context:
            contextual_id.append(act_info.workflow_run_id)
    if act_context:
        contextual_id.append(act_info.activity_type)
        contextual_id.append(act_info.activity_id)
        if run_context:
            contextual_id.append(act_info.activity_run_id)
    return "-".join(contextual_id)


# TODO: deprecated, remove me at the next breaking
activity_contextual_id = contextual_id


def _contextual_path(
    *,
    wf_context: bool = True,
    act_context: bool = True,
    run_context: bool = False,
    caching_key: str | None = None,
) -> Path:
    act_info = activity.info()
    path = []
    if not wf_context and not act_context:
        raise ValueError("at least one of wf_context and act_context must be True")
    if wf_context:
        path = [act_info.workflow_type]
        if not caching_key:
            path.append(act_info.workflow_id)
            if run_context:
                path.append(act_info.workflow_run_id)
    if act_context:
        path.append(act_info.activity_type)
        if not caching_key:
            path.append(act_info.activity_id)
            if run_context:
                path.append(act_info.activity_run_id)
    if caching_key:
        path += [_CACHE_DIR, caching_key]
    return Path(*path)


def activity_workdir(
    paths: WorkerPaths,
    project: str,
    *,
    wf_context: bool = True,
    act_context: bool = True,
    run_context: bool = False,
    caching_key: str | None = None,
) -> Path:
    ctx_path = _contextual_path(
        wf_context=wf_context,
        act_context=act_context,
        run_context=run_context,
        caching_key=caching_key,
    )
    return paths.workdir.joinpath(project, ctx_path)


def symlink_embedded_document_to_workdir(
    doc: Document, paths: WorkerPaths
) -> ProcessedFile:
    ds_file = DatashareFile.from_parent(doc)
    if doc.is_root_document:
        return ds_file
    symlinks_dir = paths.workdir / doc.project / "symlinks"
    symlink_path = symlinks_dir / safe_dir(doc.id) / doc.id / doc.resource_name
    symlink_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path = ds_file.locate(paths)
    with contextlib.suppress(FileExistsError):
        os.symlink(raw_path, symlink_path)
    return WorkerFile.from_parent(ds_file, symlink_path, paths)


def artifact_path(
    doc_id: str,
    artifact_type: type[DocArtifact],
    *,
    project: str,
    root: Path,
) -> Path:
    return root / artifacts_dir(doc_id, project=project) / artifact_type.filename


def read_jsonl(path: Path) -> Iterable[dict]:
    with path.open() as f:
        for line in f:
            line = line.strip()  # noqa: PLW2901
            if line:
                yield json.loads(line)


M = TypeVar("M", bound=BaseModel)


def read_jsonl_as[M](
    path: Path, processed_file_cls: type[M] | TypeAdapter[M]
) -> Iterable[M]:
    if isinstance(processed_file_cls, TypeAdapter):
        deser_fn = processed_file_cls.validate_python
    else:
        deser_fn = processed_file_cls.model_validate
    return (deser_fn(d) for d in read_jsonl(path))


async def async_read_jsonl_as[M](
    path: Path, processed_file_cls: type[M] | TypeAdapter[M]
) -> AsyncIterable[M]:
    if isinstance(processed_file_cls, TypeAdapter):
        deser_fn = processed_file_cls.validate_json
    else:
        deser_fn = processed_file_cls.model_validate_json
    async with async_open(path, "r") as f:
        async for line in f:
            line = line.strip()  # noqa: PLW2901
            if line:
                yield deser_fn(line)


async def write_batches(
    batches: AsyncIterable[list[ProcessedFile]] | Iterable[list[ProcessedFile]],
    path: Path,
    batch_offset: int = 0,
    prefix: str = "batch_",
) -> AsyncIterable[Path]:
    if hasattr(batches, "__aiter__"):
        async for b in _async_write_batches(batches, path, batch_offset, prefix):
            yield b
        return
    async for b in _write_batches(batches, path, batch_offset, prefix):
        yield b


async def _async_write_batches(
    batches: AsyncIterable[list[ProcessedFile]],
    root: Path,
    batch_offset: int,
    prefix: str,
) -> AsyncIterable[Path]:
    batch_id = batch_offset
    async for batch in batches:
        batch_path = root / f"{batch_id // 1000}" / f"{prefix}{batch_id}.jsonl"
        batch_path.parent.mkdir(parents=True, exist_ok=True)
        async with async_open(batch_path, "w") as f:
            for fs_doc in batch:
                serialized = fs_doc.model_dump_json(
                    exclude_none=True, polymorphic_serialization=True
                )
                await f.write(f"{serialized}\n")
        yield batch_path
        batch_id += 1


async def _write_batches(
    batches: Iterable[list[ProcessedFile]],
    root: Path,
    batch_offset: int,
    prefix: str,
) -> AsyncIterable[Path]:
    batch_id = batch_offset
    for batch in batches:
        batch_path = root / f"{batch_id // 1000}" / f"{prefix}{batch_id}.jsonl"
        batch_path.parent.mkdir(parents=True, exist_ok=True)
        async with async_open(batch_path, "w") as f:
            for fs_doc in batch:
                serialized = fs_doc.model_dump_json(
                    exclude_none=True, polymorphic_serialization=True
                )
                await f.write(f"{serialized}\n")
        yield batch_path
        batch_id += 1


@cache
def ext_to_mime_types(ext: str) -> set[str]:
    # All particular cases
    match ext:
        case ".nxml" | ".dclg" | ".dclg_xml":
            return ext_to_mime_types(".xml")
        case ".qmd" | ".rmd":
            return ext_to_mime_types(".md")
        case ".xbrl":
            return ext_to_mime_types(".html")
        case ".j2c" | ".j2k" | ".jpc" | ".jpf" | ".jpx":
            return ext_to_mime_types(".jp2")
        case ".rgba":
            return ext_to_mime_types(".png")
        case ".svm":
            return ext_to_mime_types(".wmf")
        case ".uof" | ".uop" | ".uos" | ".uot":
            return ext_to_mime_types(".xml")
        case ".dclg.xml":
            return ext_to_mime_types(".xml")
        case ".msg":
            return ext_to_mime_types(".eml")
    try:
        return types_map()[ext]
    except KeyError as e:
        raise ValueError(f"unsupported mimetype {ext}") from e


async def publish_and_consume(
    publisher: asyncio.Task,
    publisher_completion_callback: Callable[[], None],
    *,
    consumer: asyncio.Task,
) -> tuple[Any, Any]:
    # Publish and consume concurrently
    logger.debug("starting publish and subscribe")
    done, pending = await asyncio.wait(
        [publisher, consumer], return_when=asyncio.FIRST_COMPLETED
    )
    for d in done:
        # Stop everything case of exception
        exc = d.exception()
        if exc:
            for p in pending:
                p.cancel()
            raise exc
    # Wait for publish to be done and push the poison pill to stop consuming
    p_res = await publisher
    publisher_completion_callback()
    logger.debug("done publishing, waiting for consumer to complete...")
    # Wait for consumption to be done
    c_res = await consumer
    logger.debug("done consuming !")
    return p_res, c_res


class _PydanticPayloadConverter(CompositePayloadConverter):
    def __init__(self) -> None:
        json_payload_converter = PydanticJSONPlainPayloadConverter(
            ToJsonOptions(exclude_unset=False)
        )
        super().__init__(
            *(
                c
                if not isinstance(c, JSONPlainPayloadConverter)
                else json_payload_converter
                for c in DefaultPayloadConverter.default_encoding_payload_converters
            )
        )

    def from_payloads(
        self, payloads: Sequence[Payload], type_hints: list[type] | None = None
    ) -> list[Any]:
        try:
            return super().from_payloads(payloads, type_hints)
        except (TypeError, ValidationError) as e:
            logger.exception("failing activity due to non retriable error")
            raise fatal_error_from_exception(e) from e

    def to_payloads(self, values: Sequence[Any]) -> list[Payload]:
        try:
            return super().to_payloads(values)
        except (TypeError, ValidationError) as e:
            logger.exception("failing activity due to non retriable error")
            raise fatal_error_from_exception(e) from e


PYDANTIC_DATA_CONVERTER = DataConverter(
    payload_converter_class=_PydanticPayloadConverter
)


class SharedResources:
    def __init__(
        self,
        cache_size: int = 1,
        eviction_callback: Callable[[Any, Any], None] | None = None,
        refresh_interval: int | None = None,
    ) -> None:
        self._eviction_callback = eviction_callback
        self._cache = LRU(cache_size, self._on_evict)
        self._refresh_interval = refresh_interval
        self._sentinel = object()
        # Leased resources are tracked by id, evicting a leased resource defers the
        # eviction callback until its last lease is released
        self._lock = threading.Lock()
        self._n_leases: dict[int, int] = dict()
        self._pending_evictions: dict[int, tuple[Any, Any]] = dict()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:  # noqa: ANN001
        for k, v in self._cache.items():
            self._on_evict(k, v)

    @contextlib.contextmanager
    def get_or_cache_resource(
        self, key: str, default_factory: Callable[[], Any]
    ) -> Generator[Any, None, None]:
        """Get or cache a resource, leasing it for the duration of the context.

        A resource evicted while leased stays usable, its eviction callback only runs
        once all its leases have been released.

        :param key: resource cache key
        :param default_factory: resource factory, called on cache miss
        :return: the cached resource
        """
        value = self._get_and_acquire(key)
        if value is self._sentinel:
            # The factory can be long to complete (that's one of the reason we want to
            # cache its results). Because we don't lock the factory call, together with
            # the cache update, in case of concurrent access, quicker factories will
            # complete first and will stay longer in the cache. This is fine, the
            # alternative is to lock factory + cache update to avoid concurrent access
            # but this will mean waiting for the first factory call to complete, this
            # can potentially imply longer waits than no getting the value from the
            # cache
            value = default_factory()
            self._cache_and_acquire(key, value)
        try:
            yield value
        finally:
            self._release(value)

    @contextlib.asynccontextmanager
    async def async_get_or_cache_resource(
        self, key: str, default_factory: Callable[[], Awaitable[Any]]
    ) -> AsyncGenerator[Any, None]:
        """Async version of get_or_cache_resource.

        :param key: resource cache key
        :param default_factory: async resource factory, awaited on cache miss
        :return: the cached resource
        """
        value = self._get_and_acquire(key)
        if value is self._sentinel:
            # The factory can be long to complete (that's one of the reason we want to
            # cache its results). Because we don't lock the factory call, together with
            # the cache update, in case of concurrent access, quicker factories will
            # complete first and will stay longer in the cache. This is fine, the
            # alternative is to lock factory + cache update to avoid concurrent access
            # but this will mean waiting for the first factory call to complete, this
            # can potentially imply longer waits than no getting the value from the
            # cache
            value = await default_factory()
            self._cache_and_acquire(key, value)
        try:
            yield value
        finally:
            self._release(value)

    def _get_and_acquire(self, key: str) -> Any:
        with self._lock:
            value = self._cache.get(key, self._sentinel)
            if value is not self._sentinel:
                # If refresh needs to happen, we set the value to the sentinel.
                # The old value will be release with the last user call to _release.
                # Returning the sentinel will trigger the call to the factory
                refresh = (
                    self._refresh_interval is not None
                    and self._n_leases.get(self._vkey(value), 0)
                    >= self._refresh_interval
                )
                if refresh:
                    self._pending_evictions[self._vkey(value)] = (key, value)
                    value = self._sentinel
                else:
                    self._acquire(value)
        return value

    def _cache_and_acquire(self, key: str, value: Any) -> None:
        with self._lock:
            self._acquire(value)
        # Can evict other resources, must be called without holding the lock
        self._cache[key] = value

    def _acquire(self, value: Any) -> None:
        value_id = self._vkey(value)
        self._n_leases[value_id] = self._n_leases.get(value_id, 0) + 1

    def _release(self, value: Any) -> None:
        value_id = self._vkey(value)
        with self._lock:
            self._n_leases[value_id] -= 1
            if self._n_leases[value_id]:
                return
            del self._n_leases[value_id]
            pending = self._pending_evictions.pop(value_id, None)
        if pending is not None:
            self._evict(*pending)

    def _on_evict(self, key: Any, value: Any) -> None:
        with self._lock:
            if self._vkey(value) in self._n_leases:
                self._pending_evictions[self._vkey(value)] = (key, value)
                return
        self._evict(key, value)

    def _evict(self, key: Any, value: Any) -> None:
        if self._eviction_callback is not None:
            self._eviction_callback(key, value)

    def _vkey(self, value: Any) -> int:
        return id(value)


def close_cm_callback(key: str, value: Any) -> None:  # noqa: ARG001
    if hasattr(value, "__exit__"):
        value.__exit__(*sys.exc_info())


def enter_cm(
    cm_factory: Callable[[], contextlib.AbstractContextManager],
) -> Callable[[], contextlib.AbstractContextManager]:  # noqa: ARG001
    @wraps(cm_factory)
    def factory() -> contextlib.AbstractContextManager:
        cm = cm_factory()
        cm.__enter__()
        return cm

    return factory


def async_enter_cm(
    cm_factory: Callable[[], contextlib.AbstractAsyncContextManager],
) -> Callable[[], Awaitable[contextlib.AbstractAsyncContextManager]]:  # noqa: ARG001
    @wraps(cm_factory)
    async def wrapper() -> contextlib.AbstractAsyncContextManager:
        cm = cm_factory()
        await cm.__aenter__()
        return cm

    return wrapper


def config_cache_key(config: BaseModel) -> str:
    # BaseModel support deterministic hash we can call hash on it
    config_label = (
        to_snake(config.__class__.__name__.replace("Config", ""))
        .lower()
        .replace("_", "-")
    )
    return f"{config_label}-{str(hash(config))}"


class _PreprocessingFunction[S: ErrorSource, R](Protocol):
    def __call__(self, doc: S, *args, **kwargs) -> R: ...


def reports_errors[S: ErrorSource, R](
    errors: tuple[type[Exception]], exc_cls: type[ProcessingError[S]]
) -> Callable[
    [_PreprocessingFunction[S, R]], _PreprocessingFunction[S, R | ProcessingError[S]]
]:
    def parent_wrapper(
        f: _PreprocessingFunction[S, R],
    ) -> _PreprocessingFunction[S, R | ProcessingError[S]]:
        if inspect.iscoroutinefunction(f):

            @wraps(f)  # noqa: F821
            async def wrapper(
                doc: ProcessedFile, *args, **kwargs
            ) -> R | ProcessingError[S]:
                try:
                    return await f(doc, *args, **kwargs)
                except errors as e:
                    logger.exception("error while processing doc %s", doc)
                    report = exc_cls.from_exception(doc, e)
                    return report
        else:

            @wraps(f)
            def wrapper(doc: ProcessedFile, *args, **kwargs) -> R | ProcessingError[S]:

                try:
                    return f(doc, *args, **kwargs)
                except errors as e:
                    logger.exception("error while processing doc %s", doc)
                    report = exc_cls.from_exception(doc, e)
                    return report

        return wrapper

    return parent_wrapper


async def run_with_concurrency(
    aws: Iterable[Coroutine | asyncio.Future], max_concurrency: int
) -> AsyncGenerator:
    max_concurrency = asyncio.Semaphore(max_concurrency)
    aws = (_run_with_semaphore(aw, max_concurrency) for aw in aws)
    for res in asyncio.as_completed(aws):
        yield await res


async def _run_with_semaphore[T](
    aws: Awaitable[T] | asyncio.Future, sem: asyncio.Semaphore
) -> T:
    async with sem:
        return await aws


async def paginate_md(
    paths: WorkerPaths, *, doc_id: str, project: str
) -> AsyncGenerator[bytes]:
    entry = read_manifest_entry(
        paths, StructureManifestEntry, doc_id=doc_id, project=project
    )
    pagination = entry.pages.pagination
    match pagination:
        case ByteRangesPagination():
            async for p in _bytes_range_paginate(
                doc_id, pagination, project=project, paths=paths
            ):
                yield p
        case FilesystemPagination():
            async for p in _fs_paginate(doc_id, project=project):
                yield p
        case _:
            raise TypeError(f"unexpected pagination type: {pagination}")


async def _bytes_range_paginate(
    doc_id: str, pagination: ByteRangesPagination, *, project: str, paths: WorkerPaths
) -> AsyncGenerator[bytes]:
    md_dir = artifact_path(
        doc_id, StructureArtifact, project=project, root=paths.artifacts
    )
    try:
        md_path = next(md_dir.glob("*.md"))
    except StopIteration as e:
        raise ArtifactNotFound(doc_id, ArtifactType.STRUCTURE) from e
    try:
        async with async_open(md_path, "rb") as f:
            content = await f.read()
    except FileNotFoundError as e:
        raise ArtifactNotFound(doc_id, ArtifactType.STRUCTURE) from e
    for p in pagination.byte_ranges:
        yield content[p[0] : p[1]]


async def _fs_paginate(doc_id: str, *, project: str) -> AsyncGenerator[bytes]:
    md_dir = artifacts_dir(doc_id, project=project) / ArtifactType.STRUCTURE.value
    if not md_dir.exists():
        raise ArtifactNotFound(doc_id, ArtifactType.STRUCTURE)
    i = 1
    while (page_path := (md_dir / f"page-{i}.md")).exists():
        async with async_open(page_path, "rb") as f:
            yield await f.read()
        i += 1
