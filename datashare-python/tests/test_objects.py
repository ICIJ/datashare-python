import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, PropertyMock

import pytest
from _pytest.monkeypatch import MonkeyPatch
from pydantic import TypeAdapter, ValidationError
from temporalio import activity

from datashare_python.conftest import TEST_PROJECT
from datashare_python.constants import TIKA_METADATA_RESOURCENAME
from datashare_python.objects import (
    BaseModel,
    ByteRangesPagination,
    DatashareFile,
    DatashareLanguage,
    Document,
    FileLocation,
    FilesystemPagination,
    ManifestEntry,
    Pages,
    StructureManifestEntry,
    Task,
    TaskArgs,
    TaskState,
    WorkerFilePath,
)


class MockedManifestEntry(ManifestEntry):
    @classmethod
    def key(cls) -> str:
        return "mocked"


class MockedArgs(TaskArgs):
    def as_fingerprint(self) -> dict[str, Any]:
        return self._as_fingerprint()


def test_task_ser() -> None:
    # Given
    task = Task(id="some_id", name="some_name", args=dict())

    # When
    serialized = task.model_dump()

    # Then
    assert isinstance(serialized.pop("createdAt"), datetime)
    expected = {
        "@type": "Task",
        "args": {},
        "completedAt": None,
        "error": None,
        "id": "some_id",
        "maxRetries": None,
        "name": "some_name",
        "progress": None,
        "result": None,
        "retriesLeft": None,
        "state": TaskState.CREATED,
    }
    assert serialized == expected


def test_embedded_document_should_have_extraction_level() -> None:
    # When/Then
    expected = "extraction_level should be > 0 for embedded documents"
    with pytest.raises(ValidationError, match=expected):
        Document(
            id="some_id", root_document="root_id", language=DatashareLanguage("ENGLISH")
        )


def test_embedded_document_should_have_extraction_level_greater_than_0() -> None:
    # When/Then
    expected = "extraction_level should be > 0 for embedded documents"
    with pytest.raises(ValidationError, match=expected):
        Document(
            id="some_id",
            root_document="root_id",
            language=DatashareLanguage("ENGLISH"),
            extraction_level=0,
        )


def test_embedded_document_should_have_consistent_extraction_level() -> None:
    # When/Then
    expected = "extraction_level should be > 0 for embedded documents"
    with pytest.raises(ValidationError, match=expected):
        Document(
            id="some_id",
            root_document="root_id",
            language=DatashareLanguage("ENGLISH"),
            extraction_level=0,
        )


@pytest.mark.parametrize(
    ("doc", "is_root"),
    [
        (Document(id="some_id", language=DatashareLanguage("ENGLISH")), True),
        (
            Document(
                id="some_id",
                root_document="root_id",
                extraction_level=1,
                language=DatashareLanguage("ENGLISH"),
            ),
            False,
        ),
    ],
)
def test_is_root_document(doc: Document, *, is_root: bool) -> None:
    assert doc.is_root_document == is_root


def test_worker_file_path_should_raise_on_absolute_path() -> None:
    # Given
    path = Path("/some/absolute/path")
    # When/Then
    expected = re.escape("WorkerFilePath path should always be relative")
    with pytest.raises(ValidationError, match=expected):
        _ = WorkerFilePath(path=path, location=FileLocation.WORKDIR)


def test_datashare_file_from_parent_use_relative_path() -> None:
    # Given
    path = Path("/some/absolute/path/resource.file")
    assert path.is_absolute()
    meta = {TIKA_METADATA_RESOURCENAME: "resource.file"}
    doc = Document(
        index=TEST_PROJECT,
        path=path,
        id="some_id",
        language=DatashareLanguage("ENGLISH"),
        metadata=meta,
    )
    # When
    fs_doc = DatashareFile.from_parent(doc)
    relative_path = Path("some/absolute/path/resource.file")
    assert fs_doc.value.path == relative_path


def test_datashare_language() -> None:
    # Given
    language = "ENGLISH"
    type_adapter = TypeAdapter(DatashareLanguage)
    # When
    ds_language = type_adapter.validate_python(language)
    # Then
    assert isinstance(ds_language, DatashareLanguage)
    assert ds_language == language


@pytest.mark.parametrize(
    ("language", "expected_msg"),
    [("English", "expected uppercase"), ("AAAA", "Unknown")],
)
def test_invalid_datashare_language_should_raise(
    language: str, expected_msg: str
) -> None:
    # Given
    type_adapter = TypeAdapter(DatashareLanguage)

    # When/Then
    with pytest.raises(ValidationError, match=expected_msg):
        type_adapter.validate_python(language)


@pytest.mark.parametrize(
    ("pages", "expected_serialized"),
    [
        (
            Pages(
                pagination=ByteRangesPagination(byte_ranges=[(0, 1), (1, 2), (2, 3)]),
                total=3,
            ),
            {
                "pagination": {
                    "byteRanges": [[0, 1], [1, 2], [2, 3]],
                    "type": "byteRanges",
                },
                "total": 3,
            },
        ),
        (
            Pages(pagination=FilesystemPagination(), total=3),
            {"pagination": {"type": "filesystem"}, "total": 3},
        ),
    ],
)
def test_pages_serde(pages: Pages, expected_serialized: dict) -> None:
    # When
    serialized = pages.model_dump_json(by_alias=True)
    deserialized = Pages.model_validate_json(serialized)
    # Then
    assert json.loads(serialized) == expected_serialized
    assert deserialized == pages


def test_pages_validation_should_raise_for_inconsistent_byte_ranges() -> None:
    # When
    expected = "byte_ranges must match total"
    with pytest.raises(ValidationError, match=expected):
        Pages(
            pagination=ByteRangesPagination(byte_ranges=[(0, 1), (1, 2), (2, 3)]),
            total=2,
        )


@pytest.mark.parametrize("in_activity", [True, False])
def test_manifest_entry_complete_task_id(
    *, in_activity: bool, monkeypatch: MonkeyPatch
) -> None:
    # Given
    args = MockedArgs()
    mocked_info = MagicMock()
    type(mocked_info).workflow_id = PropertyMock(return_value="some_value")
    if in_activity:
        monkeypatch.setattr(activity, "in_activity", lambda: True)
        monkeypatch.setattr(activity, "info", lambda: mocked_info)
    # When
    manifest_entry = MockedManifestEntry.complete(args)
    # Then
    if in_activity:
        assert manifest_entry.task_id is not None
    else:
        assert manifest_entry.task_id is None


@pytest.mark.parametrize("in_activity", [True, False])
def test_manifest_entry_partial_task_id(
    *, in_activity: bool, monkeypatch: MonkeyPatch
) -> None:
    # Given
    args = MockedArgs()
    mocked_info = MagicMock()
    type(mocked_info).workflow_id = PropertyMock(return_value="some_value")
    if in_activity:
        monkeypatch.setattr(activity, "in_activity", lambda: True)
        monkeypatch.setattr(activity, "info", lambda: mocked_info)
    # When
    manifest_entry = MockedManifestEntry.partial(args)
    # Then
    if in_activity:
        assert manifest_entry.task_id is not None
    else:
        assert manifest_entry.task_id is None


def test_base_model_hash_is_constant() -> None:
    # Given
    class MockConfig(BaseModel):
        some_key: str = "some_value"

    cfg = MockConfig()

    # When
    hashed = hash(cfg)
    assert hashed == 1821116217857887821


_LANGUAGES = ["GREEK", "UNKNOWN", "NORWEGIANNYNORSK", "MAORI"]


def test_datashare_languages() -> None:
    # Given
    ta = TypeAdapter(DatashareLanguage)
    for language in _LANGUAGES:
        # When
        ds_language = ta.validate_python(language)
        # Then
        assert isinstance(ds_language, DatashareLanguage)


def test_manifest_entry_deser_backward_compatibility() -> None:
    # Given
    serialized = {
        "status": "complete",
        "taskId": "some-tasks",
        "taskInput": {"project": TEST_PROJECT},
        "pages": {"total": 3, "pagination": {"type": "filesystem"}},
    }
    serialized = json.dumps(serialized)
    # When
    deserialized = StructureManifestEntry.model_validate_json(serialized)
    # Then
    assert isinstance(deserialized, ManifestEntry)
