from pathlib import Path
from typing import Any

from datashare_python.objects import (
    DatashareLanguage,
    DatashareModel,
    ErrorReport,
    ErrorSource,
    ProcessingError,
    ProcessingReport,
    TaskArgs,
)
from pydantic import Field, field_validator

from .constants import (
    DEFAULT_EXTRACTOR,
    DEFAULT_LABELS,
    DEFAULT_MODEL,
    DEFAULT_THRESHOLD,
)

DocId = str
DocumentSearchQuery = dict[str, Any]

CATEGORIES = frozenset(
    {
        "PERSON",
        "ORGANIZATION",
        "LOCATION",
        "EMAIL",
        "DATE",
        "MONEY",
        "NUMBER",
        "NONE",
        "UNKNOWN",
    }
)


class NERArgs(TaskArgs):
    project: str
    docs: list[DocId] | DocumentSearchQuery | None = None
    model: str = DEFAULT_MODEL
    model_revision: str | None = None
    # GLiNER prompt label -> Datashare category
    labels: dict[str, str] = Field(default_factory=lambda: dict(DEFAULT_LABELS))
    threshold: float = Field(default=DEFAULT_THRESHOLD, gt=0.0, lt=1.0)
    extractor: str = DEFAULT_EXTRACTOR
    # skip documents already tagged by an extractor
    skip_processed: bool = True

    @field_validator("labels")
    @classmethod
    def _validate_labels(cls, labels: dict[str, str]) -> dict[str, str]:
        if not labels:
            raise ValueError("at least one label is required")
        unknown = set(labels.values()) - CATEGORIES
        if unknown:
            raise ValueError(f"unknown Datashare label categories: {sorted(unknown)}")
        return labels

    @field_validator("extractor")
    @classmethod
    def _validate_extractor(cls, extractor: str) -> str:
        if extractor != extractor.upper():
            raise ValueError("extractor must be uppercase (Datashare enum value)")
        return extractor

    def as_manifest_task_input(self) -> dict[str, Any]:
        as_entry = super().as_manifest_task_input()
        as_entry.pop("docs")
        return as_entry


class NERDoc(ErrorSource, DatashareModel):
    doc_id: DocId
    project: str
    root_document: DocId
    language: DatashareLanguage
    content: str

    @property
    def id(self) -> DocId:
        return self.doc_id


class MentionFilters(DatashareModel):
    """Postprocessing filters dropping erroneous mentions (runaway spans
    over URLs and email headers, addresses tagged as persons, punctuation, etc)
    """

    strip: bool = True
    min_chars: int = 2
    max_chars: int = 60
    drop_multiline: bool = True
    drop_urls_and_emails: bool = True
    require_letter: bool = True


class NERError(ProcessingError[NERDoc]):
    pass


class NERResponse(DatashareModel):
    processed: ProcessingReport = Field(default_factory=ProcessingReport)
    successes: ProcessingReport = Field(default_factory=ProcessingReport)
    errors: ErrorReport = Field(default_factory=ErrorReport)
    n_chars: int = 0
    n_mentions: int = 0
    n_filtered_mentions: int = 0
    n_entities: int = 0

    def __add__(self, other: "NERResponse") -> "NERResponse":
        return NERResponse(
            processed=self.processed + other.processed,
            successes=self.successes + other.successes,
            errors=ErrorReport(
                n_docs=self.errors.n_docs + other.errors.n_docs,
                errors=self.errors.errors + other.errors.errors,
            ),
            n_chars=self.n_chars + other.n_chars,
            n_mentions=self.n_mentions + other.n_mentions,
            n_filtered_mentions=self.n_filtered_mentions + other.n_filtered_mentions,
            n_entities=self.n_entities + other.n_entities,
        )


class NERBatchResult(DatashareModel):
    entities: Path  # relative to the workdir
    # doc id -> root document id (routing)
    routes: dict[DocId, DocId]
    response: NERResponse
