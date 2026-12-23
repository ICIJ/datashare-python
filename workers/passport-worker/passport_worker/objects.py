import csv
import operator
from concurrent.futures import ProcessPoolExecutor
from enum import StrEnum
from functools import cache, reduce
from pathlib import Path
from typing import Any, ClassVar, Literal, Self

from datashare_python.objects import (
    ArtifactType,
    BaseModel,
    DatashareModel,
    DocArtifact,
    ErrorReport,
    ManifestEntry,
    ProcessedFile,
    ProcessingError,
    ProcessingReport,
    ProcessingReportWithPages,
    TaskArgs,
    WorkerFile,
    WorkerPaths,
)
from icij_common.pydantic_utils import make_enum_discriminator, safe_copy, tagged_union
from icij_common.registrable import RegistrableConfig
from passport_service.constants import (
    DEFAULT_DETECTION_THRESHOLD,
    DEFAULT_NMS_ETA,
    DEFAULT_NMS_SCORE_THRESHOLD,
    DEFAULT_NMS_THRESHOLD,
)
from passport_service.objects import Passport
from pydantic import Discriminator, Field

DocumentSearchQuery = dict[str, Any]
DocId = str
Batches = list[Path]
OnnxProvider = Literal["CUDAExecutionProvider", "CPUExecutionProvider"]


class ExportFormat(StrEnum):
    CSV = "csv"
    JSONL = "jsonl"


@cache
def default_country_codes() -> list[str]:
    import passport_service  # noqa: PLC0415

    csv_path = passport_service.DATA_DIR / "default_country_codes.csv"
    with csv_path.open() as csvfile:
        reader = csv.reader(csvfile)
        countries = [row[2] for row in reader]
    return countries


class ImagePreprocessorType(StrEnum):
    DEFAULT = "default"


class ImagePreprocessorConfigBase(DatashareModel, RegistrableConfig):
    registry_key: ClassVar[str] = Field(frozen=True, default="type")
    type: ClassVar[ImagePreprocessorType]


class DefaultImagePreprocessorConfig(ImagePreprocessorConfigBase):
    type: ClassVar[ImagePreprocessorType] = Field(default=ImagePreprocessorType.DEFAULT)


# TODO: use a tagged union here when we have more implem
ImagePreprocessorConfig = DefaultImagePreprocessorConfig


class PDFPreprocessorType(StrEnum):
    DEFAULT = "default"
    LITEPARSE = "liteparse"


class PDFPreprocessorConfigBase(DatashareModel, RegistrableConfig):
    registry_key: ClassVar[str] = Field(frozen=True, default="type")
    type: ClassVar[PDFPreprocessorType]


class DefaultPDFPreprocessorConfig(PDFPreprocessorConfigBase):
    type: ClassVar[PDFPreprocessorType] = Field(
        frozen=True, default=PDFPreprocessorType.DEFAULT
    )


class OCRReason(StrEnum):
    SCANNED = "scanned"
    NO_TEXT = "no-text"
    SPARSE_TEXT = "sparse-text"
    EMBEDDED_IMAGES = "embedded-images"
    GARBLED = "garbled"
    VECTOR_TEXT = "vector-text"
    ANNOTATION_TEXT = "annotation-text"


class LayoutReason(StrEnum):
    MULTI_COLUMN = "multi-column"
    TABLE_LIKELY = "table-likely"
    DENSE_GRAPHICS = "dense-graphics"


class ComplexityAttributes(StrEnum):
    HAS_COMPLEX_LAYOUT = "layout.is_complex"
    NEEDS_OCR = "needs_ocr"


class LiteparsePageFilterStrategy(StrEnum):
    VERY_CONSERVATIVE = "very_conservative"
    CONSERVATIVE = "conservative"
    LARGE_SCALE = "large_scale"

    def to_complexity_attributes(self) -> set[ComplexityAttributes]:
        match self:
            case LiteparsePageFilterStrategy.VERY_CONSERVATIVE:
                return {
                    ComplexityAttributes.NEEDS_OCR,
                    ComplexityAttributes.HAS_COMPLEX_LAYOUT,
                }
            case LiteparsePageFilterStrategy.CONSERVATIVE:
                return {ComplexityAttributes.NEEDS_OCR}
            case LiteparsePageFilterStrategy.LARGE_SCALE:
                return {ComplexityAttributes.HAS_COMPLEX_LAYOUT}
            case _:
                raise TypeError(f"invalid strategy: {self}")


class LiteparsePageFilter(BaseModel):
    accepted: set[ComplexityAttributes] | LiteparsePageFilterStrategy = (
        LiteparsePageFilterStrategy.VERY_CONSERVATIVE
    )

    def to_accepted_attributes(self) -> set[ComplexityAttributes]:
        if isinstance(self.accepted, LiteparsePageFilterStrategy):
            return self.accepted.to_complexity_attributes()
        return self.accepted


class LiteparsePDFPreprocessorConfig(PDFPreprocessorConfigBase):
    type: ClassVar[PDFPreprocessorType] = Field(
        frozen=True, default=PDFPreprocessorType.LITEPARSE
    )
    preprocessor: DefaultPDFPreprocessorConfig = Field(
        default_factory=DefaultPDFPreprocessorConfig
    )
    page_filter: LiteparsePageFilter = Field(default_factory=LiteparsePageFilter)


PDFPreprocessorConfig = tagged_union(
    PDFPreprocessorConfigBase.__subclasses__(), lambda t: t.type.default
)
pdf_preprocessor_discriminator = make_enum_discriminator("type", PDFPreprocessorType)


class PreprocessingConfig(DatashareModel):
    use_caching: bool = True

    images: ImagePreprocessorConfig = Field(
        default_factory=DefaultImagePreprocessorConfig
    )
    pdfs: PDFPreprocessorConfig = Field(
        discriminator=Discriminator(pdf_preprocessor_discriminator),
        default_factory=DefaultPDFPreprocessorConfig,
    )


class PassportDetectorType(StrEnum):
    YOLO = "yolo"


class PassportDetectorConfigBase(DatashareModel, RegistrableConfig):
    registry_key: ClassVar[str] = Field(frozen=True, default="type")

    read_mrz: bool = True
    mzr_country_codes: list[str] | None = None


class YOLOPassportDetectorConfig(PassportDetectorConfigBase):
    type: ClassVar[PassportDetectorType] = Field(
        frozen=True, default=PassportDetectorType.YOLO
    )

    onnx_provider: OnnxProvider = "CUDAExecutionProvider"
    model_path: Path
    passport_label: str = "passport"
    detection_threshold: float = DEFAULT_DETECTION_THRESHOLD
    nms_threshold: float = DEFAULT_NMS_THRESHOLD
    nms_score_threshold: float = DEFAULT_NMS_SCORE_THRESHOLD
    nms_eta: float = DEFAULT_NMS_ETA
    image_size: int = 640

    def resolve(self, paths: WorkerPaths) -> "YOLOPassportDetectorConfig":
        update = {"model_path": paths.workdir / self.model_path}
        return safe_copy(self, update=update)


# TODO: use a tagged union here when we have more implem
PassportDetectorConfig = YOLOPassportDetectorConfig


class PassportInferenceConfig(DatashareModel):
    passport_detector: PassportDetectorConfig = Field(
        default_factory=YOLOPassportDetectorConfig
    )


class PassportDetectionConfig(DatashareModel):
    inference: PassportInferenceConfig = Field(default_factory=PassportInferenceConfig)
    preprocessing: PreprocessingConfig = Field(default_factory=PreprocessingConfig)

    def to_image_preprocessing_executor(self) -> ProcessPoolExecutor:
        return self.preprocessing.to_image_preprocessing_executor()


class PassportDetectionArgs(TaskArgs):
    project: str
    docs: list[DocId] | DocumentSearchQuery | None
    config: PassportDetectionConfig = Field(default_factory=PassportDetectionConfig)

    def as_fingerprint(self) -> dict[str, Any]:
        as_entry = super()._as_fingerprint()
        as_entry.pop("docs")
        as_entry.pop("project")
        return as_entry


class PassportExportArgs(TaskArgs):
    project: str
    output_path: Path
    format: ExportFormat = ExportFormat.CSV
    docs: list[DocId] | DocumentSearchQuery | None = None

    def as_fingerprint(self) -> dict[str, Any]:
        fingerprint = self._as_fingerprint()
        fingerprint.pop("docs")
        fingerprint.pop("project")
        fingerprint.pop("output_path")
        return fingerprint


class PreprocessingBatches(BaseModel):
    to_pdf: Batches
    images: Batches
    pdfs: Batches


class PassportManifestEntry(ManifestEntry):
    @classmethod
    def key(cls) -> str:
        return ArtifactType.PASSPORTS.value


class PassportArtifact(DocArtifact):
    filename: ClassVar[str] = "passports.json"
    type: ClassVar[ArtifactType] = ArtifactType.PASSPORTS


class ProcessedPage(WorkerFile):
    page: int

    @classmethod
    def from_parent(
        cls,
        parent: ProcessedFile,
        path: Path,
        paths: WorkerPaths,
        page: int,
    ) -> "ProcessedPage":
        return cls(
            page=page, **WorkerFile.from_parent(parent, path, paths).model_dump()
        )

    @property
    def n_pages(self) -> int:
        return 1


class PassportProcessingError(ProcessingError[ProcessedPage | ProcessedFile]): ...


class PagePassports(DatashareModel):
    page_number: int
    passports: list[Passport]


class Passports(DatashareModel):
    pages: list[PagePassports] = Field(default_factory=list)


class PartialDetectionResult(BaseModel):
    processed: ProcessingReportWithPages = Field(
        default_factory=ProcessingReportWithPages
    )
    successes: ProcessingReportWithPages = Field(
        default_factory=ProcessingReportWithPages
    )
    errors: list[PassportProcessingError]


class PassportDetectionResponse(DatashareModel):
    processed: ProcessingReport = Field(default_factory=ProcessingReport)
    successes: ProcessingReport = Field(default_factory=ProcessingReport)
    errors: ErrorReport = Field(default_factory=ErrorReport)

    @classmethod
    def aggregate(
        cls,
        errors: list[PassportProcessingError],
        *,
        inference_results: list[PartialDetectionResult],
    ) -> Self:
        errors += reduce(operator.iadd, (r.errors for r in inference_results), [])
        errors = ErrorReport.from_errors(*errors)
        processed = sum(
            (r.processed for r in inference_results), start=ProcessingReport()
        )
        successes = sum(
            (r.successes for r in inference_results), start=ProcessingReport()
        )
        return cls(processed=processed, successes=successes, errors=errors)


class PassportExportResponse(DatashareModel):
    export_path: Path
