import os
from datetime import timedelta
from enum import StrEnum

import datashare_python
from datashare_python.config import (
    ActivityTimeouts,
    ESClientConfig,
    LogFormat,
    LoggingConfig,
    ResourceCacheConfig,
    WorkerConfig,
)
from datashare_python.objects import BaseModel, WorkerPaths
from pydantic import Field, model_validator

from .constants import DEFAULT_SPLITTER_LANGUAGE, TorchDevice
from .objects import MentionFilters

_DEFAULT_LOGGERS = {datashare_python.__name__: "INFO", "ner_worker": "INFO"}
_DEFAULT_LOGGING_CONFIG = LoggingConfig(
    format=LogFormat.DEFAULT, loggers=_DEFAULT_LOGGERS
)


class InferenceDType(StrEnum):
    # GLiNER-X's encoder overflows in fp16
    BFLOAT16 = "bfloat16"
    FLOAT32 = "float32"


def _default_preprocessing_workers() -> int:
    # keep one core for the GPU feeding loop
    return max(1, (os.cpu_count() or 2) - 1)


class GLiNERInferenceConfig(BaseModel):
    device: TorchDevice = TorchDevice.CPU
    dtype: InferenceDType = InferenceDType.BFLOAT16
    batch_size: int = Field(default=64, ge=1)
    max_batch_chars: int = Field(default=6_000, ge=1)
    # GLiNER-X converts ~3.3 chars per mT5 token
    window_chars: int = Field(default=1500, ge=200)
    window_overlap_chars: int = Field(default=150, ge=0)
    max_content_chars: int | None = None
    # stanza word splitting + tokenization run in that many processes, overlapping
    # with the GPU forward passes
    preprocessing_workers: int = Field(
        default_factory=_default_preprocessing_workers, ge=0
    )
    # batches prepared ahead of the GPU, per preprocessing worker
    prefetch_factor: int = Field(default=2, ge=1)
    default_language: str = DEFAULT_SPLITTER_LANGUAGE
    stanza_resources_dir: str | None = None
    # stanza models should be baked into the image, allow downloads for dev
    download_stanza_models: bool = True

    @model_validator(mode="after")
    def _validate_windows(self) -> "GLiNERInferenceConfig":
        if self.window_overlap_chars * 2 >= self.window_chars:
            raise ValueError("window_overlap_chars must be < window_chars / 2")
        return self


class NERTimeouts(BaseModel):
    create_batches: ActivityTimeouts = ActivityTimeouts(
        start_to_close=timedelta(minutes=30)
    )
    extract: ActivityTimeouts = ActivityTimeouts(
        start_to_close=timedelta(hours=2), heartbeat=timedelta(minutes=5)
    )
    index: ActivityTimeouts = ActivityTimeouts(start_to_close=timedelta(minutes=30))


class NERWorkerConfig(WorkerConfig):
    logging: LoggingConfig = _DEFAULT_LOGGING_CONFIG
    elasticsearch: ESClientConfig = ESClientConfig(default_page_size=100)

    paths: WorkerPaths

    inference: GLiNERInferenceConfig = Field(default_factory=GLiNERInferenceConfig)
    filters: MentionFilters = Field(default_factory=MentionFilters)

    # ~4M chars is about 1 min of L4 time, long enough to amortize model warmup,
    # short enough to retry cheaply
    target_chars_per_task: int = Field(default=4_000_000, ge=1)
    max_docs_per_task: int = Field(default=2_000, ge=1)
    index_bulk_size: int = Field(default=1_000, ge=1)

    cache: ResourceCacheConfig = ResourceCacheConfig(size=1, exit_context_managers=True)
    timeouts: NERTimeouts = Field(default_factory=NERTimeouts)


WORKER_CONFIG_CLS = NERWorkerConfig
