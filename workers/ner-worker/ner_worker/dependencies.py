from contextvars import ContextVar

from datashare_python.dependencies import (
    lifespan_es_client,  # noqa: F401
    lifespan_worker_config,  # noqa: F401
    set_es_client,
    set_loggers,
    set_worker_config,
)
from datashare_python.exceptions import DependencyInjectionError
from datashare_python.utils import SharedResources

from .config import NERWorkerConfig

_RUNNER_CACHE: ContextVar[SharedResources] = ContextVar("ner_runner_cache")


def set_runner_cache(worker_config: NERWorkerConfig) -> SharedResources:
    cache = worker_config.cache.to_resource_cache()
    _RUNNER_CACHE.set(cache)
    return cache


def lifespan_runner_cache() -> SharedResources:
    try:
        return _RUNNER_CACHE.get()
    except LookupError as e:
        raise DependencyInjectionError("NER runner cache") from e


IO = [set_worker_config, set_loggers, set_es_client]
INFERENCE = [set_worker_config, set_loggers, set_runner_cache]

DEPENDENCIES = {"ner.io": IO, "ner.inference": INFERENCE}
