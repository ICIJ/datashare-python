import logging
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import cast

from datashare_python.dependencies import lifespan_es_client, lifespan_worker_config
from datashare_python.types_ import AsyncProgressRateHandler
from datashare_python.utils import (
    ActivityWithProgress,
    activity_defn,
    activity_workdir,
    config_cache_key,
    enter_cm,
    read_jsonl_as,
)

from .config import NERWorkerConfig
from .dependencies import lifespan_runner_cache
from .es import create_ner_batches_act, index_entities_act
from .extraction import extract_entities_act
from .objects import NERArgs, NERBatchResult, NERDoc

logger = logging.getLogger(__name__)


class Activity(StrEnum):
    WORKER_CONFIG = "ner.worker-config"
    CREATE_BATCHES = "ner.create-batches"
    EXTRACT_ENTITIES = "ner.extract-entities"
    INDEX_ENTITIES = "ner.index-entities"


class NERActivities(ActivityWithProgress):
    @activity_defn(name=Activity.WORKER_CONFIG)
    async def worker_config(self) -> NERWorkerConfig:
        return cast(NERWorkerConfig, lifespan_worker_config())

    @activity_defn(name=Activity.CREATE_BATCHES)
    async def create_batches(self, args: NERArgs) -> list[Path]:
        es_client = lifespan_es_client()
        w_config = cast(NERWorkerConfig, lifespan_worker_config())
        workdir = w_config.paths.workdir
        output_dir = activity_workdir(workdir, args.project)
        output_dir.mkdir(parents=True, exist_ok=True)
        logger.debug("creating NER batches...")
        batches = [
            p.relative_to(workdir)
            async for p in create_ner_batches_act(
                args.docs,
                args.project,
                extractor=args.extractor,
                skip_processed=args.skip_processed,
                es_client=es_client,
                output_dir=output_dir,
                target_chars_per_task=w_config.target_chars_per_task,
                max_docs_per_task=w_config.max_docs_per_task,
                max_content_chars=w_config.inference.max_content_chars,
            )
        ]
        logger.debug("created %s NER batches", len(batches))
        return batches

    @activity_defn(name=Activity.EXTRACT_ENTITIES)
    async def extract_entities(
        self,
        batch: Path,
        args: NERArgs,
        *,
        progress: AsyncProgressRateHandler | None = None,
    ) -> NERBatchResult:
        from .inference import GLiNERRunner  # noqa: PLC0415

        w_config = cast(NERWorkerConfig, lifespan_worker_config())
        inference_config = w_config.inference
        workdir = w_config.paths.workdir
        output_dir = activity_workdir(workdir, args.project)
        output_dir.mkdir(parents=True, exist_ok=True)
        batch = workdir / batch
        output_path = output_dir / f"{batch.stem}-entities.jsonl"
        docs = list(read_jsonl_as(batch, NERDoc))
        cache = lifespan_runner_cache()
        cache_key = (
            f"{config_cache_key(inference_config)}-{args.model}@{args.model_revision}"
        )
        factory = enter_cm(
            partial(GLiNERRunner, args.model, args.model_revision, inference_config)
        )
        with cache.get_or_cache_resource(cache_key, factory) as runner:
            logger.debug("extracting entities from %s docs...", len(docs))
            response, routes = await extract_entities_act(
                docs,
                runner,
                args=args,
                inference_config=inference_config,
                filters=w_config.filters,
                output_path=output_path,
                progress=progress,
            )
        logger.debug(
            "extracted %s entities (%s mentions) from %s chars",
            response.n_entities,
            response.n_mentions,
            response.n_chars,
        )
        return NERBatchResult(
            entities=output_path.relative_to(workdir), routes=routes, response=response
        )

    @activity_defn(name=Activity.INDEX_ENTITIES)
    async def index_entities(self, result: NERBatchResult, args: NERArgs) -> int:
        es_client = lifespan_es_client()
        w_config = cast(NERWorkerConfig, lifespan_worker_config())
        n_indexed = await index_entities_act(
            w_config.paths.workdir / result.entities,
            result.routes,
            es_client=es_client,
            project=args.project,
            extractor=args.extractor,
            bulk_size=w_config.index_bulk_size,
        )
        logger.debug("indexed %s entities", n_indexed)
        return n_indexed


ACTIVITIES = [
    NERActivities.worker_config,
    NERActivities.create_batches,
    NERActivities.extract_entities,
    NERActivities.index_entities,
]
