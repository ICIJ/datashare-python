import asyncio
import logging
from datetime import timedelta
from pathlib import Path

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from datashare_python.config import ActivityTimeouts
    from datashare_python.utils import WorkflowWithProgress, execute_activity

    from .activities import NERActivities
    from .config import NERWorkerConfig
    from .constants import NER_WORKFLOW, TaskQueue
    from .objects import NERArgs, NERResponse

logger = logging.getLogger(__name__)


@workflow.defn(name=NER_WORKFLOW)
class NERWorkflow(WorkflowWithProgress):
    @workflow.run
    async def run(self, args: NERArgs) -> NERResponse:
        worker_config = await execute_activity(
            NERActivities.worker_config,
            task_queue=TaskQueue.IO,
            timeouts=ActivityTimeouts(start_to_close=timedelta(minutes=2)),
        )
        logger.info("creating NER batches...")
        batches = await execute_activity(
            NERActivities.create_batches,
            args=[args],
            task_queue=TaskQueue.IO,
            timeouts=worker_config.timeouts.create_batches,
        )
        logger.info("extracting entities from %s batches...", len(batches))
        responses = await asyncio.gather(
            *(self._extract_and_index(b, args, worker_config) for b in batches)
        )
        return sum(responses, start=NERResponse())

    @staticmethod
    async def _extract_and_index(
        batch: Path, args: NERArgs, worker_config: NERWorkerConfig
    ) -> NERResponse:
        result = await execute_activity(
            NERActivities.extract_entities,
            args=[batch, args],
            task_queue=worker_config.inference.device.inference_queue(),
            timeouts=worker_config.timeouts.extract,
        )
        n_indexed = await execute_activity(
            NERActivities.index_entities,
            args=[result, args],
            task_queue=TaskQueue.IO,
            timeouts=worker_config.timeouts.index,
        )
        response = result.response
        if n_indexed != response.n_entities:
            logger.warning(
                "indexed %s entities out of %s extracted",
                n_indexed,
                response.n_entities,
            )
        return response


WORKFLOWS = [NERWorkflow]
