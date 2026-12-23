from enum import StrEnum
from typing import Self


class TaskQueue(StrEnum):
    WORKFLOWS = "datashare.workflows"
    IO = "translation.io"
    TORCH_INFERENCE = "translation.inference.torch"
    C2TRANSLATE_INFERENCE = "translation.inference.c2translate"

    @classmethod
    def inference_queue(cls, config: "TranslationConfig") -> Self:  # noqa: F821
        from .objects import TranslationModel  # noqa: PLC0415

        model = config.translator.model.default
        match model:
            case TranslationModel.ARGOS:
                return TaskQueue.C2TRANSLATE_INFERENCE
            case TranslationModel.HUNYUAN:
                return TaskQueue.TORCH_INFERENCE
            case _:
                raise ValueError(f"unknown translation model {model}")


TRANSLATION_TASK_NAME = "translation"
TRANSLATION_WORKER_NAME = "translation-worker"
TRANSLATION_WORKFLOW_NAME = "translation"
