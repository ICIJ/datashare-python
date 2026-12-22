from enum import StrEnum

NER_WORKFLOW = "ner.gliner"

DEFAULT_MODEL = "knowledgator/gliner-x-base"
DEFAULT_EXTRACTOR = "GLINER"
DEFAULT_THRESHOLD = 0.5
DEFAULT_LABELS = {
    "person": "PERSON",
    "organization": "ORGANIZATION",
    "location": "LOCATION",
}
DEFAULT_SPLITTER_LANGUAGE = "en"

ES_NAMED_ENTITY_TYPE = "NamedEntity"
DOC_NER_TAGS = "nerTags"
DOC_STATUS = "status"
DOC_STATUS_DONE = "DONE"
NE_DOCUMENT_ID = "documentId"
NE_EXTRACTOR = "extractor"
JOIN = "join"


class TaskQueue(StrEnum):
    WORKFLOWS = "datashare.workflows"
    IO = "ner.io"
    GPU = "ner.gliner.gpu"
    CPU = "ner.gliner.cpu"


class TorchDevice(StrEnum):
    CPU = "cpu"
    GPU = "cuda"

    def inference_queue(self) -> TaskQueue:
        match self:
            case TorchDevice.GPU:
                return TaskQueue.GPU
            case TorchDevice.CPU:
                return TaskQueue.CPU
        raise ValueError(f"unsupported TorchDevice {self}")
