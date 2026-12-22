from enum import StrEnum

from extract_core import Device, PipelineType

DOC_EMBEDDING_WORKFLOW_NAME = "extract.embed"

MARKDOWN_METADATA_KEY = "extract.markdown"
MARKDOWN_DIRNAME = "markdown"

EMBEDDING_METADATA_KEY = "extract.embed"
DEFAULT_EMBEDDING_MODEL = "jinaai/jina-embeddings-v5-text-nano"
DEFAULT_EMBEDDING_MODEL_REVISION = "8a7f00a"
DEFAULT_EMBEDDING_DIM = 768
EMBEDDINGS_INDEX_SUFFIX = "-embeddings"

CHUNK_DOC_ID = "docId"
CHUNK_INDEX = "chunkIndex"
CHUNK_ID = "id"
CHUNK_EMBEDDING = "embedding"
CHUNK_TEXT = "text"
CHUNK_HEADINGS = "headings"
CHUNK_MODEL = "model"
CHUNK_PAGE = "page"
CHUNK_ROOT_DOCUMENT = "rootDocument"


class TaskQueue(StrEnum):
    WORKFLOWS = "datashare.workflows"
    IO = "extract.io"
    EXTRACT_GPU_MINER_U = "extract.gpu.mineru"
    EXTRACT_CPU_MINER_U = "extract.cpu.mineru"
    EXTRACT_GPU = "extract.gpu"
    EXTRACT_CPU = "extract.cpu"
    EMBED_GPU = "extract.embed.gpu"
    EMBED_CPU = "extract.embed.cpu"


class TorchDevice(StrEnum):
    CPU = "cpu"
    GPU = "cuda"

    def md_extract_queue(self, pipeline: PipelineType) -> TaskQueue:
        is_mineru = pipeline is PipelineType.MINER_U
        match self:
            case TorchDevice.GPU:
                if is_mineru:
                    return TaskQueue.EXTRACT_GPU_MINER_U
                return TaskQueue.EXTRACT_GPU
            case TorchDevice.CPU:
                if is_mineru:
                    return TaskQueue.EXTRACT_CPU_MINER_U
                return TaskQueue.EXTRACT_CPU
            case _:
                raise ValueError(f"unsupported TorchDevice {self}")

    def embed_queue(self) -> TaskQueue:
        match self:
            case TorchDevice.GPU:
                return TaskQueue.EMBED_GPU
            case TorchDevice.CPU:
                return TaskQueue.EMBED_CPU
            case _:
                raise ValueError(f"unsupported TorchDevice {self}")

    def to_extract(self) -> Device:
        match self:
            case TorchDevice.CPU:
                return Device.CPU
            case TorchDevice.GPU:
                return Device.CUDA
            case _:
                raise TypeError(f"unsupported TorchDevice {self}")
