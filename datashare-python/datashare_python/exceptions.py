from abc import ABC

from datashare_python.objects import ArtifactType, ManifestEntry

from .objects import DocArtifact


class DatashareError(Exception, ABC): ...


class UnknownTask(DatashareError, ValueError):
    def __init__(self, task_id: str, worker_id: str | None = None):
        msg = f'Unknown task "{task_id}"'
        if worker_id is not None:
            msg += f" for {worker_id}"
        super().__init__(msg)


class DependencyInjectionError(DatashareError, RuntimeError):
    def __init__(self, name: str):
        msg = f"{name} was not injected"
        super().__init__(msg)


class ManifestNotFound(DatashareError):
    def __init__(self, doc_id: str):
        msg = f"could not find artifact manifest for {doc_id}"
        super().__init__(msg)


class InvalidManifest(DatashareError):
    def __init__(self, doc_id: str):
        msg = f"invalid artifact manifest for {doc_id}"
        super().__init__(msg)


class ManifestUpdateFailure(DatashareError):
    def __init__(self, doc_id: str):
        self.doc_id = doc_id
        msg = f"failed to update manifest for {self.doc_id}"
        super().__init__(msg)


class ArtifactNotFound(DatashareError):
    def __init__(
        self,
        doc_id: str,
        artifact_type: type[DocArtifact] | type[ManifestEntry] | ArtifactType,
    ):
        match artifact_type:
            case type() if issubclass(artifact_type, ManifestEntry):
                name = artifact_type.registered_name
            case type() if issubclass(artifact_type, DocArtifact):
                name = artifact_type.type
            case ArtifactType():
                name = artifact_type.value
            case _:
                raise TypeError(f"invalid artifact type {artifact_type}")
        msg = f"could not find {name} for {doc_id}"
        super().__init__(msg)
