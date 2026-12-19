"""Output targets: local folder (dev/tests) or Azure Blob Storage."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Protocol


class Writer(Protocol):
    def write(self, path: str, data: bytes) -> None: ...
    def delete(self, path: str) -> None: ...


class LocalWriter:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def write(self, path: str, data: bytes) -> None:
        """Write to a temp file and rename, so a crash never leaves a half-written file."""
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.tmp")
        tmp.write_bytes(data)
        os.replace(tmp, target)

    def delete(self, path: str) -> None:
        (self.root / path).unlink(missing_ok=True)


class BlobWriter:
    def __init__(self, connection_string: str, container: str) -> None:
        from azure.storage.blob import BlobServiceClient

        service = BlobServiceClient.from_connection_string(connection_string)
        self._container = service.get_container_client(container)

    def write(self, path: str, data: bytes) -> None:
        self._container.upload_blob(path, data, overwrite=True)

    def delete(self, path: str) -> None:
        from azure.core.exceptions import ResourceNotFoundError

        try:
            self._container.delete_blob(path)
        except ResourceNotFoundError:
            pass
