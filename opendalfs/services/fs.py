from typing import Any

from .base import ServiceFileSystem


class LocalFileSystem(ServiceFileSystem):
    """Local filesystem backed by OpenDAL's ``fs`` service."""

    service = "fs"
    protocol = "file"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        prepared.setdefault("root", "/")
        return prepared


class OpendalLocalFileSystem(LocalFileSystem):
    protocol = "opendal+fs"
