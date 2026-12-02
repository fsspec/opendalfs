from .base import ServiceFileSystem


class MemoryFileSystem(ServiceFileSystem):
    """In-memory filesystem backed by OpenDAL's ``memory`` service."""

    service = "memory"
    protocol = "memory"


class OpendalMemoryFileSystem(MemoryFileSystem):
    protocol = "opendal+memory"
