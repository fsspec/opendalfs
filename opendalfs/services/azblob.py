from typing import Any

from .base import ServiceFileSystem, _rename_option, _set_option


class AzBlobFileSystem(ServiceFileSystem):
    """Azure Blob Storage."""

    service = "azblob"
    protocol = ("az", "azure", "abfs", "abfss")
    authority_option = "container"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "endpoint_url", "endpoint")
        _rename_option(prepared, "blocksize", "block_size")
        if prepared.pop("anon", False):
            _set_option(prepared, "skip_signature", "true", "anon")
        return prepared


class OpendalAzBlobFileSystem(AzBlobFileSystem):
    protocol = "opendal+azblob"
