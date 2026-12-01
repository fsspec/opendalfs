from typing import Any

from .base import ServiceFileSystem, _rename_option


class GCSFileSystem(ServiceFileSystem):
    """Google Cloud Storage."""

    service = "gcs"
    protocol = ("gs", "gcs")
    authority_option = "bucket"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "endpoint_url", "endpoint")
        if prepared.get("token") == "anon":
            prepared.pop("token")
            prepared.setdefault("allow_anonymous", "true")
            prepared.setdefault("disable_vm_metadata", "true")
        return prepared


class _OpendalGCSFileSystem(GCSFileSystem):
    protocol = "opendal+gcs"
