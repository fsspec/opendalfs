from typing import Any

from .base import ServiceFileSystem, _rename_option, _set_option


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
            _set_option(prepared, "skip_signature", "true", "token")
        return prepared


class OpendalGCSFileSystem(GCSFileSystem):
    protocol = "opendal+gcs"
