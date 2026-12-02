from typing import Any

from .base import ServiceFileSystem, _rename_option, _set_option


class TOSFileSystem(ServiceFileSystem):
    """Volcengine Torch Object Storage (TOS)."""

    service = "tos"
    protocol = ("tos", "tosfs")
    authority_option = "bucket"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        for alias, name in (
            ("key", "access_key_id"),
            ("secret", "secret_access_key"),
            ("session_token", "security_token"),
            ("token", "security_token"),
            ("endpoint_url", "endpoint"),
            ("default_block_size", "block_size"),
        ):
            _rename_option(prepared, alias, name)
        if prepared.pop("anon", False):
            _set_option(prepared, "skip_signature", "true", "anon")
        return prepared


class OpendalTOSFileSystem(TOSFileSystem):
    protocol = "opendal+tos"
