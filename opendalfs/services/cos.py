from typing import Any

from .base import ServiceFileSystem, _rename_option


class COSFileSystem(ServiceFileSystem):
    """Tencent Cloud Object Storage (COS)."""

    service = "cos"
    protocol = "cos"
    authority_option = "bucket"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        for alias, name in (
            ("key", "secret_id"),
            ("secret", "secret_key"),
            ("token", "security_token"),
            ("endpoint_url", "endpoint"),
            ("default_block_size", "block_size"),
        ):
            _rename_option(prepared, alias, name)
        return prepared


class OpendalCOSFileSystem(COSFileSystem):
    protocol = "opendal+cos"
