from typing import Any

from .base import ServiceFileSystem, _rename_option


class SwiftFileSystem(ServiceFileSystem):
    """OpenStack Swift object storage."""

    service = "swift"
    protocol = "swift"
    authority_option = "container"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "endpoint_url", "endpoint")
        return prepared


class OpendalSwiftFileSystem(SwiftFileSystem):
    protocol = "opendal+swift"
