from .base import ServiceFileSystem


class SwiftFileSystem(ServiceFileSystem):
    """OpenStack Swift object storage."""

    service = "swift"
    protocol = "swift"
    authority_option = "container"
    option_aliases = (("endpoint_url", "endpoint"),)


class OpendalSwiftFileSystem(SwiftFileSystem):
    protocol = "opendal+swift"
