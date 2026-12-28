from .base import ServiceFileSystem


class COSFileSystem(ServiceFileSystem):
    """Tencent Cloud Object Storage (COS)."""

    service = "cos"
    protocol = "cos"
    authority_option = "bucket"
    option_aliases = (
        ("key", "secret_id"),
        ("secret", "secret_key"),
        ("token", "security_token"),
        ("endpoint_url", "endpoint"),
    )


class OpendalCOSFileSystem(COSFileSystem):
    protocol = "opendal+cos"
