from .base import ServiceFileSystem


class OSSFileSystem(ServiceFileSystem):
    """Alibaba Cloud Object Storage Service (OSS)."""

    service = "oss"
    protocol = "oss"
    authority_option = "bucket"
    option_aliases = (
        ("key", "access_key_id"),
        ("secret", "access_key_secret"),
        ("token", "security_token"),
        ("endpoint_url", "endpoint"),
    )
    anon_option = ("skip_signature", "true")


class OpendalOSSFileSystem(OSSFileSystem):
    protocol = "opendal+oss"
