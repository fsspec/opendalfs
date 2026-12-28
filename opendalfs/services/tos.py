from .base import ServiceFileSystem


class TOSFileSystem(ServiceFileSystem):
    """Volcengine Torch Object Storage (TOS)."""

    service = "tos"
    protocol = ("tos", "tosfs")
    authority_option = "bucket"
    option_aliases = (
        ("key", "access_key_id"),
        ("secret", "secret_access_key"),
        ("session_token", "security_token"),
        ("token", "security_token"),
        ("endpoint_url", "endpoint"),
    )
    anon_option = ("skip_signature", "true")


class OpendalTOSFileSystem(TOSFileSystem):
    protocol = "opendal+tos"
