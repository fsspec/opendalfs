from .base import ServiceFileSystem


class OBSFileSystem(ServiceFileSystem):
    """Huawei Cloud Object Storage Service (OBS)."""

    service = "obs"
    protocol = "obs"
    authority_option = "bucket"
    option_aliases = (
        ("key", "access_key_id"),
        ("secret", "secret_access_key"),
        ("token", "security_token"),
        ("endpoint_url", "endpoint"),
    )
    anon_option = ("skip_signature", "true")


class OpendalOBSFileSystem(OBSFileSystem):
    protocol = "opendal+obs"
