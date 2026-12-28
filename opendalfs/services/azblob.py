from .base import ServiceFileSystem


class AzBlobFileSystem(ServiceFileSystem):
    """Azure Blob Storage."""

    service = "azblob"
    protocol = ("az", "azure", "abfs", "abfss")
    authority_option = "container"
    option_aliases = (
        ("endpoint_url", "endpoint"),
        ("blocksize", "block_size"),
    )
    anon_option = ("skip_signature", "true")


class OpendalAzBlobFileSystem(AzBlobFileSystem):
    protocol = "opendal+azblob"
