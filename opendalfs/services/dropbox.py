from typing import Any

from .base import ServiceFileSystem


class DropboxFileSystem(ServiceFileSystem):
    """Dropbox (paths start at the account root)."""

    service = "dropbox"
    protocol = "dropbox"
    option_aliases = (("token", "access_token"),)

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        if prepared.pop("client", None) is not None:
            raise ValueError(
                "A Dropbox client object is not supported; pass token= or "
                "refresh_token= with client_id= and client_secret="
            )
        return prepared


class OpendalDropboxFileSystem(DropboxFileSystem):
    protocol = "opendal+dropbox"
