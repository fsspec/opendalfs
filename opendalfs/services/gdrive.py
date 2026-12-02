from typing import Any

from .base import ServiceFileSystem, _rename_option


class GDriveFileSystem(ServiceFileSystem):
    """Google Drive (OAuth 2.0)."""

    service = "gdrive"
    protocol = "gdrive"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "default_block_size", "block_size")
        for option in ("root_file_id", "drive", "drive_id", "spaces"):
            if prepared.pop(option, None) is not None:
                raise ValueError(
                    f"{option!r} is not supported; use a Drive path in root="
                )
        for option in ("token", "creds", "auth_kwargs", "access"):
            if prepared.pop(option, None) is not None:
                raise ValueError(
                    f"{option!r} is not supported; supply OAuth credentials via "
                    "access_token or refresh_token with client_id and client_secret"
                )
        return prepared


class OpendalGDriveFileSystem(GDriveFileSystem):
    protocol = "opendal+gdrive"
