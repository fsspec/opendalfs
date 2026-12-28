from typing import Any

from .base import ServiceFileSystem


class WebDAVFileSystem(ServiceFileSystem):
    """WebDAV file server."""

    service = "webdav"
    protocol = "webdav"
    option_aliases = (("base_url", "endpoint"), ("endpoint_url", "endpoint"))

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)

        if (auth := prepared.pop("auth", None)) is not None:
            if not (
                isinstance(auth, tuple)
                and len(auth) == 2
                and all(isinstance(part, str) for part in auth)
            ):
                raise ValueError("auth must be a (username, password) tuple of strings")
            for name, value in zip(("username", "password"), auth, strict=True):
                if name in prepared and prepared[name] != value:
                    raise ValueError(f"Conflicting values for 'auth' and {name!r}")
                prepared[name] = value

        for option in ("disable_depth_infinity", "disable_create_dir"):
            if option in prepared and isinstance(prepared[option], bool):
                prepared[option] = "true" if prepared[option] else "false"
        return prepared


class OpendalWebDAVFileSystem(WebDAVFileSystem):
    protocol = "opendal+webdav"
