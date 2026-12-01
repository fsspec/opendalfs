from __future__ import annotations

import http.client
import os
import urllib.parse
from dataclasses import dataclass


@dataclass(frozen=True)
class WebDAVConfig:
    endpoint: str

    @classmethod
    def from_env(cls) -> WebDAVConfig:
        return cls(
            endpoint=os.getenv("OPENDAL_WEBDAV_ENDPOINT", "http://127.0.0.1:8088")
        )


def _request(
    endpoint: str,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
) -> int:
    parsed = urllib.parse.urlsplit(endpoint.rstrip("/"))
    base_path = parsed.path.rstrip("/")
    target = (
        f"{base_path}/{path.lstrip('/')}" if path.lstrip("/") else (base_path or "/")
    )
    conn = http.client.HTTPConnection(
        parsed.hostname or "127.0.0.1", parsed.port or 80, timeout=5
    )
    try:
        conn.request(method, target, headers=headers or {})
        resp = conn.getresponse()
        resp.read()
        return resp.status
    finally:
        conn.close()


def check_webdav_server(config: WebDAVConfig) -> None:
    """Verify the WebDAV server is reachable."""
    status = _request(config.endpoint, "PROPFIND", "/", headers={"Depth": "0"})
    if status not in (200, 207):
        raise OSError(f"WebDAV server returned HTTP {status}")


def create_test_root(config: WebDAVConfig, root: str) -> None:
    """Create an isolated root directory on the WebDAV server."""
    target = f"/{root.strip('/')}/"
    status = _request(config.endpoint, "MKCOL", target)
    if status not in (201, 405):
        raise RuntimeError(f"Failed to create WebDAV root {target!r}: HTTP {status}")


def cleanup_root(config: WebDAVConfig, root: str) -> None:
    """Remove an isolated test root directory from the WebDAV server."""
    target = f"/{root.strip('/')}/"
    try:
        status = _request(config.endpoint, "DELETE", target)
        if status not in (200, 204, 404):
            print(f"Warning: WebDAV cleanup of {target!r} returned HTTP {status}")
    except Exception as error:
        print(f"Warning: WebDAV cleanup failed: {error}")
