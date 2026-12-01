from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass


@dataclass(frozen=True)
class GCSConfig:
    endpoint: str
    bucket: str

    @classmethod
    def from_env(cls) -> GCSConfig:
        return cls(
            endpoint=os.getenv("OPENDAL_GCS_ENDPOINT", "http://127.0.0.1:4443"),
            bucket=os.getenv("OPENDAL_GCS_BUCKET", "test-bucket"),
        )


def _request(
    url: str, *, method: str = "GET", payload: dict[str, object] | None = None
) -> bytes:
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)  # noqa: S310
    with urllib.request.urlopen(req, timeout=5) as resp:  # noqa: S310
        return resp.read()


def check_gcs_server(config: GCSConfig) -> None:
    """Verify the fake GCS emulator is reachable."""
    _request(f"{config.endpoint.rstrip('/')}/storage/v1/b")


def create_test_bucket(config: GCSConfig) -> None:
    """Create the test GCS bucket if it does not already exist."""
    try:
        _request(
            f"{config.endpoint.rstrip('/')}/storage/v1/b",
            method="POST",
            payload={"name": config.bucket},
        )
    except urllib.error.HTTPError as err:
        if err.code != 409:
            raise


def cleanup_bucket(config: GCSConfig) -> None:
    """Delete all objects in the test GCS bucket across all listing pages."""
    base = config.endpoint.rstrip("/")
    page_token: str | None = None
    try:
        while True:
            query = f"?pageToken={urllib.parse.quote(page_token)}" if page_token else ""
            raw = _request(f"{base}/storage/v1/b/{config.bucket}/o{query}")
            payload = json.loads(raw)
            for item in payload.get("items", []):
                name = urllib.parse.quote(item["name"], safe="")
                try:
                    _request(
                        f"{base}/storage/v1/b/{config.bucket}/o/{name}",
                        method="DELETE",
                    )
                except urllib.error.HTTPError as err:
                    if err.code != 404:
                        raise
            page_token = payload.get("nextPageToken")
            if not page_token:
                break
    except Exception as error:
        print(f"Warning: GCS cleanup failed: {error}")


def delete_test_bucket(config: GCSConfig) -> None:
    """Delete an empty test GCS bucket."""
    try:
        _request(
            f"{config.endpoint.rstrip('/')}/storage/v1/b/{config.bucket}",
            method="DELETE",
        )
    except urllib.error.HTTPError as err:
        if err.code != 404:
            raise
