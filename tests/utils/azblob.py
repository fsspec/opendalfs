from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import http.client
import os
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass

AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
_API_VERSION = "2023-11-03"


@dataclass(frozen=True)
class AzBlobConfig:
    endpoint: str
    container: str
    account_name: str
    account_key: str

    @classmethod
    def from_env(cls) -> AzBlobConfig:
        account = os.getenv("OPENDAL_AZBLOB_ACCOUNT_NAME", AZURITE_ACCOUNT)
        return cls(
            endpoint=os.getenv(
                "OPENDAL_AZBLOB_ENDPOINT", f"http://127.0.0.1:10000/{account}"
            ),
            container=os.getenv("OPENDAL_AZBLOB_CONTAINER", "test-container"),
            account_name=account,
            account_key=os.getenv("OPENDAL_AZBLOB_ACCOUNT_KEY", AZURITE_KEY),
        )


def _signed_request(
    config: AzBlobConfig,
    method: str,
    rel_path: str,
    *,
    query: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    parsed = urllib.parse.urlsplit(config.endpoint.rstrip("/"))
    base_path = parsed.path.rstrip("/")
    full_path = f"{base_path}/{rel_path.lstrip('/')}" if rel_path else base_path
    query = query or {}

    date = datetime.datetime.now(datetime.UTC).strftime("%a, %d %b %Y %H:%M:%S GMT")
    canonical_query = "".join(
        f"\n{key}:{value}" for key, value in sorted(query.items())
    )
    canonical_resource = f"/{config.account_name}{full_path}{canonical_query}"
    string_to_sign = (
        f"{method}\n\n\n\n\n\n\n\n\n\n\n\n"
        f"x-ms-date:{date}\nx-ms-version:{_API_VERSION}\n{canonical_resource}"
    )
    signature = base64.b64encode(
        hmac.new(
            base64.b64decode(config.account_key),
            string_to_sign.encode(),
            hashlib.sha256,
        ).digest()
    ).decode()

    qs = urllib.parse.urlencode(query)
    target = f"{full_path}?{qs}" if qs else full_path
    headers = {
        "x-ms-date": date,
        "x-ms-version": _API_VERSION,
        "Authorization": f"SharedKey {config.account_name}:{signature}",
    }
    if method == "PUT":
        headers["Content-Length"] = "0"

    conn = http.client.HTTPConnection(
        parsed.hostname or "127.0.0.1", parsed.port or 10000, timeout=5
    )
    try:
        conn.request(method, target, headers=headers)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def check_azblob_server(config: AzBlobConfig) -> None:
    """Verify the Azurite Blob emulator is reachable."""
    status, body = _signed_request(config, "GET", "", query={"comp": "list"})
    if status != 200:
        raise OSError(f"Azurite returned HTTP {status}: {body.decode(errors='ignore')}")


def create_test_container(config: AzBlobConfig) -> None:
    """Create the test Azure Blob container if it does not already exist."""
    status, body = _signed_request(
        config, "PUT", config.container, query={"restype": "container"}
    )
    if status not in (201, 409):
        raise RuntimeError(
            f"Failed to create container {config.container!r}: HTTP {status} {body!r}"
        )


def cleanup_container(config: AzBlobConfig) -> None:
    """Delete all blobs in the test Azure Blob container across all pages."""
    marker: str | None = None
    try:
        while True:
            query = {"restype": "container", "comp": "list"}
            if marker:
                query["marker"] = marker
            status, body = _signed_request(config, "GET", config.container, query=query)
            if status == 404:
                return
            if status != 200:
                print(f"Warning: AzBlob cleanup failed: HTTP {status}")
                return
            root = ET.fromstring(body)  # noqa: S314
            for blob in root.findall("./Blobs/Blob/Name"):
                if blob.text:
                    encoded = urllib.parse.quote(blob.text, safe="/")
                    _signed_request(config, "DELETE", f"{config.container}/{encoded}")
            next_marker = root.findtext("NextMarker")
            if not next_marker:
                break
            marker = next_marker
    except Exception as error:
        print(f"Warning: AzBlob cleanup failed: {error}")


def delete_test_container(config: AzBlobConfig) -> None:
    """Delete the test Azure Blob container."""
    status, body = _signed_request(
        config, "DELETE", config.container, query={"restype": "container"}
    )
    if status not in (202, 404):
        raise RuntimeError(
            f"Failed to delete container {config.container!r}: HTTP {status} {body!r}"
        )
