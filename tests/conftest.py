from __future__ import annotations

import asyncio
import os
import urllib.error
from dataclasses import dataclass, replace
from typing import Any
from uuid import uuid4

import pytest
from botocore.exceptions import EndpointConnectionError

from opendalfs import OpendalFileSystem, ServiceFileSystem, get_service
from tests.utils.azblob import (
    AzBlobConfig,
    check_azblob_server,
    cleanup_container,
    create_test_container,
    delete_test_container,
)
from tests.utils.gcs import (
    GCSConfig,
    check_gcs_server,
)
from tests.utils.gcs import (
    cleanup_bucket as cleanup_gcs_bucket,
)
from tests.utils.gcs import (
    create_test_bucket as create_gcs_bucket,
)
from tests.utils.gcs import (
    delete_test_bucket as delete_gcs_bucket,
)
from tests.utils.s3 import S3Config, cleanup_bucket, create_test_bucket, get_s3_client
from tests.utils.webdav import (
    WebDAVConfig,
    check_webdav_server,
    cleanup_root,
    create_test_root,
)


@dataclass(frozen=True)
class CloudService:
    """Shared context for multi-bucket/container service adapter tests."""

    service: str
    native_protocol: str
    opendal_protocol: str
    authority_option: str
    primary: str
    secondary: str
    pinned_fs: ServiceFileSystem
    options: dict[str, Any]


def _require_service(service: str, *, emulated: bool = True) -> bool:
    raw = os.getenv("OPENDALFS_REQUIRE_SERVICES", "").strip().lower()
    if emulated and raw in {"1", "true", "yes", "all"}:
        return True
    return service in {item.strip() for item in raw.split(",") if item.strip()}


@pytest.fixture(scope="session")
def s3_config():
    return S3Config.from_env()


@pytest.fixture(scope="session")
def s3_server(s3_config):
    """Ensure the S3 test service is reachable, or skip locally when optional."""
    try:
        get_s3_client(s3_config).list_buckets()
    except EndpointConnectionError as err:
        if _require_service("s3"):
            pytest.fail(
                f"Required S3 service is unavailable at {s3_config.endpoint}: {err}"
            )
        raise pytest.skip.Exception(
            "S3 is unavailable; run the integration suite with just integration"
        ) from None


@pytest.fixture
def s3_fs(s3_server, s3_config):
    """Create the canonical-path S3 service adapter."""
    fs = get_service("opendal+s3")(
        bucket=s3_config.bucket,
        endpoint=s3_config.endpoint,
        region=s3_config.region,
        access_key_id=s3_config.access_key_id,
        secret_access_key=s3_config.secret_access_key,
        asynchronous=False,
    )

    create_test_bucket(s3_config)

    yield fs
    cleanup_bucket(s3_config)


@pytest.fixture
def s3fs_fs(s3_fs, s3_config):
    """Create the s3fs reference implementation against the same bucket."""
    from s3fs import S3FileSystem

    return S3FileSystem(
        key=s3_config.access_key_id,
        secret=s3_config.secret_access_key,
        client_kwargs={
            "endpoint_url": s3_config.endpoint,
            "region_name": s3_config.region,
        },
        use_listings_cache=False,
        skip_instance_cache=True,
    )


@pytest.fixture(scope="session")
def gcs_config():
    return GCSConfig.from_env()


@pytest.fixture(scope="session")
def gcs_server(gcs_config):
    """Ensure the fake GCS emulator is reachable, or skip locally when optional."""
    try:
        check_gcs_server(gcs_config)
    except (OSError, urllib.error.URLError) as err:
        if _require_service("gcs"):
            pytest.fail(
                f"Required GCS service is unavailable at {gcs_config.endpoint}: {err}"
            )
        raise pytest.skip.Exception(
            "GCS emulator is unavailable; run with just integration-gcs"
        ) from None


@pytest.fixture
def gcs_fs(gcs_server, gcs_config):
    """Create the canonical-path GCS service adapter."""
    fs = get_service("opendal+gcs")(
        bucket=gcs_config.bucket,
        endpoint=gcs_config.endpoint,
        skip_signature="true",
        asynchronous=False,
    )

    create_gcs_bucket(gcs_config)

    yield fs
    cleanup_gcs_bucket(gcs_config)


@pytest.fixture(scope="session")
def azblob_config():
    return AzBlobConfig.from_env()


@pytest.fixture(scope="session")
def azblob_server(azblob_config):
    """Ensure Azurite is reachable, or skip locally when optional."""
    try:
        check_azblob_server(azblob_config)
    except OSError as err:
        if _require_service("azblob"):
            pytest.fail(
                f"Required AzBlob service is unavailable at {azblob_config.endpoint}: {err}"
            )
        raise pytest.skip.Exception(
            "Azurite is unavailable; run with just integration-azblob"
        ) from None


@pytest.fixture
def azblob_fs(azblob_server, azblob_config):
    """Create the canonical-path Azure Blob service adapter."""
    fs = get_service("opendal+azblob")(
        container=azblob_config.container,
        endpoint=azblob_config.endpoint,
        account_name=azblob_config.account_name,
        account_key=azblob_config.account_key,
        asynchronous=False,
    )

    create_test_container(azblob_config)

    yield fs
    cleanup_container(azblob_config)


@pytest.fixture(scope="session")
def webdav_config():
    return WebDAVConfig.from_env()


@pytest.fixture(scope="session")
def webdav_server(webdav_config):
    """Ensure the WebDAV test server is reachable, or skip locally when optional."""
    try:
        check_webdav_server(webdav_config)
    except OSError as err:
        if _require_service("webdav"):
            pytest.fail(
                f"Required WebDAV service is unavailable at {webdav_config.endpoint}: {err}"
            )
        raise pytest.skip.Exception(
            "WebDAV server is unavailable; run with just integration-webdav"
        ) from None


@pytest.fixture
def webdav_fs(webdav_server, webdav_config):
    """Create an isolated WebDAV service adapter."""
    root = f"/opendalfs-{uuid4().hex}"
    create_test_root(webdav_config, root)
    fs = get_service("opendal+webdav")(
        endpoint=webdav_config.endpoint,
        root=root,
        # nginx-webdav rejects PROPFIND Depth: infinity (403); opt out so
        # OpenDAL >=0.48 uses Depth: 1 traversal instead of retrying 403s.
        disable_depth_infinity="true",
        asynchronous=False,
        skip_instance_cache=True,
    )
    yield fs
    cleanup_root(webdav_config, root)


def _cloud_bucket_fs(
    service: str,
    *,
    env_options: dict[str, str],
    anonymous_default: bool = True,
    authority: str = "bucket",
):
    prefix_env = f"OPENDAL_{service.upper()}"
    endpoint = os.getenv(f"{prefix_env}_ENDPOINT")
    bucket = os.getenv(f"{prefix_env}_{authority.upper()}")
    if not endpoint or not bucket:
        if _require_service(service, emulated=False):
            pytest.fail(
                f"Required {service.upper()} service is unconfigured; "
                f"set {prefix_env}_ENDPOINT and {prefix_env}_{authority.upper()}"
            )
        raise pytest.skip.Exception(
            f"{service.upper()} is unconfigured; "
            f"set {prefix_env}_ENDPOINT and {prefix_env}_{authority.upper()}"
        )

    options: dict[str, Any] = {
        authority: bucket,
        "endpoint": endpoint,
        "asynchronous": False,
    }
    has_creds = False
    for env_suffix, opt_name in env_options.items():
        if value := os.getenv(f"{prefix_env}_{env_suffix}"):
            options[opt_name] = value
            if opt_name in {"access_key_id", "secret_id"}:
                has_creds = True
    if anonymous_default and not has_creds:
        options["skip_signature"] = "true"

    prefix = f"opendalfs-test-{uuid4().hex}"
    fs = get_service(f"opendal+{service}")(**options)
    try:
        yield fs, f"{bucket}/{prefix}"
    finally:
        if fs.exists(f"{bucket}/{prefix}"):
            fs.rm(f"{bucket}/{prefix}", recursive=True)


@pytest.fixture
def oss_fs():
    """Create the OSS adapter when OPENDAL_OSS_* env vars are configured."""
    yield from _cloud_bucket_fs(
        "oss",
        env_options={
            "ACCESS_KEY_ID": "access_key_id",
            "ACCESS_KEY_SECRET": "access_key_secret",
            "SECURITY_TOKEN": "security_token",
        },
    )


@pytest.fixture
def cos_fs():
    """Create the COS adapter when OPENDAL_COS_* env vars are configured."""
    yield from _cloud_bucket_fs(
        "cos",
        env_options={
            "SECRET_ID": "secret_id",
            "SECRET_KEY": "secret_key",
            "SECURITY_TOKEN": "security_token",
        },
        anonymous_default=False,
    )


@pytest.fixture
def obs_fs():
    """Create the OBS adapter when OPENDAL_OBS_* env vars are configured."""
    yield from _cloud_bucket_fs(
        "obs",
        env_options={
            "ACCESS_KEY_ID": "access_key_id",
            "SECRET_ACCESS_KEY": "secret_access_key",
            "SECURITY_TOKEN": "security_token",
        },
    )


@pytest.fixture
def tos_fs():
    """Create the TOS adapter when OPENDAL_TOS_* env vars are configured."""
    yield from _cloud_bucket_fs(
        "tos",
        env_options={
            "REGION": "region",
            "ACCESS_KEY_ID": "access_key_id",
            "SECRET_ACCESS_KEY": "secret_access_key",
            "SECURITY_TOKEN": "security_token",
        },
    )


@pytest.fixture
def swift_fs():
    """Create the Swift adapter when OPENDAL_SWIFT_* env vars are configured."""
    yield from _cloud_bucket_fs(
        "swift",
        env_options={"TOKEN": "token"},
        anonymous_default=False,
        authority="container",
    )


@pytest.fixture
def memory_fs():
    """Create an in-memory filesystem for tests that don't require external services."""
    return OpendalFileSystem(
        scheme="memory",
        asynchronous=False,
        skip_instance_cache=True,
    )


def _build_backend_fs(request, tmp_path, *, asynchronous: bool) -> OpendalFileSystem:
    backend = request.param
    if backend == "memory":
        return OpendalFileSystem(
            scheme="memory", asynchronous=asynchronous, skip_instance_cache=True
        )
    if backend == "fs":
        storage_root = tmp_path / ("opendal-fs-async" if asynchronous else "opendal-fs")
        storage_root.mkdir()
        return OpendalFileSystem(
            scheme="fs",
            root=str(storage_root),
            asynchronous=asynchronous,
            skip_instance_cache=True,
        )
    svc_fs = request.getfixturevalue(f"{backend}_fs")
    options = {
        key: value
        for key, value in svc_fs.storage_options.items()
        if key not in {"asynchronous", "skip_instance_cache"}
    }
    return OpendalFileSystem(
        backend, **options, asynchronous=asynchronous, skip_instance_cache=True
    )


@pytest.fixture(params=["memory", "fs", "s3", "gcs", "azblob", "webdav"])
def any_fs(request, tmp_path):
    """Parametrized bare-path sync filesystem across all local and emulated backends."""
    return _build_backend_fs(request, tmp_path, asynchronous=False)


@pytest.fixture(params=["memory", "fs", "s3", "gcs", "azblob", "webdav"])
def any_async_fs(request, tmp_path):
    """Parametrized bare-path async filesystem across all local and emulated backends."""
    return _build_backend_fs(request, tmp_path, asynchronous=True)


@pytest.fixture(params=["s3", "gcs", "azblob"])
def cloud_service(request, s3_config, gcs_config, azblob_config):
    """Parametrized two-scope cloud service fixture for adapter behavior tests."""
    service = request.param
    if service == "s3":
        pinned_fs = request.getfixturevalue("s3_fs")
        secondary = replace(s3_config, bucket=f"opendalfs-{uuid4().hex}")
        create_test_bucket(secondary)
        try:
            yield CloudService(
                service="s3",
                native_protocol="s3",
                opendal_protocol="opendal+s3",
                authority_option="bucket",
                primary=s3_config.bucket,
                secondary=secondary.bucket,
                pinned_fs=pinned_fs,
                options={
                    "key": s3_config.access_key_id,
                    "secret": s3_config.secret_access_key,
                    "client_kwargs": {
                        "endpoint_url": s3_config.endpoint,
                        "region_name": s3_config.region,
                    },
                    "default_block_size": 4096,
                },
            )
        finally:
            cleanup_bucket(secondary)
            get_s3_client(secondary).delete_bucket(Bucket=secondary.bucket)
        return

    if service == "gcs":
        pinned_fs = request.getfixturevalue("gcs_fs")
        secondary = replace(gcs_config, bucket=f"opendalfs-{uuid4().hex}")
        create_gcs_bucket(secondary)
        try:
            yield CloudService(
                service="gcs",
                native_protocol="gs",
                opendal_protocol="opendal+gcs",
                authority_option="bucket",
                primary=gcs_config.bucket,
                secondary=secondary.bucket,
                pinned_fs=pinned_fs,
                options={
                    "endpoint_url": gcs_config.endpoint,
                    "token": "anon",
                    "block_size": 4096,
                },
            )
        finally:
            cleanup_gcs_bucket(secondary)
            delete_gcs_bucket(secondary)
        return

    pinned_fs = request.getfixturevalue("azblob_fs")
    secondary = replace(azblob_config, container=f"opendalfs-{uuid4().hex}")
    create_test_container(secondary)
    try:
        yield CloudService(
            service="azblob",
            native_protocol="az",
            opendal_protocol="opendal+azblob",
            authority_option="container",
            primary=azblob_config.container,
            secondary=secondary.container,
            pinned_fs=pinned_fs,
            options={
                "endpoint": azblob_config.endpoint,
                "account_name": azblob_config.account_name,
                "account_key": azblob_config.account_key,
                "block_size": 4096,
            },
        )
    finally:
        cleanup_container(secondary)
        delete_test_container(secondary)


@pytest.fixture(scope="function")
async def event_loop():
    """Create an instance of the default event loop for each test case."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()
