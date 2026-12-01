import asyncio
import os
import urllib.error

import pytest
from botocore.exceptions import EndpointConnectionError

from opendalfs import OpendalFileSystem, get_service
from tests.utils.azblob import (
    AzBlobConfig,
    check_azblob_server,
    cleanup_container,
    create_test_container,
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
from tests.utils.s3 import S3Config, cleanup_bucket, create_test_bucket, get_s3_client


def _require_service(service: str) -> bool:
    raw = os.getenv("OPENDALFS_REQUIRE_SERVICES", "").strip().lower()
    if raw in {"1", "true", "yes", "all"}:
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


@pytest.fixture
def memory_fs():
    """Create an in-memory filesystem for tests that don't require external services."""
    return OpendalFileSystem(
        scheme="memory",
        asynchronous=False,
        skip_instance_cache=True,
    )


@pytest.fixture(params=["memory", "s3"])
def any_fs(request):
    if request.param == "memory":
        return OpendalFileSystem(
            scheme="memory", asynchronous=False, skip_instance_cache=True
        )
    s3_fs = request.getfixturevalue("s3_fs")
    return OpendalFileSystem("s3", **s3_fs.storage_options, skip_instance_cache=True)


@pytest.fixture(scope="function")
async def event_loop():
    """Create an instance of the default event loop for each test case."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.mark.asyncio
async def test_write_read(s3_fs):
    """Test basic write and read operations."""
    for fs in [s3_fs]:
        content = b"test content"
        await fs._pipe_file("test.txt", content)
        result = await fs._cat_file("test.txt")
        assert result == content
