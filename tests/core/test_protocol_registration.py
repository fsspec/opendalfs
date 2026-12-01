import tomllib
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import fsspec
import pytest
from fsspec.core import url_to_fs
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import get_filesystem_class
from s3fs import S3FileSystem as S3FSFileSystem

from opendalfs import (
    AzBlobFileSystem,
    GCSFileSystem,
    S3FileSystem,
    ServiceFileSystem,
    all_services,
    get_service,
    override_protocols,
    register_service,
)
from opendalfs.errors import (
    BucketScopeError,
    ServiceNotFoundError,
    UnsupportedOperationError,
)
from tests.utils.azblob import (
    cleanup_container,
    create_test_container,
    delete_test_container,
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
from tests.utils.s3 import cleanup_bucket, create_test_bucket, get_s3_client


def test_installed_protocols_and_native_default():
    assert issubclass(get_filesystem_class("opendal+s3"), S3FileSystem)
    assert issubclass(get_filesystem_class("opendal+gcs"), GCSFileSystem)
    assert issubclass(get_filesystem_class("opendal+azblob"), AzBlobFileSystem)
    assert get_filesystem_class("s3") is S3FSFileSystem
    assert {"azblob", "gcs", "s3"} <= set(all_services())


def test_installed_entry_points_resolve_through_registry():
    with (Path(__file__).parents[2] / "pyproject.toml").open("rb") as config:
        entry_points = tomllib.load(config)["project"]["entry-points"]["fsspec.specs"]

    assert entry_points
    for protocol, target in entry_points.items():
        adapter = get_service(protocol)
        assert f"{adapter.__module__}:{adapter.__name__}" == target
        assert get_filesystem_class(protocol) is adapter

    assert get_service("s3") is S3FileSystem
    assert get_service("gs") is GCSFileSystem
    assert get_service("abfs") is AzBlobFileSystem
    with pytest.raises(ServiceNotFoundError):
        get_service("unknown-service")


def test_native_override_context():
    original = get_filesystem_class("s3")
    with override_protocols("s3"):
        fs, path = url_to_fs("s3://bucket/file")
        assert isinstance(fs, S3FileSystem)
        assert fs.unstrip_protocol(path) == "s3://bucket/file"
        assert get_filesystem_class("s3a") is S3FileSystem
    assert get_filesystem_class("s3") is original


def test_standalone_override_restore():
    original = get_filesystem_class("s3a")
    override = override_protocols("s3a")
    try:
        assert get_filesystem_class("s3a") is S3FileSystem
    finally:
        override.restore()
    assert get_filesystem_class("s3a") is original


@pytest.mark.parametrize("root", ["", "/"])
def test_unpinned_rejects_account_root(root):
    with pytest.raises(UnsupportedOperationError, match="specify a bucket path"):
        S3FileSystem().ls(root)


def test_register_custom_service_decorator():
    @register_service
    class CustomFS(ServiceFileSystem):
        service = "memory"
        protocol = "custom-memory"

    assert get_service("custom-memory") is CustomFS
    fs, path = url_to_fs("custom-memory:///path.txt")
    assert isinstance(fs, CustomFS)
    fs.pipe_file(path, b"contents")
    assert fs.cat_file("/path.txt") == b"contents"

    @register_service(protocol="custom-memory-alias")
    class AliasedFS(ServiceFileSystem):
        service = "memory"
        protocol = "ignored-default"

    assert get_service("custom-memory-alias") is AliasedFS
    assert get_filesystem_class("custom-memory-alias") is AliasedFS


def test_dynamic_service_paths_without_authority_match_fsspec_memory():
    adapter = register_service("memory")
    protocol = adapter.protocol
    assert protocol == "opendal+memory"
    assert register_service("memory") is adapter
    opendal_fs = fsspec.filesystem(protocol, skip_instance_cache=True)
    memory_fs = MemoryFileSystem(skip_instance_cache=True)
    root = "/integration/path-contract"

    def path_behavior(fs):
        file_path = f"{root}/one.txt"
        nested_path = f"{root}/nested/two.txt"
        fs.pipe_file(file_path, b"one")
        fs.pipe_file(nested_path, b"two")
        behavior = {
            "name": fs.info(file_path)["name"],
            "find": fs.find(root),
            "walk": list(fs.walk(root)),
        }
        fs.rm(root, recursive=True)
        return behavior

    assert path_behavior(opendal_fs) == path_behavior(memory_fs)
    assert opendal_fs.unstrip_protocol(root) == f"{protocol}://{root}"


@pytest.mark.parametrize("adapter_name", ["s3", "opendal+s3"])
@pytest.mark.parametrize("protocol", ["s3", "opendal+s3"])
def test_pinned_rejects_foreign_authority(adapter_name, protocol):
    adapter = get_service(adapter_name)
    fs = adapter(bucket="my-bucket", region="us-east-1")
    url = f"{protocol}://other-bucket/key"
    with pytest.raises(BucketScopeError, match="other-bucket"):
        fs.open(url, "wb")
    with pytest.raises(BucketScopeError, match="other-bucket"):
        fs.glob(f"{url}*")

    with (
        override_protocols("s3"),
        pytest.raises(BucketScopeError, match="other-bucket"),
        fsspec.open(url, "wb", bucket="my-bucket", region="us-east-1"),
    ):
        pytest.fail("Foreign authority was accepted")


def test_pinned_url_to_fs_keeps_single_bucket_option():
    fs, path = url_to_fs("opendal+s3://bucket/key", bucket="bucket", region="us-east-1")
    assert isinstance(fs, S3FileSystem)
    assert fs.unstrip_protocol(path) == "opendal+s3://bucket/key"
    assert fs.unstrip_protocol("key") == "opendal+s3://bucket/key"


def test_pinned_s3_repeated_authority(s3_fs, s3_config, tmp_path):
    bucket = s3_config.bucket
    directory = f"{bucket}/{bucket}"
    source = f"{directory}/source.txt"
    copied = f"{directory}/copied.txt"
    moved = f"{directory}/moved.txt"

    with s3_fs.open(s3_fs.unstrip_protocol(source), "wb") as source_file:
        source_file.write(b"content")
    with s3_fs.open(source, "rb") as source_file:
        assert source_file.read() == b"content"

    download = tmp_path / "source.txt"
    s3_fs.get_file(source, download)
    s3_fs.cp_file(source, copied)
    s3_fs.mv(copied, moved)

    assert download.read_bytes() == b"content"
    assert s3_fs.cat_file(moved) == b"content"
    assert not s3_fs.exists("source.txt")
    assert s3_fs.info(moved)["name"] == moved
    assert set(s3_fs.ls(directory, detail=False)) == {source, moved}
    assert set(s3_fs.glob(f"{directory}/*.txt")) == {source, moved}
    assert set(s3_fs.glob("*/*.txt")) == {source, moved}
    s3_fs.pipe_file("bare-key", b"bare")
    assert s3_fs.cat_file(f"{bucket}/bare-key") == b"bare"


@pytest.fixture
def second_s3_bucket(s3_server, s3_config):
    config = replace(s3_config, bucket=f"opendalfs-{uuid4().hex}")
    create_test_bucket(config)
    try:
        yield config.bucket
    finally:
        cleanup_bucket(config)
        get_s3_client(config).delete_bucket(Bucket=config.bucket)


def test_unpinned_s3_multi_bucket(s3_fs, s3_config, second_s3_bucket):
    bucket = s3_config.bucket
    other = second_s3_bucket
    options = {
        "key": s3_config.access_key_id,
        "secret": s3_config.secret_access_key,
        "client_kwargs": {
            "endpoint_url": s3_config.endpoint,
            "region_name": s3_config.region,
        },
        "default_block_size": 4096,
    }
    with override_protocols("s3"):
        urls = [f"s3://{bucket}/a", f"s3://{other}/b"]
        fs, path = url_to_fs(urls[0], **options)
        assert fs.unstrip_protocol(path) == urls[0]
        with fsspec.open(urls[0], "wb", **options) as file:
            assert file.blocksize == 4096
            file.write(b"one")
        with fs.open(urls[1], "wb") as file:
            file.write(b"two")

        with fsspec.open_files(urls, **options) as files:
            assert [file.read() for file in files] == [b"one", b"two"]

        assert fs.ls(bucket, detail=False) == [f"{bucket}/a"]
        assert fs.ls(other, detail=False) == [f"{other}/b"]
        fs.cp_file(urls[0], f"{other}/copy")
        fs.mv(f"{other}/copy", f"{bucket}/moved")
        assert fs.cat_file(f"{bucket}/moved") == b"one"
        assert not fs.exists(f"{other}/copy")
        assert set(fs.ls(bucket, detail=False)) == {f"{bucket}/a", f"{bucket}/moved"}
        assert fs.ls(other, detail=False) == [f"{other}/b"]


async def test_unpinned_s3_async_open(s3_fs, s3_config, second_s3_bucket):
    fs = S3FileSystem(
        **{
            name: value
            for name, value in s3_fs.storage_options.items()
            if name not in {"bucket", "asynchronous"}
        },
        asynchronous=True,
    )
    first = await fs.open_async(f"s3://{s3_config.bucket}/key", "wb")
    second = await fs.open_async(f"s3://{second_s3_bucket}/key", "wb")
    async with first, second:
        await first.write(b"one")
        await second.write(b"two")
    for bucket, data in [(s3_config.bucket, b"one"), (second_s3_bucket, b"two")]:
        async with await fs.open_async(f"s3://{bucket}/key") as file:
            assert await file.read() == data


@pytest.fixture
def second_gcs_bucket(gcs_server, gcs_config):
    config = replace(gcs_config, bucket=f"opendalfs-{uuid4().hex}")
    create_gcs_bucket(config)
    try:
        yield config.bucket
    finally:
        cleanup_gcs_bucket(config)
        delete_gcs_bucket(config)


def test_unpinned_gcs_multi_bucket(gcs_fs, gcs_config, second_gcs_bucket):
    bucket = gcs_config.bucket
    other = second_gcs_bucket
    options = {
        "endpoint_url": gcs_config.endpoint,
        "skip_signature": "true",
        "block_size": 4096,
    }
    with override_protocols("gcs"):
        urls = [f"gs://{bucket}/a", f"gs://{other}/b"]
        fs, path = url_to_fs(urls[0], **options)
        assert isinstance(fs, GCSFileSystem)
        assert fs.unstrip_protocol(path) == urls[0]
        with fsspec.open(urls[0], "wb", **options) as file:
            assert file.blocksize == 4096
            file.write(b"one")
        with fs.open(urls[1], "wb") as file:
            file.write(b"two")

        with fsspec.open_files(urls, **options) as files:
            assert [file.read() for file in files] == [b"one", b"two"]

        assert fs.ls(bucket, detail=False) == [f"{bucket}/a"]
        assert fs.ls(other, detail=False) == [f"{other}/b"]
        fs.cp_file(urls[0], f"{other}/copy")
        fs.mv(f"{other}/copy", f"{bucket}/moved")
        assert fs.cat_file(f"{bucket}/moved") == b"one"
        assert not fs.exists(f"{other}/copy")
        assert set(fs.ls(bucket, detail=False)) == {f"{bucket}/a", f"{bucket}/moved"}
        assert fs.ls(other, detail=False) == [f"{other}/b"]


@pytest.fixture
def second_azblob_container(azblob_server, azblob_config):
    config = replace(azblob_config, container=f"opendalfs-{uuid4().hex}")
    create_test_container(config)
    try:
        yield config.container
    finally:
        cleanup_container(config)
        delete_test_container(config)


def test_unpinned_azblob_multi_container(
    azblob_fs, azblob_config, second_azblob_container
):
    container = azblob_config.container
    other = second_azblob_container
    options = {
        "endpoint": azblob_config.endpoint,
        "account_name": azblob_config.account_name,
        "account_key": azblob_config.account_key,
        "block_size": 4096,
    }
    with override_protocols("azblob"):
        urls = [f"az://{container}/a", f"az://{other}/b"]
        fs, path = url_to_fs(urls[0], **options)
        assert isinstance(fs, AzBlobFileSystem)
        assert fs.unstrip_protocol(path) == urls[0]
        with fsspec.open(urls[0], "wb", **options) as file:
            assert file.blocksize == 4096
            file.write(b"one")
        with fs.open(urls[1], "wb") as file:
            file.write(b"two")

        with fsspec.open_files(urls, **options) as files:
            assert [file.read() for file in files] == [b"one", b"two"]

        assert fs.ls(container, detail=False) == [f"{container}/a"]
        assert fs.ls(other, detail=False) == [f"{other}/b"]
        fs.cp_file(urls[0], f"{other}/copy")
        fs.mv(f"{other}/copy", f"{container}/moved")
        assert fs.cat_file(f"{container}/moved") == b"one"
        assert not fs.exists(f"{other}/copy")
        assert set(fs.ls(container, detail=False)) == {
            f"{container}/a",
            f"{container}/moved",
        }
        assert fs.ls(other, detail=False) == [f"{other}/b"]
