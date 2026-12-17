"""Protocol registration, opt-in overrides, and bucket/container routing tests."""

import pickle
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import fsspec
import pytest
from fsspec.core import url_to_fs
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import get_filesystem_class
from s3fs import S3FileSystem as S3FSFileSystem

from opendalfs import (
    AlluxioFileSystem,
    AzBlobFileSystem,
    COSFileSystem,
    DropboxFileSystem,
    GCSFileSystem,
    GDriveFileSystem,
    HTTPFileSystem,
    HuggingFaceFileSystem,
    IPFSFileSystem,
    LocalFileSystem,
    OBSFileSystem,
    OpendalFileSystem,
    OSSFileSystem,
    S3FileSystem,
    ServiceFileSystem,
    SwiftFileSystem,
    TOSFileSystem,
    WebDAVFileSystem,
    all_services,
    get_service,
    override_protocols,
    register_service,
)
from opendalfs import MemoryFileSystem as OpendalMemoryFileSystem
from opendalfs.errors import (
    BucketScopeError,
    ServiceNotFoundError,
    UnsupportedOperationError,
)


def test_installed_protocols_and_registry_lookup():
    for protocol, expected in (
        ("opendal+alluxio", AlluxioFileSystem),
        ("opendal+s3", S3FileSystem),
        ("opendal+fs", LocalFileSystem),
        ("opendal+gdrive", GDriveFileSystem),
        ("opendal+gcs", GCSFileSystem),
        ("opendal+azblob", AzBlobFileSystem),
        ("opendal+http", HTTPFileSystem),
        ("opendal+https", HTTPFileSystem),
        ("opendal+memory", OpendalMemoryFileSystem),
        ("opendal+oss", OSSFileSystem),
        ("opendal+webdav", WebDAVFileSystem),
        ("opendal+cos", COSFileSystem),
        ("opendal+obs", OBSFileSystem),
        ("opendal+tos", TOSFileSystem),
        ("opendal+dropbox", DropboxFileSystem),
        ("opendal+huggingface", HuggingFaceFileSystem),
        ("opendal+ipfs", IPFSFileSystem),
        ("opendal+swift", SwiftFileSystem),
    ):
        adapter = get_service(protocol)
        assert issubclass(adapter, expected)
        assert get_filesystem_class(protocol) is adapter

    assert get_filesystem_class("opendal") is OpendalFileSystem
    assert get_filesystem_class("s3") is S3FSFileSystem
    assert {
        "alluxio",
        "azblob",
        "cos",
        "dropbox",
        "fs",
        "gcs",
        "gdrive",
        "http",
        "huggingface",
        "ipfs",
        "memory",
        "obs",
        "oss",
        "s3",
        "swift",
        "tos",
        "webdav",
    } <= set(all_services())
    assert get_service("s3") is S3FileSystem
    assert get_service("gs") is GCSFileSystem
    assert get_service("abfs") is AzBlobFileSystem
    assert get_service("azure") is AzBlobFileSystem
    assert get_service("fs") is LocalFileSystem
    assert get_service("file") is LocalFileSystem
    assert get_service("memory") is OpendalMemoryFileSystem
    assert get_service("http") is HTTPFileSystem
    assert get_service("https") is HTTPFileSystem
    assert get_service("oss") is OSSFileSystem
    assert get_service("webdav") is WebDAVFileSystem
    assert get_service("cos") is COSFileSystem
    assert get_service("obs") is OBSFileSystem
    assert get_service("swift") is SwiftFileSystem
    assert get_service("tos") is TOSFileSystem
    assert get_service("tosfs") is TOSFileSystem
    assert get_service("dropbox") is DropboxFileSystem
    assert get_service("hf") is HuggingFaceFileSystem
    assert get_service("huggingface") is HuggingFaceFileSystem
    assert get_service("ipfs") is IPFSFileSystem
    assert get_service("ipns") is IPFSFileSystem
    with pytest.raises(ServiceNotFoundError):
        get_service("unknown-service")


def test_generic_opendal_protocol_dispatches_by_scheme(tmp_path):
    with pytest.raises(TypeError, match="scheme"):
        fsspec.filesystem("opendal")

    file_url = "opendal:///reports/note.txt"
    with fsspec.open(file_url, "wb", scheme="fs", root=str(tmp_path)) as stream:
        stream.write(b"from-fs")

    fs_local, local_path = url_to_fs(file_url, scheme="fs", root=str(tmp_path))
    assert isinstance(fs_local, OpendalFileSystem)
    assert fs_local.unstrip_protocol(local_path) == file_url
    assert fs_local.cat_file(local_path) == b"from-fs"

    mem_url = "opendal:///reports/note.txt"
    with fsspec.open(mem_url, "wb", scheme="memory") as stream:
        stream.write(b"from-memory")
    with fsspec.open(mem_url, "rb", scheme="memory") as stream:
        assert stream.read() == b"from-memory"

    fs_mem = fsspec.filesystem("opendal", scheme="memory")
    assert fs_mem is not fs_local
    assert fs_local.cat_file(local_path) == b"from-fs"
    assert fs_local.glob("opendal:///reports/*.txt") == ["reports/note.txt"]


def test_gdrive_root_relative_urls_and_credentials():
    url = "gdrive:///Reports/summary.csv"
    with override_protocols("gdrive"):
        fs, path = url_to_fs(
            url, access_token="example", root="/team", default_block_size=4096
        )
        assert isinstance(fs, GDriveFileSystem)
        assert path == "/Reports/summary.csv"
        assert fs.unstrip_protocol(path) == url
        with fs.open(path, size=0) as stream:
            assert stream.blocksize == 4096

    with pytest.raises(ValueError, match="root_file_id"):
        GDriveFileSystem(root_file_id="folder-id", access_token="example")
    with pytest.raises(ValueError, match="access_token"):
        GDriveFileSystem(token="browser")


def test_alluxio_proxy_paths_and_worker_options():
    url = "alluxio:///reports/summary.csv"
    with override_protocols("alluxio"):
        fs, path = url_to_fs(
            url,
            endpoint="http://localhost:39999",
            root="/team",
            default_block_size=4096,
        )
        assert isinstance(fs, AlluxioFileSystem)
        assert path == "/reports/summary.csv"
        assert fs.unstrip_protocol(path) == url
        with fs.open(path, size=0) as stream:
            assert stream.blocksize == 4096

    with pytest.raises(ValueError, match="REST proxy endpoint"):
        AlluxioFileSystem(worker_hosts="worker:29999")


def test_oss_override_and_scope_routing():
    with override_protocols("oss"):
        fs, path = url_to_fs(
            "oss://my-bucket/reports/summary.csv",
            endpoint_url="https://oss-cn-hangzhou.aliyuncs.com",
            anon=True,
        )
        assert isinstance(fs, OSSFileSystem)
        assert fs.unstrip_protocol(path) == "oss://my-bucket/reports/summary.csv"

    pinned = OSSFileSystem(
        bucket="my-bucket",
        endpoint_url="https://oss-cn-hangzhou.aliyuncs.com",
        anon=True,
    )
    with pytest.raises(BucketScopeError, match="other-bucket"):
        pinned.open("oss://other-bucket/key", "rb")

    with pytest.raises(ValueError, match="Conflicting values"):
        OSSFileSystem(key="a", access_key_id="b")


def test_webdav_override_and_roundtrip(webdav_fs):
    options = {
        "base_url": webdav_fs.storage_options["endpoint"],
        "root": webdav_fs.storage_options["root"],
        "disable_depth_infinity": True,
        "default_block_size": 4096,
    }
    with override_protocols("webdav"):
        url = "webdav:///reports/summary.txt"
        fs, path = url_to_fs(url, **options)
        assert isinstance(fs, WebDAVFileSystem)
        assert fs.unstrip_protocol(path) == url
        with fsspec.open(url, "wb", **options) as stream:
            assert stream.blocksize == 4096
            stream.write(b"hello webdav")
        assert fs.cat_file(path) == b"hello webdav"
        assert fs.ls("/reports", detail=False) == ["/reports/summary.txt"]


@pytest.mark.parametrize(
    ("service", "proto", "adapter", "extra"),
    [
        (
            "cos",
            "cos",
            COSFileSystem,
            {"endpoint_url": "https://cos.ap-guangzhou.myqcloud.com"},
        ),
        (
            "obs",
            "obs",
            OBSFileSystem,
            {"endpoint_url": "https://obs.cn-north-4.myhuaweicloud.com", "anon": True},
        ),
        (
            "tos",
            "tos",
            TOSFileSystem,
            {
                "endpoint_url": "https://tos-cn-beijing.volces.com",
                "region": "cn-beijing",
                "anon": True,
            },
        ),
        (
            "tos",
            "tosfs",
            TOSFileSystem,
            {
                "endpoint_url": "https://tos-cn-beijing.volces.com",
                "region": "cn-beijing",
                "anon": True,
            },
        ),
        (
            "swift",
            "swift",
            SwiftFileSystem,
            {"endpoint_url": "https://swift.example.org/v1/AUTH_test", "token": "test"},
        ),
    ],
)
def test_cloud_bucket_adapters_override_and_scope(service, proto, adapter, extra):
    with override_protocols(service):
        fs, path = url_to_fs(f"{proto}://my-bucket/reports/data.parquet", **extra)
        assert isinstance(fs, adapter)
        assert path == "my-bucket/reports/data.parquet"

    pinned = adapter(
        **{adapter.authority_option: "my-bucket"},
        default_block_size=4096,
        **extra,
    )
    with pinned.open(f"{proto}://my-bucket/key", "rb", size=0) as stream:
        assert stream.blocksize == 4096
    with pytest.raises(BucketScopeError, match="other-bucket"):
        pinned.open(f"{proto}://other-bucket/key", "rb")


def test_huggingface_override_and_repo_routing():
    with override_protocols("hf"):
        fs, path = url_to_fs("hf://datasets/org/my-ds@v1/data/train.parquet")
        assert isinstance(fs, HuggingFaceFileSystem)
        assert path == "datasets/org/my-ds@v1/data/train.parquet"
        assert (
            fs.unstrip_protocol(path) == "hf://datasets/org/my-ds@v1/data/train.parquet"
        )

        model_fs, model_path = url_to_fs("hf://org/my-model/config.json")
        assert model_fs.unstrip_protocol(model_path) == "hf://org/my-model/config.json"

    with pytest.raises(UnsupportedOperationError, match="repository-scoped"):
        HuggingFaceFileSystem().ls("datasets")

    pinned = HuggingFaceFileSystem(repo_id="org/my-ds", repo_type="dataset")
    assert (
        pinned.unstrip_protocol("data/train.parquet")
        == "hf://datasets/org/my-ds/data/train.parquet"
    )
    with pytest.raises(BucketScopeError, match="other/ds"):
        pinned.open("hf://datasets/other/ds/file.txt", "rb")
    with pytest.raises(BucketScopeError, match="model"):
        pinned.open("hf://org/my-ds/file.txt", "rb")


def test_dropbox_override_and_option_translation():
    with pytest.raises(ValueError, match="Conflicting values"):
        DropboxFileSystem(token="a", access_token="b")
    with pytest.raises(ValueError, match="client object"):
        DropboxFileSystem(client=object())

    with override_protocols("dropbox"):
        url = "dropbox:///Documents/report.pdf"
        fs, path = url_to_fs(url, token="token", default_block_size=4096)
        assert isinstance(fs, DropboxFileSystem)
        assert path == "/Documents/report.pdf"
        assert fs.unstrip_protocol(path) == url
        with fs.open(path, "rb", size=0) as stream:
            assert stream.blocksize == 4096

    with pytest.raises(ValueError, match="refresh_token"):
        DropboxFileSystem(access_token="a", refresh_token="b")
    assert (
        DropboxFileSystem(
            refresh_token="refresh", client_id="id", client_secret="secret"
        ).unstrip_protocol("/Documents/report.pdf")
        == "dropbox:///Documents/report.pdf"
    )


def test_ipfs_override_and_content_addressed_routing(monkeypatch):
    monkeypatch.delenv("IPFS_GATEWAY", raising=False)
    cid = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
    gateway = "https://ipfs.io"
    with override_protocols("ipfs", "ipns"):
        fs, path = url_to_fs(f"ipfs://{cid}/reports/summary.csv", gateway_addr=gateway)
        assert isinstance(fs, IPFSFileSystem)
        assert path == f"/ipfs/{cid}/reports/summary.csv"
        assert fs.unstrip_protocol(path) == f"ipfs://{cid}/reports/summary.csv"

        od_fs, od_path = url_to_fs(f"opendal+ipfs://{cid}/readme.md", endpoint=gateway)
        assert od_fs.unstrip_protocol(od_path) == f"opendal+ipfs://{cid}/readme.md"

        ns_fs, ns_path = url_to_fs(
            "ipns://en.wikipedia-on-ipfs.org/wiki", endpoint=gateway
        )
        assert (
            ns_fs.unstrip_protocol(str(ns_path))
            == "ipns://en.wikipedia-on-ipfs.org/wiki"
        )

    pinned = IPFSFileSystem(root=f"/ipfs/{cid}", endpoint=gateway)
    assert pinned.unstrip_protocol("reports/summary.csv") == (
        f"ipfs://{cid}/reports/summary.csv"
    )
    assert pinned.unstrip_protocol(f"/ipfs/{cid}/reports/summary.csv") == (
        f"ipfs://{cid}/reports/summary.csv"
    )
    with pytest.raises(BucketScopeError, match="other-cid"):
        pinned.open("opendal+ipfs://other-cid/key", "rb")
    with pytest.raises(BucketScopeError, match="/ipns/"):
        pinned.open("ipns://example.org/key", "rb")

    with pytest.raises(UnsupportedOperationError, match="content-addressed"):
        IPFSFileSystem(endpoint=gateway).ls("/")
    with pytest.raises(ValueError, match="start with /ipfs/ or /ipns/"):
        IPFSFileSystem(root="/ipfs", endpoint=gateway)
    with pytest.raises(ValueError, match="IPFS_GATEWAY"):
        IPFSFileSystem(root=f"/ipfs/{cid}")


def test_gateway_reads_preserve_content_namespace(tmp_path):
    cid = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
    for namespace, name in (("ipfs", cid), ("ipns", "example.org")):
        directory = tmp_path / namespace / name
        directory.mkdir(parents=True)
        (directory / "note").write_bytes(namespace.encode())

    handler = partial(SimpleHTTPRequestHandler, directory=str(tmp_path))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as gateway:
        thread = Thread(target=gateway.serve_forever)
        thread.start()
        try:
            endpoint = f"http://127.0.0.1:{gateway.server_port}"
            with override_protocols("ipfs"):
                for url, expected in (
                    (f"opendal+ipfs://{cid}/note", b"ipfs"),
                    ("ipns://example.org/note", b"ipns"),
                ):
                    fs, path = url_to_fs(url, endpoint=endpoint, retries=0)
                    assert fs.cat_file(str(path)) == expected
        finally:
            gateway.shutdown()
            thread.join()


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


def test_pinned_repeated_authority(cloud_service, tmp_path):
    fs = cloud_service.pinned_fs
    scope = cloud_service.primary
    directory = f"{scope}/{scope}"
    source = f"{directory}/source.txt"
    copied = f"{directory}/copied.txt"
    moved = f"{directory}/moved.txt"

    with fs.open(fs.unstrip_protocol(source), "wb") as source_file:
        source_file.write(b"content")
    with fs.open(source, "rb") as source_file:
        assert source_file.read() == b"content"

    download = tmp_path / "source.txt"
    fs.get_file(source, download)
    fs.cp_file(source, copied)
    fs.mv(copied, moved)

    assert download.read_bytes() == b"content"
    assert fs.cat_file(moved) == b"content"
    assert not fs.exists("source.txt")
    assert fs.info(moved)["name"] == moved
    assert set(fs.ls(directory, detail=False)) == {source, moved}
    assert set(fs.glob(f"{directory}/*.txt")) == {source, moved}
    assert set(fs.glob("*/*.txt")) == {source, moved}
    fs.pipe_file("bare-key", b"bare")
    assert fs.cat_file(f"{scope}/bare-key") == b"bare"


def test_unpinned_multi_scope(cloud_service):
    primary = cloud_service.primary
    secondary = cloud_service.secondary
    proto = cloud_service.native_protocol
    options = cloud_service.options
    adapter = get_service(cloud_service.service)

    with override_protocols(cloud_service.service):
        urls = [f"{proto}://{primary}/a", f"{proto}://{secondary}/b"]
        fs, path = url_to_fs(urls[0], **options)
        assert isinstance(fs, adapter)
        assert fs.unstrip_protocol(path) == urls[0]
        with fsspec.open(urls[0], "wb", **options) as file:
            assert file.blocksize == 4096
            file.write(b"one")
        with fs.open(urls[1], "wb") as file:
            file.write(b"two")

        with fsspec.open_files(urls, **options) as files:
            assert [file.read() for file in files] == [b"one", b"two"]

        assert fs.ls(primary, detail=False) == [f"{primary}/a"]
        assert fs.ls(secondary, detail=False) == [f"{secondary}/b"]
        fs.cp_file(urls[0], f"{secondary}/copy")
        fs.mv(f"{secondary}/copy", f"{primary}/moved")
        assert fs.cat_file(f"{primary}/moved") == b"one"
        assert not fs.exists(f"{secondary}/copy")
        assert set(fs.ls(primary, detail=False)) == {
            f"{primary}/a",
            f"{primary}/moved",
        }
        assert fs.ls(secondary, detail=False) == [f"{secondary}/b"]


@pytest.mark.asyncio
async def test_unpinned_async_open(cloud_service):
    adapter = get_service(cloud_service.service)
    proto = cloud_service.native_protocol
    fs = adapter(**cloud_service.options, asynchronous=True)

    first = await fs.open_async(f"{proto}://{cloud_service.primary}/key", "wb")
    second = await fs.open_async(f"{proto}://{cloud_service.secondary}/key", "wb")
    async with first, second:
        await first.write(b"one")
        await second.write(b"two")

    for scope, data in [
        (cloud_service.primary, b"one"),
        (cloud_service.secondary, b"two"),
    ]:
        async with await fs.open_async(f"{proto}://{scope}/key") as file:
            assert await file.read() == data


def test_dynamic_registered_services_pickle_roundtrip(tmp_path):
    fs_cls = register_service("fs")
    fs = fs_cls(root=str(tmp_path))
    fs.pipe_file("hello.txt", b"pickled")

    restored = pickle.loads(pickle.dumps(fs))  # noqa: S301
    assert isinstance(restored, fs_cls)
    assert restored.cat_file("hello.txt") == b"pickled"

    alias_cls = register_service("s3", protocol="pickled-s3")
    alias = alias_cls(bucket="home", region="us-east-1")
    restored_alias = pickle.loads(pickle.dumps(alias))  # noqa: S301
    assert isinstance(restored_alias, S3FileSystem)
    assert restored_alias.unstrip_protocol("k") == "pickled-s3://home/k"

    dynamic_cls = register_service("dashmap")
    dynamic = dynamic_cls()
    restored_dynamic = pickle.loads(pickle.dumps(dynamic))  # noqa: S301
    assert isinstance(restored_dynamic, dynamic_cls)


def test_overlapping_overrides_restore_out_of_order():
    original = get_filesystem_class("s3")
    outer = override_protocols()
    inner = override_protocols("s3")
    try:
        outer.restore()
        assert get_filesystem_class("s3") is S3FileSystem
        inner.restore()
        assert get_filesystem_class("s3") is original
    finally:
        inner.restore()
        outer.restore()


def test_pinned_scope_enforced_in_find_get_and_put(tmp_path):
    fs = S3FileSystem(bucket="home", region="us-east-1")
    with pytest.raises(BucketScopeError, match="other"):
        fs.find("s3://other/k")
    with pytest.raises(BucketScopeError, match="other"):
        fs.get_file("s3://other/k", str(tmp_path))
    with pytest.raises(BucketScopeError, match="other"):
        fs.put_file(str(tmp_path), "s3://other/k")


def test_boolean_alias_and_client_kwargs_conflicts():
    with pytest.raises(ValueError, match="Conflicting values"):
        S3FileSystem(anon=True, skip_signature="false")
    with pytest.raises(ValueError, match="Conflicting values"):
        S3FileSystem(requester_pays=True, enable_request_payer="false")
    with pytest.raises(ValueError, match="Conflicting values"):
        GCSFileSystem(token="anon", skip_signature="false")
    with pytest.raises(ValueError, match="Conflicting values"):
        AzBlobFileSystem(anon=True, skip_signature="false")
    with pytest.raises(ValueError, match="mapping with string keys"):
        S3FileSystem(client_kwargs=[])
    with pytest.raises(ValueError, match="mapping with string keys"):
        S3FileSystem(client_kwargs={1: "bad"})


def test_huggingface_slash_revision_and_ipfs_custom_protocol():
    pinned_hf = HuggingFaceFileSystem(repo_id="org/repo", revision="branch/with/slash")
    url = pinned_hf.unstrip_protocol("file.txt")
    assert url == "hf://org/repo@branch%2Fwith%2Fslash/file.txt"
    assert pinned_hf.unstrip_protocol(url) == url

    pr_fs, pr_path = url_to_fs("opendal+huggingface://org/repo@refs/pr/42/README.md")
    assert pr_fs.unstrip_protocol(pr_path) == (
        "opendal+huggingface://org/repo@refs/pr/42/README.md"
    )

    register_service("ipfs", protocol="custom-ipfs")
    cid = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
    fs, path = url_to_fs(f"custom-ipfs://{cid}/file", endpoint="https://ipfs.io")
    assert fs.unstrip_protocol(path) == f"custom-ipfs://{cid}/file"

    pinned_ipfs = IPFSFileSystem(root=f"/ipfs/{cid}", endpoint="https://ipfs.io")
    with pytest.raises(BucketScopeError):
        pinned_ipfs.unstrip_protocol("ipns://")


def test_routed_operator_access_foreign_schemes_and_shared_block_size():
    unpinned = S3FileSystem(region="us-east-1")
    with pytest.raises(UnsupportedOperationError, match="routes paths dynamically"):
        _ = unpinned.operator
    with pytest.raises(UnsupportedOperationError, match="routes paths dynamically"):
        _ = unpinned.async_fs
    with pytest.raises(BucketScopeError, match="https"):
        unpinned.open("https://someone/file", "rb")

    pinned_hf = HuggingFaceFileSystem(repo_id="org/repo")
    with pytest.raises(BucketScopeError, match="Incomplete"):
        pinned_hf.open("hf://org", "rb")

    gcs = GCSFileSystem(bucket="b", token="anon", default_block_size=4096)
    with gcs.open("b/k", "rb", size=0) as stream:
        assert stream.blocksize == 4096

    with override_protocols("s3"), pytest.raises(ValueError, match="active override"):
        register_service("memory", protocol="s3", clobber=True)


def test_builtin_local_memory_and_http_services(tmp_path):
    # Bare override_protocols() leaves local file:// and memory:// untouched.
    orig_file = get_filesystem_class("file")
    orig_memory = get_filesystem_class("memory")
    with override_protocols():
        assert get_filesystem_class("file") is orig_file
        assert get_filesystem_class("memory") is orig_memory
        assert get_filesystem_class("http") is HTTPFileSystem
        assert get_filesystem_class("https") is HTTPFileSystem
        assert get_filesystem_class("azure") is AzBlobFileSystem

    # Built-in opendal+fs and explicit file:// override.
    sample = tmp_path / "sample.txt"
    sample.write_bytes(b"from-disk")
    with fsspec.open(f"opendal+fs://{sample}", "rb") as stream:
        assert stream.read() == b"from-disk"
    jailed = LocalFileSystem(root=str(tmp_path), skip_instance_cache=True)
    assert jailed.cat_file("sample.txt") == b"from-disk"
    with override_protocols("file"):
        assert get_filesystem_class("file") is LocalFileSystem
    assert get_filesystem_class("file") is orig_file

    # Built-in opendal+memory and explicit memory:// override.
    mem = fsspec.filesystem("opendal+memory", skip_instance_cache=True)
    mem.pipe_file("/hello.txt", b"in-ram")
    assert mem.cat_file("/hello.txt") == b"in-ram"
    with override_protocols("memory"):
        assert get_filesystem_class("memory") is OpendalMemoryFileSystem
    assert get_filesystem_class("memory") is orig_memory

    # Built-in HTTP/HTTPS against a live local HTTP server.
    sub = tmp_path / "sub"
    sub.mkdir()
    (sub / "data.bin").write_bytes(b"0123456789abcdefghij")

    class RangeHandler(SimpleHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

        def do_GET(self) -> None:
            range_header = self.headers.get("Range")
            if not range_header or not range_header.startswith("bytes="):
                super().do_GET()
                return
            file_path = self.translate_path(self.path)
            with open(file_path, "rb") as target:
                payload = target.read()
            start_s, _, end_s = range_header[6:].partition("-")
            lo = int(start_s)
            hi = int(end_s) if end_s else len(payload) - 1
            chunk = payload[lo : hi + 1]
            self.send_response(206)
            self.send_header("Content-Length", str(len(chunk)))
            self.send_header("Content-Range", f"bytes {lo}-{hi}/{len(payload)}")
            self.end_headers()
            self.wfile.write(chunk)

    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), partial(RangeHandler, directory=str(tmp_path))
    )
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"

        # Unpinned dynamic origin routing
        http_fs = HTTPFileSystem(skip_instance_cache=True)
        url = f"{base}/sub/data.bin"
        assert http_fs.cat_file(url) == b"0123456789abcdefghij"
        assert http_fs.cat_file(url, start=5, end=10) == b"56789"
        assert http_fs.info(url)["name"] == url
        with pytest.raises(FileNotFoundError):
            http_fs.cat_file(f"{base}/missing.bin")
        with pytest.raises(UnsupportedOperationError):
            http_fs.cat_file("sub/data.bin")
        with pytest.raises(BucketScopeError, match="s3"):
            http_fs.cat_file("s3://bucket/key")

        with fsspec.open(f"opendal+http://127.0.0.1:{port}/sub/data.bin", "rb") as f:
            assert f.read() == b"0123456789abcdefghij"

        restored = pickle.loads(pickle.dumps(http_fs))  # noqa: S301
        assert restored.cat_file(url) == b"0123456789abcdefghij"

        # Pinned endpoint (including path prefix)
        pinned = HTTPFileSystem(endpoint=f"{base}/sub", skip_instance_cache=True)
        assert pinned.cat_file("data.bin") == b"0123456789abcdefghij"
        assert pinned.cat_file(url) == b"0123456789abcdefghij"
        assert pinned.unstrip_protocol("data.bin") == url
        with pytest.raises(BucketScopeError):
            pinned.cat_file("https://127.0.0.1/sub/data.bin")
        with pytest.raises(BucketScopeError):
            pinned.cat_file(f"{base}/other/data.bin")
        with pytest.raises(BucketScopeError):
            pinned.cat_file("http://example.com/sub/data.bin")

        with override_protocols("http", "https"), fsspec.open(url, "rb") as f:
            assert f.read() == b"0123456789abcdefghij"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
