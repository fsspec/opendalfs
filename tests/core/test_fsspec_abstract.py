"""Behavior contracts shared by fsspec and OpenDAL-backed filesystems."""

import posixpath

import pytest
from fsspec.tests.abstract import AbstractFixtures
from fsspec.tests.abstract.copy import AbstractCopyTests
from fsspec.tests.abstract.get import AbstractGetTests
from fsspec.tests.abstract.open import AbstractOpenTests
from fsspec.tests.abstract.pipe import AbstractPipeTests
from fsspec.tests.abstract.put import AbstractPutTests

from opendalfs import OpendalFileSystem


class _OpendalFixtures(AbstractFixtures):
    """Shared fixtures for fsspec contracts backed by OpenDAL."""

    @pytest.fixture
    def fs_join(self):
        return posixpath.join

    @pytest.fixture
    def fs_path(self):
        return "contract"


class _MemoryFixtures(_OpendalFixtures):
    """Configure the OpenDAL memory backend for acceptance tests."""

    @pytest.fixture
    def fs(self):
        return OpendalFileSystem(
            scheme="memory",
            asynchronous=False,
            skip_instance_cache=True,
        )


class _S3Fixtures(_OpendalFixtures):
    """Configure the OpenDAL S3 backend against Silo for acceptance tests."""

    @pytest.fixture
    def fs_path(self, s3_config):
        return f"{s3_config.bucket}/contract"

    @pytest.fixture
    def fs(self, s3_fs):
        return s3_fs


class _GCSFixtures(_OpendalFixtures):
    """Configure the OpenDAL GCS backend against fake-gcs-server for acceptance tests."""

    @pytest.fixture
    def fs_path(self, gcs_config):
        return f"{gcs_config.bucket}/contract"

    @pytest.fixture
    def fs(self, gcs_fs):
        return gcs_fs


class _AzBlobFixtures(_OpendalFixtures):
    """Configure the OpenDAL Azure Blob backend against Azurite for acceptance tests."""

    @pytest.fixture
    def fs_path(self, azblob_config):
        return f"{azblob_config.container}/contract"

    @pytest.fixture
    def fs(self, azblob_fs):
        return azblob_fs


class _OSSFixtures(_OpendalFixtures):
    """Configure the OpenDAL OSS backend when cloud credentials are provided."""

    @pytest.fixture
    def fs_path(self, oss_fs):
        _, prefix = oss_fs
        return f"{prefix}/contract"

    @pytest.fixture
    def fs(self, oss_fs):
        fs, _ = oss_fs
        return fs


class _WebDAVFixtures(_OpendalFixtures):
    """Configure the OpenDAL WebDAV backend against Apache mod_dav for acceptance tests."""

    @pytest.fixture
    def fs_path(self):
        return "/contract"

    @pytest.fixture
    def fs(self, webdav_fs):
        return webdav_fs


class _COSFixtures(_OpendalFixtures):
    """Configure the OpenDAL COS backend when cloud credentials are provided."""

    @pytest.fixture
    def fs_path(self, cos_fs):
        _, prefix = cos_fs
        return f"{prefix}/contract"

    @pytest.fixture
    def fs(self, cos_fs):
        fs, _ = cos_fs
        return fs


class _OBSFixtures(_OpendalFixtures):
    """Configure the OpenDAL OBS backend when cloud credentials are provided."""

    @pytest.fixture
    def fs_path(self, obs_fs):
        _, prefix = obs_fs
        return f"{prefix}/contract"

    @pytest.fixture
    def fs(self, obs_fs):
        fs, _ = obs_fs
        return fs


class _TOSFixtures(_OpendalFixtures):
    """Configure the OpenDAL TOS backend when cloud credentials are provided."""

    @pytest.fixture
    def fs_path(self, tos_fs):
        _, prefix = tos_fs
        return f"{prefix}/contract"

    @pytest.fixture
    def fs(self, tos_fs):
        fs, _ = tos_fs
        return fs


class TestMemoryCopy(AbstractCopyTests, _MemoryFixtures):
    pass


class TestMemoryGet(AbstractGetTests, _MemoryFixtures):
    pass


class TestMemoryPut(AbstractPutTests, _MemoryFixtures):
    pass


class TestMemoryPipe(AbstractPipeTests, _MemoryFixtures):
    pass


class TestMemoryOpen(AbstractOpenTests, _MemoryFixtures):
    pass


class TestS3Copy(AbstractCopyTests, _S3Fixtures):
    pass


class TestS3Get(AbstractGetTests, _S3Fixtures):
    pass


class TestS3Put(AbstractPutTests, _S3Fixtures):
    pass


class TestS3Pipe(AbstractPipeTests, _S3Fixtures):
    pass


class TestS3Open(AbstractOpenTests, _S3Fixtures):
    pass


class TestGCSCopy(AbstractCopyTests, _GCSFixtures):
    pass


class TestGCSGet(AbstractGetTests, _GCSFixtures):
    pass


class TestGCSPut(AbstractPutTests, _GCSFixtures):
    pass


class TestGCSPipe(AbstractPipeTests, _GCSFixtures):
    pass


class TestGCSOpen(AbstractOpenTests, _GCSFixtures):
    pass


class TestAzBlobCopy(AbstractCopyTests, _AzBlobFixtures):
    pass


class TestAzBlobGet(AbstractGetTests, _AzBlobFixtures):
    pass


class TestAzBlobPut(AbstractPutTests, _AzBlobFixtures):
    pass


class TestAzBlobPipe(AbstractPipeTests, _AzBlobFixtures):
    pass


class TestAzBlobOpen(AbstractOpenTests, _AzBlobFixtures):
    pass


class TestOSSCopy(AbstractCopyTests, _OSSFixtures):
    pass


class TestOSSGet(AbstractGetTests, _OSSFixtures):
    pass


class TestOSSPut(AbstractPutTests, _OSSFixtures):
    pass


class TestOSSPipe(AbstractPipeTests, _OSSFixtures):
    pass


class TestOSSOpen(AbstractOpenTests, _OSSFixtures):
    pass


class TestWebDAVCopy(AbstractCopyTests, _WebDAVFixtures):
    pass


class TestWebDAVGet(AbstractGetTests, _WebDAVFixtures):
    pass


class TestWebDAVPut(AbstractPutTests, _WebDAVFixtures):
    pass


class TestWebDAVPipe(AbstractPipeTests, _WebDAVFixtures):
    pass


class TestWebDAVOpen(AbstractOpenTests, _WebDAVFixtures):
    pass


class TestCOSCopy(AbstractCopyTests, _COSFixtures):
    pass


class TestCOSGet(AbstractGetTests, _COSFixtures):
    pass


class TestCOSPut(AbstractPutTests, _COSFixtures):
    pass


class TestCOSPipe(AbstractPipeTests, _COSFixtures):
    pass


class TestCOSOpen(AbstractOpenTests, _COSFixtures):
    pass


class TestOBSCopy(AbstractCopyTests, _OBSFixtures):
    pass


class TestOBSGet(AbstractGetTests, _OBSFixtures):
    pass


class TestOBSPut(AbstractPutTests, _OBSFixtures):
    pass


class TestOBSPipe(AbstractPipeTests, _OBSFixtures):
    pass


class TestOBSOpen(AbstractOpenTests, _OBSFixtures):
    pass


class TestTOSCopy(AbstractCopyTests, _TOSFixtures):
    pass


class TestTOSGet(AbstractGetTests, _TOSFixtures):
    pass


class TestTOSPut(AbstractPutTests, _TOSFixtures):
    pass


class TestTOSPipe(AbstractPipeTests, _TOSFixtures):
    pass


class TestTOSOpen(AbstractOpenTests, _TOSFixtures):
    pass


def test_empty_directory_behavior(any_fs):
    any_fs.makedirs("empty/nested")

    assert any_fs.isdir("empty")
    assert any_fs.isdir("empty/nested")
    assert any_fs.ls("empty/nested") == []

    any_fs.touch("empty/file")
    with pytest.raises(OSError, match="Directory not empty"):
        any_fs.rmdir("empty")
    assert any_fs.isfile("empty/file")


def test_makedirs_rejects_existing_file(any_fs):
    any_fs.pipe_file("already-a-file", b"data")

    with pytest.raises(FileExistsError):
        any_fs.makedirs("already-a-file", exist_ok=True)


def test_change_tokens_reflect_same_size_overwrite_after_listing(cloud_service):
    fs = cloud_service.pinned_fs
    fs.pipe_file("cached", b"old")
    fs.ls("")
    old_checksum = fs.checksum("cached")
    old_ukey = fs.ukey("cached")

    fs.pipe_file("cached", b"new")

    assert fs.cat_file("cached") == b"new"
    assert fs.checksum("cached") != old_checksum
    assert fs.ukey("cached") != old_ukey


def test_checksum_is_available_without_backend_etag(memory_fs):
    memory_fs.pipe_file("data", b"content")

    assert memory_fs.checksum("data") == memory_fs.checksum("data")


def test_recursive_copy_preserves_empty_directories(any_fs):
    any_fs.makedirs("source/empty")

    any_fs.copy("source", "target", recursive=True)

    assert any_fs.isdir("target/empty")


class TestSwift(AbstractOpenTests, AbstractPipeTests, _OpendalFixtures):
    """Read and write objects in an explicitly configured Swift container."""

    @pytest.fixture
    def fs_path(self, swift_fs):
        return swift_fs[1]

    @pytest.fixture
    def fs(self, swift_fs):
        return swift_fs[0]
