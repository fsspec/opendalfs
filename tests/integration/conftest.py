import fsspec
import fsspec.config
import pytest

from opendalfs import register_service

_CLOUD_BACKENDS = {"s3", "gcs", "azblob", "webdav"}


@pytest.fixture(params=("memory", "fs", "s3", "gcs", "azblob", "webdav"))
def opendal_backend(request):
    return request.param


@pytest.fixture
def opendal_protocol(opendal_backend):
    if opendal_backend in _CLOUD_BACKENDS:
        return f"opendal+{opendal_backend}"
    return register_service(opendal_backend).protocol


@pytest.fixture
def opendal_storage_options(
    request, opendal_backend, tmp_path, s3_config, gcs_config, azblob_config
):
    if opendal_backend == "memory":
        return {}
    if opendal_backend == "fs":
        storage_root = tmp_path / "storage"
        storage_root.mkdir()
        return {"root": str(storage_root)}
    if opendal_backend == "s3":
        return {
            "endpoint": s3_config.endpoint,
            "region": s3_config.region,
            "access_key_id": s3_config.access_key_id,
            "secret_access_key": s3_config.secret_access_key,
        }
    if opendal_backend == "gcs":
        return {
            "endpoint": gcs_config.endpoint,
            "token": "anon",
        }
    if opendal_backend == "webdav":
        fs = request.getfixturevalue("webdav_fs")
        return {
            "endpoint": fs.storage_options["endpoint"],
            "root": fs.storage_options["root"],
        }
    return {
        "endpoint": azblob_config.endpoint,
        "account_name": azblob_config.account_name,
        "account_key": azblob_config.account_key,
    }


@pytest.fixture
def opendal_fs(
    request,
    opendal_backend,
    opendal_protocol,
    opendal_storage_options,
    monkeypatch,
):
    if opendal_backend in _CLOUD_BACKENDS:
        fs = request.getfixturevalue(f"{opendal_backend}_fs")
    else:
        fs = fsspec.filesystem(opendal_protocol, **opendal_storage_options)

    monkeypatch.setitem(
        fsspec.config.conf,
        opendal_protocol,
        opendal_storage_options,
    )
    return fs


@pytest.fixture
def opendal_root(tmp_path, opendal_fs):
    base_path = f"integration/{tmp_path.name}"
    root = fsspec.core.strip_protocol(opendal_fs.unstrip_protocol(base_path))
    yield root

    if opendal_fs.exists(root):
        opendal_fs.rm(root, recursive=True)


@pytest.fixture
def opendal_url(
    opendal_root,
    opendal_fs,
):
    return opendal_fs.unstrip_protocol(opendal_root)
