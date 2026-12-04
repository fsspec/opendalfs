"""End-to-end DVC repository and remote workflows backed by opendalfs.

DVC validates remote URLs against a closed schema in ``dvc.config_schema`` and
resolves filesystem classes through ``dvc_objects.fs.known_implementations``
rather than ``fsspec.specs`` entry points.  These tests exercise the full DVC
lifecycle (``init``, ``add``, ``push``, ``status``, ``fetch``, ``pull``,
``dvc.api.open`` / ``DVCFileSystem``, ``import-url`` / ``get-url``, ``gc``,
and prefix-filtered ``ObjectFileSystem.find``) through a thin
``ObjectFileSystem`` adapter wrapping ``opendalfs``.
"""

from __future__ import annotations

import shutil
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from dvc_objects.fs import known_implementations
from dvc_objects.fs.base import ObjectFileSystem

dvc_api = pytest.importorskip("dvc.api")
dvc_fs_mod = pytest.importorskip("dvc.fs")
dvc_repo = pytest.importorskip("dvc.repo")


def _register_dvc_s3_bridge(
    monkeypatch, backing_fs, remote_prefix: str, *, checksum_param: str = "md5"
):
    """Route DVC's built-in ``s3://`` remote scheme to ``backing_fs``."""
    base = remote_prefix.rstrip("/")

    class OpendalDVCFileSystem(ObjectFileSystem):
        protocol = "s3"
        PARAM_CHECKSUM = checksum_param

        def __init__(self, fs: Any = None, **kwargs: Any) -> None:
            super().__init__(fs=fs or backing_fs, **kwargs)

        @classmethod
        def _strip_protocol(cls, path):
            if isinstance(path, list):
                return [cls._strip_protocol(item) for item in path]
            stripped = path.removeprefix("s3://")
            if stripped.startswith(f"{base}/") or stripped == base:
                return stripped
            if base.startswith("/") and not stripped.startswith("/"):
                candidate = f"/{stripped}"
                if candidate.startswith(f"{base}/") or candidate == base:
                    return candidate
            return f"{base}/{stripped}" if stripped else base

    module_name = "_opendalfs_dvc_bridge"
    module = types.ModuleType(module_name)
    module.__dict__["OpendalDVCFileSystem"] = OpendalDVCFileSystem
    monkeypatch.setitem(sys.modules, module_name, module)
    monkeypatch.setitem(
        known_implementations,
        "s3",
        {"class": f"{module_name}.OpendalDVCFileSystem"},
    )
    return OpendalDVCFileSystem


def _init_repo_with_remote(repo_dir: Path, remote_url: str) -> Any:
    repo = dvc_repo.Repo.init(str(repo_dir), no_scm=True)
    with repo.config.edit() as conf:
        conf["core"]["remote"] = "storage"
        conf["remote"]["storage"] = {
            "url": remote_url,
            "region": "us-east-1",
            "endpointurl": "http://127.0.0.1:9000",
        }
    return repo


def test_dvc_full_lifecycle_add_push_status_fetch_pull_api_and_gc(
    tmp_path, monkeypatch, opendal_fs, opendal_root
):
    remote_prefix = f"{opendal_root}/dvc-e2e"
    _register_dvc_s3_bridge(monkeypatch, opendal_fs, remote_prefix)

    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    repo = _init_repo_with_remote(repo_dir, "s3://dvc-bucket/cache")

    # 1. Track single file and nested directory with `dvc add`.
    single = repo_dir / "metrics.json"
    single.write_text('{"acc": 0.91}\n')
    dataset = repo_dir / "dataset"
    (dataset / "nested").mkdir(parents=True)
    (dataset / "a.txt").write_text("alpha\n")
    (dataset / "nested" / "b.txt").write_text("beta\n")

    repo.add([str(single), str(dataset)])

    # 2. Push to opendalfs remote and verify idempotent re-push & clean cloud status.
    assert repo.push() > 0
    assert repo.status(cloud=True) == {}
    assert repo.push() == 0

    # 3. Drop local workspace data and cache; verify `fetch` + `pull` restore everything.
    single.unlink()
    shutil.rmtree(dataset)
    shutil.rmtree(repo_dir / ".dvc" / "cache")

    assert repo.fetch() > 0
    assert not single.exists()
    shutil.rmtree(repo_dir / ".dvc" / "cache")

    pulled = repo.pull()
    assert pulled["added"]
    assert single.read_text() == '{"acc": 0.91}\n'
    assert (dataset / "a.txt").read_text() == "alpha\n"
    assert (dataset / "nested" / "b.txt").read_text() == "beta\n"

    # 4. Stream directly from remote via `dvc.api.open` and `DVCFileSystem` without cache.
    shutil.rmtree(repo_dir / ".dvc" / "cache")
    with dvc_api.open("dataset/nested/b.txt", repo=str(repo_dir)) as stream:
        assert stream.read() == "beta\n"

    dvc_fs = dvc_fs_mod.DVCFileSystem(url=str(repo_dir))
    assert dvc_fs.cat_file("metrics.json") == b'{"acc": 0.91}\n'

    # 5. Restore local cache, update tracked file, re-push, and verify cloud GC.
    repo.fetch()
    single.write_text('{"acc": 0.99}\n')
    repo.add(str(single))
    assert repo.status(cloud=True) != {}
    assert repo.push() > 0
    assert repo.status(cloud=True) == {}

    repo.gc(workspace=True, cloud=True)

    # Latest revision still pulls cleanly after cloud GC.
    single.unlink()
    shutil.rmtree(repo_dir / ".dvc" / "cache")
    repo.pull()
    assert single.read_text() == '{"acc": 0.99}\n'


def test_dvc_import_url_get_url_and_prefix_find(
    tmp_path, monkeypatch, opendal_fs, opendal_root
):
    remote_prefix = f"{opendal_root}/dvc-ext"

    # Seed external objects on opendalfs for `import-url` / `get-url` and prefix `find`.
    notes_path = f"{remote_prefix}/ext-bucket/raw/notes.txt"
    opendal_fs.pipe_file(notes_path, b"external-data")
    opendal_fs.pipe_file(f"{remote_prefix}/ext-bucket/odb/ab/c111", b"one")
    opendal_fs.pipe_file(f"{remote_prefix}/ext-bucket/odb/ab/d222", b"two")
    opendal_fs.pipe_file(f"{remote_prefix}/ext-bucket/odb/ac/c333", b"three")

    checksum_param = "etag" if opendal_fs.info(notes_path).get("etag") else "md5"
    dvc_fs_cls = _register_dvc_s3_bridge(
        monkeypatch, opendal_fs, remote_prefix, checksum_param=checksum_param
    )

    # Verify ObjectFileSystem.find(prefix=True) for both single and batched async paths.
    wrapped = dvc_fs_cls()
    single_hits = list(
        wrapped.find(f"{remote_prefix}/ext-bucket/odb/ab/c", prefix=True)
    )
    assert len(single_hits) == 1
    assert single_hits[0].endswith("/ab/c111")

    batch_hits = sorted(
        wrapped.find(
            [
                f"{remote_prefix}/ext-bucket/odb/ab/c",
                f"{remote_prefix}/ext-bucket/odb/ac/c",
            ],
            prefix=True,
        )
    )
    assert len(batch_hits) == 2
    assert batch_hits[0].endswith("/ab/c111")
    assert batch_hits[1].endswith("/ac/c333")

    # Verify `dvc get-url` and `dvc import-url` directly from the opendalfs-backed URL.
    downloaded = tmp_path / "downloaded.txt"
    dvc_repo.Repo.get_url("s3://ext-bucket/raw/notes.txt", out=str(downloaded))
    assert downloaded.read_bytes() == b"external-data"

    repo_dir = tmp_path / "import-repo"
    repo_dir.mkdir()
    repo = _init_repo_with_remote(repo_dir, "s3://ext-bucket/dvc-cache")
    imported = repo_dir / "notes.txt"
    repo.imp_url("s3://ext-bucket/raw/notes.txt", out=str(imported))
    assert imported.read_bytes() == b"external-data"
