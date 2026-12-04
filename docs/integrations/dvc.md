<!-- docs-example-group: integration-dvc -->

# DVC

[DVC](https://dvc.org/) uses `fsspec` internally inside `dvc-objects`, but it
does **not** discover third-party `fsspec.specs` entry points or respect
`opendalfs.override_protocols()`:

- `dvc.config_schema.REMOTE_SCHEMAS` validates remote URLs against a fixed list
  of built-in schemes (`s3`, `gs`, `azure`, `oss`, `webdav`, `http`, etc.).
- `dvc_objects.fs.known_implementations` maps each scheme to its corresponding
  `dvc-*` wrapper package (for example `dvc_s3.S3FileSystem`).

To back a DVC repository with `opendalfs`, wrap your `opendalfs` filesystem in a
small `dvc_objects.fs.base.ObjectFileSystem` subclass and register it in
`dvc_objects.fs.known_implementations` under a built-in DVC scheme (such as
`s3`) so DVC's existing remote config schema works unmodified.

## Track, push, pull, and read via `dvc.api`

```python
import shutil
import sys
import types
from pathlib import Path

import dvc.api
from dvc.repo import Repo
from dvc_objects.fs import known_implementations
from dvc_objects.fs.base import ObjectFileSystem

from opendalfs import MemoryFileSystem

storage = MemoryFileSystem(skip_instance_cache=True)


class OpendalDVCFileSystem(ObjectFileSystem):
    protocol = "s3"
    # Use "etag" for backends whose OpenDAL metadata exposes an ETag (S3, GCS,
    # Azure Blob, ...), or "md5" for backends that do not (memory, fs, webdav).
    PARAM_CHECKSUM = "md5"

    def __init__(self, fs=None, **kwargs):
        super().__init__(fs=fs or storage, **kwargs)

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, list):
            return [cls._strip_protocol(item) for item in path]
        return path.removeprefix("s3://")


bridge = types.ModuleType("_opendalfs_dvc_example")
bridge.OpendalDVCFileSystem = OpendalDVCFileSystem
sys.modules[bridge.__name__] = bridge
original = known_implementations["s3"]
known_implementations["s3"] = {"class": f"{bridge.__name__}.OpendalDVCFileSystem"}

try:
    repo_dir = Path("dvc-repo")
    repo_dir.mkdir()
    repo = Repo.init(str(repo_dir), no_scm=True)
    with repo.config.edit() as conf:
        conf["core"]["remote"] = "storage"
        conf["remote"]["storage"] = {"url": "s3://demo-bucket/dvc-cache"}

    data_file = repo_dir / "dataset.txt"
    data_file.write_text("hello from DVC + opendalfs\n")
    repo.add(str(data_file))
    assert repo.push() > 0

    data_file.unlink()
    shutil.rmtree(repo_dir / ".dvc" / "cache")
    repo.pull()
    assert data_file.read_text() == "hello from DVC + opendalfs\n"

    shutil.rmtree(repo_dir / ".dvc" / "cache")
    with dvc.api.open("dataset.txt", repo=str(repo_dir)) as stream:
        assert stream.read() == "hello from DVC + opendalfs\n"
finally:
    known_implementations["s3"] = original
```

## Test coverage

The repository runs end-to-end DVC tests (`init`, `add`, `push`,
`status(cloud=True)`, `fetch`, `pull`, `dvc.api.open`, `DVCFileSystem`,
`import-url`, `get-url`, `gc`, and `ObjectFileSystem.find(..., prefix=True)`)
across OpenDAL backends.

See
[`tests/integration/dvc/test_repo.py`](https://github.com/fsspec/opendalfs/blob/main/tests/integration/dvc/test_repo.py).
