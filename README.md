# opendalfs

[![PyPI](https://img.shields.io/pypi/v/opendalfs)](https://pypi.org/project/opendalfs/)
[![Tests](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml/badge.svg)](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/fsspec/opendalfs)](https://github.com/fsspec/opendalfs/blob/main/LICENSE)

**`opendalfs` is a unified [fsspec](https://filesystem-spec.readthedocs.io/) backend powered by [Apache OpenDAL](https://opendal.apache.org/).**

Install one lightweight package to give Pandas, DuckDB, Polars, Dask, PyArrow,
Xarray, Zarr, and other fsspec-compatible libraries consistent sync and async
access to cloud object storage, drives, model hubs, and any OpenDAL service —
without installing per-cloud Python SDKs.

**Documentation:** [opendalfs.readthedocs.io](https://opendalfs.readthedocs.io/)

## Installation

`opendalfs` requires Python 3.12 or newer:

```console
pip install opendalfs
```

## Three ways to connect

### 1. Prefixed URLs (recommended, coexists with native fsspec packages)

Built-in `opendal+<service>://` protocols work immediately alongside `s3fs`,
`gcsfs`, `adlfs`, `huggingface_hub`, and other fsspec libraries:

```python
import fsspec

fs, path = fsspec.core.url_to_fs(
    "opendal+s3://my-bucket/reports/summary.csv",
    region="us-east-1",
)
```

### 2. Native protocol overrides (drop-in for existing URLs)

Use `override_protocols(...)` to route standard URLs such as `s3://`, `gs://`,
`abfs://`, or `hf://` through OpenDAL in the current process:

```python
import fsspec

from opendalfs import S3FileSystem, override_protocols

with override_protocols("s3"):
    fs, path = fsspec.core.url_to_fs("s3://my-bucket/reports/summary.csv")
    assert isinstance(fs, S3FileSystem)
```

### 3. Generic `opendal://` or `OpendalFileSystem` (any OpenDAL backend)

Pass `scheme=` and native OpenDAL options to reach **any** backend compiled
into the OpenDAL wheel (such as `memory`, `fs`, `ftp`, or `http`) with zero
extra registration:

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as stream:
    stream.write(b"hello from opendalfs\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as stream:
    assert stream.read() == b"hello from opendalfs\n"
```

You can also construct `OpendalFileSystem("memory")` directly or register a
custom protocol with `register_service(...)`.

## Supported storage families

| Storage family | Built-in services | URL form |
| --- | --- | --- |
| Cloud object storage | S3, GCS, Azure Blob, OSS, COS, OBS, TOS, OpenStack Swift | `opendal+<service>://<bucket-or-container>/<key>` |
| Drives & namespaces | WebDAV, Dropbox, Google Drive, Alluxio | `opendal+<service>:///<path>` |
| Model hub & content-addressed | Hugging Face Hub, IPFS / IPNS | `opendal+huggingface://...`, `opendal+ipfs://<cid>/<path>` |
| Any other OpenDAL service | `memory`, `fs`, `b2`, `ftp`, `http`, etc. | `opendal:///<path>` (`scheme=...`) or `register_service()` |

See [Services and protocols](https://opendalfs.readthedocs.io/en/latest/reference/protocols.html)
and the [Configuration reference](https://opendalfs.readthedocs.io/en/latest/reference/configuration.html)
for the complete protocol matrix, native overrides, and option translations.

## Ecosystem integrations

Tested with **DuckDB**, **Polars**, **Pandas**, **Dask**, **PyArrow**,
**Xarray**, **Zarr**, **Kerchunk**, **Rechunker**, **Hugging Face Datasets**,
**PyTorch Lightning**, **TorchData**, **DVC Objects**, **Airflow**,
**Prefect**, **Intake**, **Universal Pathlib**, and seekable **`zipfile`**
archives. See the [Integrations guide](https://opendalfs.readthedocs.io/en/latest/integrations/index.html)
for runnable examples.

## Community

- Read the [contributing guide](https://github.com/fsspec/opendalfs/blob/main/CONTRIBUTING.md)
  to set up a development environment and submit changes.
- Open an [issue](https://github.com/fsspec/opendalfs/issues/new/choose) for bugs
  and feature requests.
- Use [GitHub Discussions](https://github.com/fsspec/opendalfs/discussions) for
  questions and general discussion.

## License

`opendalfs` is licensed under the
[Apache License 2.0](https://github.com/fsspec/opendalfs/blob/main/LICENSE).
