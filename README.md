# opendalfs

[![PyPI](https://img.shields.io/pypi/v/opendalfs)](https://pypi.org/project/opendalfs/)
[![Tests](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml/badge.svg)](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/fsspec/opendalfs)](https://github.com/fsspec/opendalfs/blob/main/LICENSE)

`opendalfs` is an [fsspec](https://filesystem-spec.readthedocs.io/) filesystem
backed by [Apache OpenDAL](https://opendal.apache.org/). It provides a single
sync and async fsspec interface across cloud object storage, drives, model
hubs, and other OpenDAL backends.

**Documentation:** [opendalfs.readthedocs.io](https://opendalfs.readthedocs.io/)

## Install

Requires Python 3.12 or newer:

```console
pip install opendalfs
```

## Usage

Use a prefixed `opendal+<service>://` URL with any fsspec-compatible library:

```python
import fsspec

fs, path = fsspec.core.url_to_fs(
    "opendal+s3://my-bucket/reports/summary.csv",
    region="us-east-1",
)
```

Or pass `scheme=` to the generic `opendal://` protocol to reach any OpenDAL
backend directly (here using OpenDAL's in-memory service):

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as f:
    f.write(b"hello from opendalfs\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as f:
    assert f.read() == b"hello from opendalfs\n"
```

To route native URLs such as `s3://`, `gs://`, or `hf://` through OpenDAL in
the current process, opt in with `override_protocols`:

```python
from opendalfs import override_protocols

with override_protocols("s3"):
    fs, path = fsspec.core.url_to_fs("s3://my-bucket/reports/summary.csv")
```

## Services and integrations

- **Built-in protocols**: S3, GCS, Azure Blob, OSS, COS, OBS, TOS, OpenStack
  Swift, WebDAV, Dropbox, Google Drive, Alluxio, Hugging Face Hub, IPFS/IPNS,
  plus any OpenDAL backend via `opendal://` (`scheme=...`) or
  `register_service()`. See [Services and protocols](https://opendalfs.readthedocs.io/en/latest/reference/protocols.html).
- **Integrations**: Works with DuckDB, Polars, Pandas, Dask, PyArrow, Xarray,
  Zarr, Kerchunk, Airflow, Prefect, Hugging Face Datasets, PyTorch Lightning,
  and other fsspec consumers. See the [Integrations guide](https://opendalfs.readthedocs.io/en/latest/integrations/index.html).

## Community & License

- [Contributing guide](https://github.com/fsspec/opendalfs/blob/main/CONTRIBUTING.md)
- [Issues](https://github.com/fsspec/opendalfs/issues/new/choose) · [Discussions](https://github.com/fsspec/opendalfs/discussions)
- Licensed under the [Apache License 2.0](https://github.com/fsspec/opendalfs/blob/main/LICENSE).
