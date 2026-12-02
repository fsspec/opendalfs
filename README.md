# opendalfs

[![PyPI](https://img.shields.io/pypi/v/opendalfs)](https://pypi.org/project/opendalfs/)
[![Tests](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml/badge.svg)](https://github.com/fsspec/opendalfs/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/fsspec/opendalfs)](https://github.com/fsspec/opendalfs/blob/main/LICENSE)

`opendalfs` is a [fsspec](https://filesystem-spec.readthedocs.io/) filesystem
backed by [Apache OpenDAL](https://opendal.apache.org/). It lets Python libraries
that work with fsspec use storage services supported by OpenDAL.

**Documentation:** [opendalfs.readthedocs.io](https://opendalfs.readthedocs.io/)

## Installation

`opendalfs` requires Python 3.12 or newer.

```console
pip install opendalfs
```

## Quick start

The OpenDAL memory service provides a small example that needs no credentials
and writes nothing to disk:

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("hello.txt", b"hello from opendalfs\n")

assert fs.cat_file("hello.txt") == b"hello from opendalfs\n"
```

`OpendalFileSystem` implements the fsspec filesystem interface, including
methods such as `open`, `ls`, `glob`, `info`, and `rm`. Use
`OpendalFileSystem(service, **options)` to connect directly to any OpenDAL
backend.

## Connect to storage

Installing `opendalfs` makes these URLs available to fsspec and libraries
that use it.

```text
opendal+alluxio:///warehouse/orders.parquet
opendal+s3://my-bucket/path/to/file
opendal+gdrive:///Reports/summary.csv
opendal+gcs://my-bucket/path/to/file
opendal+azblob://my-container/path/to/file
opendal+oss://my-bucket/path/to/file
opendal+webdav:///path/to/file
opendal+cos://my-bucket/path/to/file
opendal+obs://my-bucket/path/to/file
opendal+tos://my-bucket/path/to/file
opendal+dropbox:///path/to/file
opendal+swift://my-container/path/to/file
opendal+huggingface://datasets/owner/repo/path/to/file
opendal+ipfs://bafybeig.../path/to/file
```

The prefixed protocols coexist with `s3fs`, `gcsfs`, `adlfs`, `ossfs`,
`webdav4`, `tosfs`, `dropboxdrivefs`, `swiftspec`, `huggingface_hub`, and
`ipfsspec`. The bucket, container, or IPFS CID in each URL selects where the
operation runs.

```python
import fsspec

fs, path = fsspec.core.url_to_fs(
    "opendal+s3://my-bucket/reports/summary.csv",
    region="us-east-1",
)
```

Use `fs.open(path)` to read the object once you have configured access.

### Use OpenDAL for native URLs

To use OpenDAL for `s3://` and `s3a://` URLs in the current process, call
`override_protocols("s3")` at startup. Use a context manager to restore the
previous fsspec registrations when the block exits.

```python
import fsspec

from opendalfs import S3FileSystem, override_protocols

with override_protocols("s3"):
    fs, path = fsspec.core.url_to_fs("s3://my-bucket/reports/summary.csv")
    assert isinstance(fs, S3FileSystem)
```

### Read IPFS and IPNS content

The IPFS adapter is read-only and talks to an IPFS HTTP gateway. Pass the
gateway as `endpoint=` (or `gateway_addr=`, or set `IPFS_GATEWAY`). The URL
authority is a CID, or an IPNS name for `ipns://` URLs.

```python
import fsspec

url = "opendal+ipfs://bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi/README.md"
fs, path = fsspec.core.url_to_fs(url, endpoint="https://ipfs.io")
assert fs.unstrip_protocol(path) == url
```

### Register another service or adapter

Register another OpenDAL backend such as Backblaze B2 with `register_service("b2")`
before opening `opendal+b2://my-bucket/path/to/file`. For an application-specific
protocol, subclass `ServiceFileSystem` and decorate it with `@register_service`.

```python
import fsspec

from opendalfs import ServiceFileSystem, register_service

assert register_service("oss").protocol == "opendal+oss"


@register_service
class AppMemoryFS(ServiceFileSystem):
    service = "memory"
    protocol = "app-memory"


fs = fsspec.filesystem("app-memory")
fs.pipe_file("hello.txt", b"hello\n")
assert fs.cat_file("hello.txt") == b"hello\n"
```

The S3, GCS, and Azure adapters accept native OpenDAL settings and selected
options from the corresponding fsspec libraries. See the [configuration
reference](https://opendalfs.readthedocs.io/en/latest/reference/configuration.html)
for the supported options.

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
