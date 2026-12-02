# Protocol reference

## Installed entry points

fsspec discovers these protocols when `opendalfs` is installed.

| Protocol | OpenDAL service | URL authority |
| --- | --- | --- |
| `opendal+alluxio` | `alluxio` | None (proxy configured through `endpoint`) |
| `opendal+s3` | `s3` | Bucket |
| `opendal+gdrive` | `gdrive` | None (path relative to the configured root) |
| `opendal+gcs` | `gcs` | Bucket |
| `opendal+azblob` | `azblob` | Container |
| `opendal+oss` | `oss` | Bucket |
| `opendal+webdav` | `webdav` | None (endpoint-scoped) |
| `opendal+cos` | `cos` | Bucket |
| `opendal+obs` | `obs` | Bucket |
| `opendal+swift` | `swift` | Container |
| `opendal+tos` | `tos` | Bucket |
| `opendal+dropbox` | `dropbox` | None (account-scoped) |
| `opendal+huggingface` | `huggingface` | Repository (`[datasets\|spaces\|models/]owner/repo[@rev]`) |
| `opendal+ipfs` | `ipfs` | CID or IPNS name |

The prefixed protocols coexist with native registrations such as the
`s3fs` implementation of `s3://`. Installing `ipfsspec` also registers
`ipfs://` and `ipns://`, which {func}`opendalfs.override_protocols` can replace.

Dropbox URLs have no bucket or container: `opendal+dropbox:///Documents/report.pdf`
selects `Documents/report.pdf` relative to the configured Dropbox root.

## Native protocol overrides

{func}`opendalfs.override_protocols` installs OpenDAL adapters for native
URLs in the current Python process.

| Service argument | Native protocols |
| --- | --- |
| `"alluxio"` | `alluxio` |
| `"s3"` | `s3`, `s3a` |
| `"gdrive"` | `gdrive` |
| `"gcs"` | `gs`, `gcs` |
| `"azblob"` | `az`, `abfs`, `abfss` |
| `"oss"` | `oss` |
| `"webdav"` | `webdav` |
| `"cos"` | `cos` |
| `"obs"` | `obs` |
| `"swift"` | `swift` |
| `"tos"` | `tos`, `tosfs` |
| `"dropbox"` | `dropbox` |
| `"huggingface"` | `hf` |
| `"ipfs"` | `ipfs`, `ipns` |

Pass a service name to override all its aliases, or pass an individual alias
such as `"s3a"` or `"gs"` to override only that protocol. Call
`override_protocols()` to override every native protocol in the table.

Use a context manager to restore the prior registrations on exit, including
when the block raises an exception. This example compares the active
implementation with `s3fs` installed.

```python
from fsspec.core import url_to_fs
from fsspec.registry import get_filesystem_class

from opendalfs import S3FileSystem, override_protocols

original = get_filesystem_class("s3")
with override_protocols("s3"):
    fs, path = url_to_fs("s3://my-bucket/reports/summary.csv")
    assert isinstance(fs, S3FileSystem)
    assert get_filesystem_class("s3a") is S3FileSystem

assert get_filesystem_class("s3") is original
```

A standalone call applies the override immediately. Keep the returned object
to restore the previous registrations later.

```python
override = override_protocols("s3")
try:
    assert get_filesystem_class("s3") is S3FileSystem
finally:
    override.restore()
```

Overrides affect protocol lookup across the process, including other threads.
Existing filesystem objects keep their original implementation.

## Runtime registration

Use {func}`opendalfs.register_service` to make another OpenDAL service
available to fsspec in the current process. Register it before passing its
URLs to a library that uses fsspec.

```python
from opendalfs import register_service

assert register_service("b2").protocol == "opendal+b2"
```

The resulting URL takes the form `opendal+b2://my-bucket/path/to/file`.
The registration helper uses the following authority options.

| OpenDAL service | OpenDAL authority option |
| --- | --- |
| `aliyun-drive` | `drive_type` |
| `b2`, `upyun` | `bucket` |

Other runtime backends use hostless URLs such as
`opendal+memory:///path/to/file`.

To define a custom adapter, subclass {class}`opendalfs.ServiceFileSystem`
and set its `service` and `protocol`. Set `authority_option` if the URL
authority maps to an OpenDAL option. Override `prepare_options` to adapt
constructor options before OpenDAL configures the operator.

```python
from opendalfs import ServiceFileSystem, get_service


@register_service
class MyFS(ServiceFileSystem):
    service = "memory"
    protocol = "example-memory"


assert get_service("example-memory") is MyFS

fs, path = url_to_fs("example-memory:///notes.txt")
fs.pipe_file(path, b"example")
assert fs.cat_file(path) == b"example"
```

## IPFS and IPNS paths

OpenDAL's ipfs service is read-only and requires a `root` that starts with
`/ipfs/` or `/ipns/`. The adapter maps the OpenDAL root to the URL authority.

| Filesystem configuration | Accepted forms for the same object |
| --- | --- |
| Unpinned | `opendal+ipfs://bafybeig.../reports/summary.csv` or `bafybeig.../reports/summary.csv` |
| Pinned with `root="/ipfs/bafybeig..."` | The full URL, `/ipfs/bafybeig.../reports/summary.csv`, or the bare key `reports/summary.csv` |
| IPNS | `ipns://en.wikipedia-on-ipfs.org/wiki/index.html` after overriding `ipns` |

An `ipns://` URL selects the IPNS namespace; `opendal+ipfs://` and scheme-less
paths use the IPFS namespace. A pinned filesystem raises
{exc}`opendalfs.errors.BucketScopeError` for a CID or IPNS name outside its
root, or for the other namespace. Reading from the bare account root such as
`fs.ls("/")` raises {exc}`opendalfs.errors.UnsupportedOperationError` because
the service needs a content address.

## Bucket and container paths

For bucket and container stores, the first component of a full URL is its
authority. OpenDAL operates on the key under that authority.

| Filesystem configuration | Accepted forms for the same object |
| --- | --- |
| Bucket-routed (unpinned) | `opendal+s3://reports/2026/summary.csv` or `reports/2026/summary.csv` |
| Pinned with `bucket="reports"` | The same forms, plus the bare key `2026/summary.csv` |

For Azure Blob, use `container=` to pin the adapter. An unpinned filesystem
selects an operator based on each path, so a single filesystem can access
multiple buckets using the same connection settings. Listing a bucket root
such as `reports/` lists objects in that bucket. An unpinned account-root
operation such as `fs.ls("/")` raises
{exc}`opendalfs.errors.UnsupportedOperationError`.

A pinned filesystem accepts full URLs only for its configured authority.
An explicit URL with a different authority raises
{exc}`opendalfs.errors.BucketScopeError`. For a scheme-less path, the adapter
strips the leading component if it matches the configured authority and
otherwise treats the whole path as a key in that scope. Listing results
include the bucket or container prefix in either mode.
