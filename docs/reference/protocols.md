---
myst:
  html_meta:
    description: >-
      Complete matrix of opendalfs built-in protocols, native fsspec overrides,
      URL forms, and service notes for S3, GCS, Azure Blob, OSS, COS, OBS, TOS,
      Swift, WebDAV, Dropbox, Google Drive, Alluxio, Hugging Face Hub, and IPFS.
---

# Services and protocols

This page is the single reference for installed protocols, opt-in native
overrides, URL routing rules, and service-specific behavior.

## Installed protocols

Installing `opendalfs` registers 14 dedicated `opendal+<service>` protocols
plus the generic `opendal` protocol. All prefixed protocols coexist with native
fsspec packages such as `s3fs`, `gcsfs`, `adlfs`, `ossfs`, `webdav4`, `tosfs`,
`dropboxdrivefs`, `swiftspec`, `huggingface_hub`, and `ipfsspec`.

### Cloud object storage

| Installed protocol | Native override(s) | Authority / pin option | Verification |
| --- | --- | --- | --- |
| `opendal+s3` | `s3`, `s3a` | Bucket (`bucket=`) | Emulated in CI (Silo), Nightly public read |
| `opendal+gcs` | `gs`, `gcs` | Bucket (`bucket=`) | Emulated in CI (fake-gcs-server), Nightly public read |
| `opendal+azblob` | `az`, `abfs`, `abfss` | Container (`container=`) | Emulated in CI (Azurite), Nightly public read |
| `opendal+oss` | `oss` | Bucket (`bucket=`) | Adapter contract + env-gated abstract suite |
| `opendal+cos` | `cos` | Bucket (`bucket=`) | Adapter contract + env-gated abstract suite |
| `opendal+obs` | `obs` | Bucket (`bucket=`) | Adapter contract + env-gated abstract suite |
| `opendal+tos` | `tos`, `tosfs` | Bucket (`bucket=`) | Adapter contract + env-gated abstract suite |
| `opendal+swift` | `swift` | Container (`container=`) | Adapter contract + env-gated abstract suite |

### Drives and namespaces

| Installed protocol | Native override(s) | URL form | Verification |
| --- | --- | --- | --- |
| `opendal+webdav` | `webdav` | `opendal+webdav:///path/to/file` | Emulated in CI (nginx-webdav) |
| `opendal+dropbox` | `dropbox` | `opendal+dropbox:///path/to/file` | Adapter contract |
| `opendal+gdrive` | `gdrive` | `opendal+gdrive:///path/to/file` | Adapter contract |
| `opendal+alluxio` | `alluxio` | `opendal+alluxio:///path/to/file` | Adapter contract |

### Model hub and content-addressed storage

| Installed protocol | Native override(s) | URL form | Verification |
| --- | --- | --- | --- |
| `opendal+huggingface` | `hf` | `opendal+huggingface://[datasets\|spaces\|models/]owner/repo[@rev]/path` | Adapter contract, Nightly public read |
| `opendal+ipfs` | `ipfs`, `ipns` | `opendal+ipfs://<cid>/path` or `ipns://<name>/path` | Local HTTP gateway contract |

### Generic OpenDAL protocol

| Installed protocol | Usage | URL form |
| --- | --- | --- |
| `opendal` | Pass `scheme="<service>"` and native OpenDAL options | `opendal:///path/to/file` |

`opendal://` constructs {class}`opendalfs.OpendalFileSystem` directly with zero
service-specific option translation or bucket routing, letting you reach any
OpenDAL backend without calling `register_service()`.

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as stream:
    stream.write(b"generic opendal\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as stream:
    assert stream.read() == b"generic opendal\n"
```

## Native protocol overrides

{func}`opendalfs.override_protocols` replaces fsspec's native protocol
registrations in the current Python process. Pass a service name (`"s3"`) to
override all of its native aliases, pass a single alias (`"s3a"` or `"gs"`), or
call `override_protocols()` with no arguments to override every built-in
service.

Use a context manager to restore the prior registrations on exit, including
when the block raises an exception:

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

A standalone call applies the override immediately; keep the returned handle to
restore previous registrations later:

```python
override = override_protocols("s3")
try:
    assert get_filesystem_class("s3") is S3FileSystem
finally:
    override.restore()
```

Overrides affect protocol lookup across the process, including other threads.
Existing filesystem objects keep their original implementation.

## Bucket and container paths

For cloud object stores, the first component of a full URL is its bucket or
container authority. OpenDAL operates on the key inside that authority.

| Filesystem configuration | Accepted forms for the same object |
| --- | --- |
| Unpinned (routed) | `opendal+s3://reports/2026/summary.csv` or `reports/2026/summary.csv` |
| Pinned (`bucket="reports"` or `container="reports"`) | The same forms, plus the bare key `2026/summary.csv` |

- An **unpinned** filesystem selects an operator per authority, so one instance
  can access multiple buckets with shared credentials. Account-root operations
  such as `fs.ls("/")` raise {exc}`opendalfs.errors.UnsupportedOperationError`.
- A **pinned** filesystem rejects explicit URLs targeting a different authority
  with {exc}`opendalfs.errors.BucketScopeError`. Listing results include the
  bucket or container prefix in both modes.

## Service-specific notes

Services that follow standard bucket/container routing need no extra rules
beyond {doc}`configuration`. The adapters below have notable behavior:

### Alluxio

Pass the REST proxy `endpoint` (for example, `http://localhost:39999`) and an
optional `root` directory. With `root="/warehouse"`,
`opendal+alluxio:///orders.parquet` selects `/warehouse/orders.parquet`. The
adapter does not implement `alluxiofs` worker discovery or UFS fallback; its
`alluxio` override leaves `alluxiofs://` untouched.

### Dropbox

Pass a short-lived `access_token` (or alias `token`), or `refresh_token` with
`client_id` and `client_secret` for automatic refresh. Set at most one of
`access_token` and `refresh_token`. Passing a `dropbox` SDK `client` object
raises `ValueError` because OpenDAL talks to the Dropbox HTTP API directly.

### Google Drive

Pass an OAuth `access_token`, or `refresh_token` with `client_id` and
`client_secret`. `root` is a folder **path** in My Drive, not a folder or
shared-drive ID. `gdrive-fsspec` auth flows (`token`, `creds`, `auth_kwargs`,
`access`) and ID/drive selectors (`drive`, `drive_id`, `root_file_id`, `spaces`)
raise `ValueError`.

### Hugging Face Hub

URLs use `[datasets|spaces|models/]owner/repo[@rev]/path` (omitting the type
prefix selects a model repository). Pin a single repository by passing
`repo_id="owner/repo"` (and optional `repo_type="dataset"` / `revision=`).
Unpinned repository listing at root raises
{exc}`opendalfs.errors.UnsupportedOperationError`; cross-repository URLs on a
pinned adapter raise {exc}`opendalfs.errors.BucketScopeError`.

### IPFS and IPNS

OpenDAL's `ipfs` service is read-only and requires an HTTP gateway via
`endpoint=`, `gateway_addr=`, or `IPFS_GATEWAY`, plus a `root` starting with
`/ipfs/` or `/ipns/` when pinned.

| Configuration | Accepted forms |
| --- | --- |
| Unpinned | `opendal+ipfs://<cid>/reports/summary.csv` or `<cid>/reports/summary.csv` |
| Pinned (`root="/ipfs/<cid>"`) | Full URL, `/ipfs/<cid>/reports/summary.csv`, or bare key `reports/summary.csv` |
| IPNS | `ipns://en.wikipedia-on-ipfs.org/wiki/index.html` after overriding `ipns` |

Explicit URLs outside a pinned root or in the other namespace raise
{exc}`opendalfs.errors.BucketScopeError`. Bare root listing (`fs.ls("/")`)
raises {exc}`opendalfs.errors.UnsupportedOperationError`.

### OpenStack Swift

Set `endpoint` to the account storage URL (for example,
`https://swift.example.org/v1/AUTH_project`) and pass `token` for authenticated
access. Unlike `swiftspec`'s host-and-account URLs, both
`opendal+swift://reports/daily.csv` and the native `swift://` override use
container-first URLs. Pass `container="reports"` to pin the scope.

To run the upstream fsspec open and pipe contracts against a disposable
writable container, set `OPENDAL_SWIFT_ENDPOINT`, `OPENDAL_SWIFT_CONTAINER`,
and optionally `OPENDAL_SWIFT_TOKEN`, then run
`pytest tests/core/test_fsspec_abstract.py -k TestSwift`.

## Runtime registration

Use {func}`opendalfs.register_service` to register a dedicated
`opendal+<service>` protocol for another OpenDAL backend at runtime:

```python
from opendalfs import register_service

assert register_service("b2").protocol == "opendal+b2"
```

Built-in authority mappings for runtime registration:

| OpenDAL service | OpenDAL authority option |
| --- | --- |
| `aliyun-drive` | `drive_type` |
| `b2`, `upyun` | `bucket` |

Other runtime backends use hostless URLs such as
`opendal+memory:///path/to/file`.

To define an application-specific protocol or custom option translation,
subclass {class}`opendalfs.ServiceFileSystem` and decorate it with
`@register_service`:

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
