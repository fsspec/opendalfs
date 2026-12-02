---
myst:
  html_meta:
    description: >-
      Built-in opendalfs protocols, opt-in native fsspec overrides, URL path
      rules, and runtime service registration for OpenDAL backends.
---

# Services and protocols

## Installed protocols

Installing `opendalfs` registers 17 built-in OpenDAL services (dedicated
`opendal+<service>` protocols, plus `opendal+https`) and the generic `opendal`
protocol with fsspec.

| Protocol | Native override(s) | URL scope / path form |
| --- | --- | --- |
| `opendal+s3` | `s3`, `s3a` | `opendal+s3://<bucket>/<key>` (`bucket=`) |
| `opendal+gcs` | `gs`, `gcs` | `opendal+gcs://<bucket>/<key>` (`bucket=`) |
| `opendal+azblob` | `az`, `azure`, `abfs`, `abfss` | `opendal+azblob://<container>/<key>` (`container=`) |
| `opendal+oss` | `oss` | `opendal+oss://<bucket>/<key>` (`bucket=`) |
| `opendal+cos` | `cos` | `opendal+cos://<bucket>/<key>` (`bucket=`) |
| `opendal+obs` | `obs` | `opendal+obs://<bucket>/<key>` (`bucket=`) |
| `opendal+tos` | `tos`, `tosfs` | `opendal+tos://<bucket>/<key>` (`bucket=`) |
| `opendal+swift` | `swift` | `opendal+swift://<container>/<key>` (`container=`) |
| `opendal+webdav` | `webdav` | `opendal+webdav:///<path>` |
| `opendal+dropbox` | `dropbox` | `opendal+dropbox:///<path>` |
| `opendal+gdrive` | `gdrive` | `opendal+gdrive:///<path>` |
| `opendal+alluxio` | `alluxio` | `opendal+alluxio:///<path>` |
| `opendal+huggingface` | `hf` | `opendal+huggingface://[datasets\|spaces\|models/]owner/repo[@rev]/<path>` |
| `opendal+ipfs` | `ipfs`, `ipns` | `opendal+ipfs://<cid>/<path>` or `ipns://<name>/<path>` |
| `opendal+http`, `opendal+https` | `http`, `https` | `opendal+https://<host>/<path>` (`endpoint=` for pinned scope) |
| `opendal+fs` | `file` (explicit opt-in) | `opendal+fs:///<path>` (`root=` defaults to `"/"`) |
| `opendal+memory` | `memory` (explicit opt-in) | `opendal+memory:///<path>` |
| `opendal` | — | `opendal:///<path>` (pass `scheme="<service>"` and native OpenDAL options) |

## Native protocol overrides

{func}`opendalfs.override_protocols` binds native protocols in the current
process. Pass a service name (`"s3"`), an individual alias (`"gs"`), or no
arguments to override all built-in remote protocols (`file` and `memory` are
only overridden when named explicitly).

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

Keep the returned handle when calling `override_protocols(...)` outside a
`with` block and call `.restore()` when done.

## Routing and scope rules

For bucket- and container-routed adapters, the first path segment is the
authority:

- **Unpinned** (default): routes each path to its bucket or container so one
  instance can span multiple scopes. Root-level listings (`fs.ls("/")`) raise
  {exc}`opendalfs.errors.UnsupportedOperationError`.
- **Pinned** (`bucket=` or `container=`): accepts bare keys as well as full
  URLs for that scope, and raises {exc}`opendalfs.errors.BucketScopeError` for
  any URL targeting a different authority.

## Service notes

- **Alluxio**: Connects to an Alluxio REST proxy via `endpoint` (e.g.
  `http://localhost:39999`) with an optional `root`. Native override binds
  `alluxio://` only.
- **Dropbox**: Accepts `access_token` (or alias `token`), or `refresh_token`
  with `client_id` and `client_secret` (set at most one token mode).
- **Google Drive**: Accepts OAuth `access_token`, or `refresh_token` with
  `client_id` and `client_secret`. `root` is a My Drive folder path.
- **Hugging Face Hub**: Defaults to `models` when the repository type prefix is
  omitted. Pin a single repository with `repo_id` (and optional `repo_type` /
  `revision`).
- **IPFS and IPNS**: Read-only over an HTTP gateway configured via `endpoint`,
  `gateway_addr`, or `IPFS_GATEWAY`. Pin a scope with `root="/ipfs/<cid>"` or
  `root="/ipns/<name>"`.
- **OpenStack Swift**: Set `endpoint` to the account storage URL (e.g.
  `https://swift.example.org/v1/AUTH_project`) and pass `token` when required.
  Both `opendal+swift://` and `swift://` use container-first URLs
  (`swift://<container>/<key>`).

## Generic `opendal://` and runtime registration

Pass `scheme=` to `opendal://` to reach any OpenDAL backend with its native
options:

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as stream:
    stream.write(b"generic opendal\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as stream:
    assert stream.read() == b"generic opendal\n"
```

To register a dedicated protocol for another OpenDAL service or a custom
{class}`opendalfs.ServiceFileSystem` subclass at runtime, use
{func}`opendalfs.register_service`:

```python
from opendalfs import ServiceFileSystem, get_service, register_service

assert register_service("b2").protocol == "opendal+b2"


@register_service
class MyFS(ServiceFileSystem):
    service = "memory"
    protocol = "example-memory"


assert get_service("example-memory") is MyFS

fs, path = url_to_fs("example-memory:///notes.txt")
fs.pipe_file(path, b"example")
assert fs.cat_file(path) == b"example"
```
