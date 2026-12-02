---
myst:
  html_meta:
    description: >-
      Connect Python libraries to S3, GCS, Azure Blob, Hugging Face, and any
      OpenDAL backend using opendal+<service>:// URLs, native overrides, or
      generic opendal://.
---

# Connecting to storage

`opendalfs` gives you three ways to connect depending on whether you want
self-describing URLs, drop-in compatibility with existing native URLs, or raw
access to any OpenDAL backend.

| Entry style | Best for | Scope & option handling |
| --- | --- | --- |
| `opendal+<service>://` | **Default recommendation** — self-describing URLs that coexist with `s3fs`, `gcsfs`, `adlfs`, etc. | Built-in routing (bucket, container, repo, CID) and native fsspec option translations |
| `override_protocols(...)` | Existing code or libraries hardcoded to `s3://`, `gs://`, `abfs://`, `hf://`, etc. | Same built-in adapter behavior on native protocols in the current process |
| `opendal://` (`scheme=...`) or `OpendalFileSystem(scheme, ...)` | Any OpenDAL backend (including services without a built-in adapter) | Thin passthrough to OpenDAL's native options and pinned operator root |

## 1. Prefixed `opendal+<service>://` URLs

Installing `opendalfs` registers 14 built-in `opendal+<service>` protocols with
fsspec across cloud object storage, drives, and content/model hubs. Pass the
bucket, container, or repository in the URL and connection settings as keyword
arguments or `storage_options`:

```python
from fsspec.core import url_to_fs

url = "opendal+s3://my-bucket/reports/summary.csv"
fs, path = url_to_fs(url, region="us-east-1")
assert fs.unstrip_protocol(path) == url
```

For bucket- and container-routed adapters, an unpinned filesystem routes each
path to the authority in that path, so one filesystem instance can access
multiple buckets using the same credentials. Pass `bucket="my-bucket"` (or
`container="my-container"` for Azure Blob and Swift) to pin the adapter to a
single scope and use bare keys.

See {doc}`../reference/protocols` for the complete list of built-in services,
URL forms, and service-specific notes.

## 2. Native protocol overrides

When a library or configuration already uses native URLs such as `s3://` or
`hf://`, wrap the call in {func}`opendalfs.override_protocols` (or call it once
at process startup):

```python
from fsspec.core import url_to_fs

from opendalfs import S3FileSystem, override_protocols

with override_protocols("s3"):
    fs, path = url_to_fs("s3://my-bucket/reports/summary.csv", region="us-east-1")
    assert isinstance(fs, S3FileSystem)
    assert fs.unstrip_protocol(path) == "s3://my-bucket/reports/summary.csv"
```

Exiting the `with` block restores the previous fsspec registration.

## 3. Generic `opendal://` and `OpendalFileSystem`

Use the built-in `opendal://` protocol with `scheme=` — or construct
{class}`opendalfs.OpendalFileSystem` directly — to access **any** backend
compiled into OpenDAL without registering a dedicated protocol first.

```python
import fsspec
import pandas as pd

with fsspec.open("opendal:///data/table.csv", "wb", scheme="memory") as stream:
    stream.write(b"name,value\nalice,1\nbob,2\n")

frame = pd.read_csv(
    "opendal:///data/table.csv",
    storage_options={"scheme": "memory"},
)
assert frame["value"].tolist() == [1, 2]
```

Or pass an explicit filesystem object directly when your application owns the
connection:

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("reports/note.txt", b"direct operator\n")
assert fs.cat_file("reports/note.txt") == b"direct operator\n"
```

Because `opendal://` passes options straight through to OpenDAL, supply the
backend's native scope option (such as `bucket=` for S3 or `root=` for `fs`) in
`storage_options`. Keep in mind that `opendal://` URLs are not self-describing
without `storage_options={"scheme": ...}` and share a single `"opendal"`
protocol name; prefer `opendal+<service>://` or `register_service()` when
passing URLs across libraries or mixing multiple backends in one DuckDB
connection.

## Registering a custom protocol

If you want a dedicated URL scheme for another OpenDAL backend (such as
Backblaze B2), register it once with {func}`opendalfs.register_service`:

```python
from opendalfs import register_service

assert register_service("b2").protocol == "opendal+b2"
```

See {doc}`../reference/protocols` for custom `ServiceFileSystem` subclasses and
{doc}`../reference/configuration` for supported option translations.
