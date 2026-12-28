---
myst:
  html_meta:
    description: >-
      Connect fsspec and Python data libraries to cloud object storage, drives,
      Hugging Face Hub, and any OpenDAL backend with opendalfs.
---

# Connecting to storage

`opendalfs` supports four entry patterns depending on how your application
passes URLs and configuration.

## Prefixed URLs (`opendal+<service>://`)

Built-in `opendal+<service>` protocols are registered automatically on install
and stay separate from native fsspec protocols. Put the bucket, container, or
repository in the URL and pass connection settings as keyword arguments or
`storage_options`:

```python
from fsspec.core import url_to_fs

url = "opendal+s3://my-bucket/reports/summary.csv"
fs, path = url_to_fs(url, region="us-east-1")
assert fs.unstrip_protocol(path) == url
```

An unpinned bucket or container adapter routes each path to its authority so
one filesystem can span multiple buckets with the same credentials. Pass
`bucket=` (or `container=` for Azure Blob and Swift) to pin a single scope and
accept bare keys.

## Native protocol overrides

Use {func}`opendalfs.override_protocols` when existing code expects native URLs
such as `s3://`, `gs://`, `abfs://`, or `hf://`:

```python
from fsspec.core import url_to_fs

from opendalfs import S3FileSystem, override_protocols

with override_protocols("s3"):
    fs, path = url_to_fs("s3://my-bucket/reports/summary.csv", region="us-east-1")
    assert isinstance(fs, S3FileSystem)
    assert fs.unstrip_protocol(path) == "s3://my-bucket/reports/summary.csv"
```

## Generic `opendal://` and direct construction

Pass `scheme=` to `opendal://` — or construct {class}`opendalfs.OpendalFileSystem`
directly — to use any OpenDAL backend with its native options and pinned root:

```python
import fsspec

from opendalfs import OpendalFileSystem

with fsspec.open("opendal:///reports/note.txt", "wb", scheme="memory") as stream:
    stream.write(b"via generic url\n")

with fsspec.open("opendal:///reports/note.txt", "rb", scheme="memory") as stream:
    assert stream.read() == b"via generic url\n"

fs = OpendalFileSystem("memory")
fs.pipe_file("reports/direct.txt", b"via direct constructor\n")
assert fs.cat_file("reports/direct.txt") == b"via direct constructor\n"
```

`opendal://` URLs require `scheme=` in `storage_options` and share one protocol
name. Prefer `opendal+<service>://` (or {func}`opendalfs.register_service` for
other backends) when URLs need to be self-describing or when registering
multiple backends side by side.

## OpenDAL operator URIs (`from_uri`)

Use {func}`opendalfs.from_uri` (or pass a URI directly to
{class}`opendalfs.OpendalFileSystem`) to construct a filesystem from a trusted
OpenDAL unified operator URI carrying service options, `context`, and `layers`:

```python
from opendalfs import from_uri

fs = from_uri("memory:///reports?layers=timeout,retry&layer.timeout.timeout=10s")
fs.pipe_file("note.txt", b"via operator uri\n")
assert fs.cat_file("note.txt") == b"via operator uri\n"
```

Only pass trusted operator URIs to `from_uri()`; object URLs passed to
`fsspec.open()` do not parse query strings into OpenDAL operator configuration.

See {doc}`../reference/protocols` for all built-in protocols and
{doc}`../reference/configuration` for option settings and aliases.
