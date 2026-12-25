# Architecture

`opendalfs` connects two existing abstractions. OpenDAL supplies storage
services and operations. fsspec supplies the filesystem interface used by
Python data libraries.

## The request path

When pandas opens an `opendal+s3` URL, the service adapter selects an operator
for the bucket in the URL.

```text
pandas
  -> fsspec URL resolution
  -> opendalfs service adapter selects an operator by bucket
  -> OpenDAL Python operator
  -> storage service
```

The reverse path returns bytes, metadata, directory entries, or a file-like
object in the shape expected by fsspec.

## How filesystems select operators

An {class}`opendalfs.OpendalFileSystem` configures one OpenDAL operator. Its
paths are relative to that operator's root. A second bucket, container, or
root requires a separate filesystem.

```python
from opendalfs import OpendalFileSystem

incoming = OpendalFileSystem("s3", bucket="incoming", region="us-east-1")
archive = OpendalFileSystem("s3", bucket="archive", region="us-east-1")
```

A {class}`opendalfs.ServiceFileSystem` supplies the backend name. For a
service with a bucket or container authority, the adapter can select the
scope from each path. It creates an OpenDAL operator lazily on the first
operation for each scope and reuses that operator for subsequent operations
in the same scope. Those cached operators share the filesystem's other
configuration, such as its endpoint and credentials.

Passing `bucket=` or `container=` pins the service adapter to a single
scoped operator. Services without an authority also use one operator.
See {doc}`../reference/protocols` for path rules.

fsspec can reuse filesystem instances created with identical arguments. The
cached operators belong to that filesystem instance.

## What the adapter owns

`opendalfs` is responsible for:

- fsspec method shapes and metadata dictionaries
- sync wrappers around async storage operations
- buffered file behavior
- URL protocol registration
- translating URL authorities and paths into operator-relative paths
- adapter settings such as `context`, `layers`, `block_size`, `read_options`, and `write_options`

OpenDAL remains responsible for service clients, credentials, backend-specific
configuration, and the native capability of each service.

## Why integrations work

Most integrations do not know about OpenDAL. They call fsspec with a URL,
filesystem, mapping, or file-like object. Compatibility depends on how closely
the adapter follows those fsspec contracts. The repository therefore tests
real downstream entry points in addition to its own filesystem methods.
