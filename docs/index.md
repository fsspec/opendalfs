---
myst:
  html_meta:
    description: >-
      opendalfs is a unified fsspec backend powered by Apache OpenDAL for S3,
      GCS, Azure Blob, Hugging Face Hub, WebDAV, and other storage services.
---

# opendalfs

`opendalfs` is a unified [fsspec](https://filesystem-spec.readthedocs.io/)
backend powered by [Apache OpenDAL](https://opendal.apache.org/). One
lightweight Python package gives DuckDB, Polars, Pandas, Dask, PyArrow, Xarray,
Zarr, and other fsspec libraries consistent sync and async access across cloud
object storage, drives, model hubs, and any OpenDAL service — without
installing per-cloud Python SDKs.

## Install and try it

Install `opendalfs` from PyPI (Python 3.12+):

```console
pip install opendalfs
```

Run a self-contained read/write example using the generic `opendal://` protocol
and OpenDAL's in-memory backend:

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as stream:
    stream.write(b"hello from opendalfs\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as stream:
    assert stream.read() == b"hello from opendalfs\n"
```

Continue with the {doc}`user-guide/quickstart` or jump straight to your storage
or library below.

::::{grid} 1 2 2 2
:gutter: 3

:::{grid-item-card} Quickstart & connecting
:link: user-guide/connecting-to-storage
:link-type: doc

Choose between `opendal+<service>://` URLs, native protocol overrides, and
generic `opendal://` access.
:::

:::{grid-item-card} Services & protocols
:link: reference/protocols
:link-type: doc

Browse all 14 built-in storage adapters, native overrides, URL forms, and
runtime service registration.
:::

:::{grid-item-card} Ecosystem integrations
:link: integrations/index
:link-type: doc

Explore CI-tested examples for DuckDB, Polars, Pandas, Dask, PyArrow, Xarray,
Zarr, Airflow, Prefect, and more.
:::

:::{grid-item-card} Configuration & API
:link: reference/configuration
:link-type: doc

Look up adapter settings, native fsspec option translations, and the Python API
reference.
:::
::::

## Storage families at a glance

| Storage family | Built-in services | URL form |
| --- | --- | --- |
| Cloud object storage | S3, GCS, Azure Blob, OSS, COS, OBS, TOS, OpenStack Swift | `opendal+<service>://<bucket-or-container>/<key>` |
| Drives & namespaces | WebDAV, Dropbox, Google Drive, Alluxio | `opendal+<service>:///<path>` |
| Model hub & content-addressed | Hugging Face Hub, IPFS / IPNS | `opendal+huggingface://...`, `opendal+ipfs://<cid>/<path>` |
| Any other OpenDAL service | `memory`, `fs`, `b2`, `ftp`, `http`, etc. | `opendal:///<path>` (`scheme=...`) or `register_service()` |

See {doc}`reference/protocols` for the complete service matrix and service notes.

## Where opendalfs fits

OpenDAL implements the Rust-backed storage connectors. fsspec defines the
Python filesystem interface used across the data ecosystem. `opendalfs` bridges
the two:

```text
DuckDB, Polars, Pandas, Dask, PyArrow, Xarray, Zarr, ...
                        |
                   fsspec API
                        |
                    opendalfs
                        |
             Apache OpenDAL (Rust)
                        |
   S3, GCS, Azure Blob, Hugging Face, WebDAV, ...
```

OpenDAL remains the source of truth for backend-specific service options. This
site documents the fsspec adapter, URL and routing rules, option translations,
and tested integrations.

```{toctree}
:hidden:
:maxdepth: 2

user-guide/index
concepts/index
integrations/index
reference/index
contributing/index
```
