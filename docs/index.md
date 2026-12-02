---
myst:
  html_meta:
    description: >-
      opendalfs is an fsspec filesystem backed by Apache OpenDAL for S3, GCS,
      Azure Blob, Hugging Face Hub, WebDAV, and other storage services.
---

# opendalfs

`opendalfs` is an [fsspec](https://filesystem-spec.readthedocs.io/) filesystem
backed by [Apache OpenDAL](https://opendal.apache.org/). It exposes OpenDAL's
storage backends through a single sync and async fsspec interface for DuckDB,
Polars, Pandas, Dask, PyArrow, Xarray, Zarr, and other Python data libraries.

```console
pip install opendalfs
```

```python
import fsspec

with fsspec.open("opendal:///hello.txt", "wb", scheme="memory") as f:
    f.write(b"hello from opendalfs\n")

with fsspec.open("opendal:///hello.txt", "rb", scheme="memory") as f:
    assert f.read() == b"hello from opendalfs\n"
```

::::{grid} 1 2 2 2
:gutter: 3

:::{grid-item-card} User guide
:link: user-guide/quickstart
:link-type: doc

Install `opendalfs`, connect to storage, and tune retries or concurrent writes.
:::

:::{grid-item-card} Services & protocols
:link: reference/protocols
:link-type: doc

Built-in `opendal+<service>://` protocols, opt-in native overrides, and
`opendal://` usage.
:::

:::{grid-item-card} Integrations
:link: integrations/index
:link-type: doc

Runnable examples for DuckDB, Polars, Pandas, Dask, PyArrow, Xarray, Zarr, and
more.
:::

:::{grid-item-card} Reference
:link: reference/configuration
:link-type: doc

Adapter options, option aliases, compatibility notes, and the Python API.
:::
::::

```{toctree}
:hidden:
:maxdepth: 2

user-guide/index
concepts/index
integrations/index
reference/index
contributing/index
```
