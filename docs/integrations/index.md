---
myst:
  html_meta:
    description: >-
      Integration examples for using opendalfs with DuckDB, Polars, Pandas,
      Dask, PyArrow, Xarray, Zarr, Kerchunk, Airflow, Prefect, and more.
---

# Integrations

Each page below shows the fsspec entry form exercised by the repository's
integration suite.

## DataFrames and SQL

| Integration | Entry form | Covered workflow |
| --- | --- | --- |
| {doc}`duckdb` | filesystem | SQL queries on Parquet |
| {doc}`polars` | filesystem | Eager and lazy Parquet scans |
| {doc}`pandas` | URL, filesystem | CSV read; Parquet read and write |
| {doc}`dask` | URL, filesystem | CSV glob and tokenization; Parquet read |
| {doc}`pyarrow` | filesystem adapter | Parquet dataset read and write |

## Scientific and array data

| Integration | Entry form | Covered workflow |
| --- | --- | --- |
| {doc}`xarray` | mapper | Zarr dataset read and write |
| {doc}`zarr` | URL-backed store | Zarr array read and write |
| {doc}`kerchunk` | URL, file-like object | HDF5 to Zarr reference generation |
| {doc}`rechunker` | mapper | Rechunk between fsspec mappings |

## ML and datasets

| Integration | Entry form | Covered workflow |
| --- | --- | --- |
| {doc}`huggingface-datasets` | URL | JSON dataset loading |
| {doc}`pytorch-lightning` | URL | Checkpoint save and restore |
| {doc}`torchdata` | URL | File listing and opening data pipes |
| {doc}`dvc` | `ObjectFileSystem` bridge | `add`, `push`, `pull`, `status`, `import-url`, `gc`, `dvc.api` |
| {doc}`dvc-objects` | filesystem | `find`, `walk`, `put`, and `get` |

## Workflows, catalogs, and archives

| Integration | Entry form | Covered workflow |
| --- | --- | --- |
| {doc}`airflow` | URL path | `ObjectStoragePath` read, write, and unlink |
| {doc}`prefect` | URL | Remote filesystem read and write |
| {doc}`intake` | URL | Catalog and CSV loading |
| {doc}`universal-pathlib` | URL path | Read, write, listing, and existence checks |
| {doc}`zipfile` | filesystem | Read a member from a seekable ZIP stream |

See {doc}`../contributing/development` when adding a new integration test and
guide.

```{toctree}
:hidden:

duckdb
polars
pandas
dask
pyarrow
xarray
zarr
kerchunk
rechunker
huggingface-datasets
pytorch-lightning
torchdata
dvc
dvc-objects
airflow
prefect
intake
universal-pathlib
zipfile
```
