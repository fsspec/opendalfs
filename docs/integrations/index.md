---
myst:
  html_meta:
    description: >-
      CI-tested opendalfs integration guides for DuckDB, Polars, Pandas, Dask,
      PyArrow, Xarray, Zarr, Kerchunk, Hugging Face Datasets, PyTorch Lightning,
      Airflow, Prefect, and more.
---

# Integrations

Every integration page below is backed by a passing CI test in this repository.
Each table records the fsspec entry form and workflow actually exercised by
that test — not a blanket claim about every feature or backend.

## DataFrames and SQL

| Integration | Tested entry form | Tested workflow |
| --- | --- | --- |
| {doc}`duckdb` | filesystem | SQL on Parquet |
| {doc}`polars` | filesystem | Eager and lazy Parquet reads |
| {doc}`pandas` | URL, filesystem | CSV read; Parquet read and write |
| {doc}`dask` | URL, filesystem | CSV glob and tokenization; Parquet read |
| {doc}`pyarrow` | filesystem adapter | Parquet dataset read and write |

## Scientific and array data

| Integration | Tested entry form | Tested workflow |
| --- | --- | --- |
| {doc}`xarray` | mapper | Zarr dataset read and write |
| {doc}`zarr` | URL-backed store | Zarr array read and write |
| {doc}`kerchunk` | URL, file-like object | HDF5 to Zarr reference generation |
| {doc}`rechunker` | mapper | Rechunk between fsspec mappings |

## ML and datasets

| Integration | Tested entry form | Tested workflow |
| --- | --- | --- |
| {doc}`huggingface-datasets` | URL | JSON dataset loading |
| {doc}`pytorch-lightning` | URL | Checkpoint save and restore |
| {doc}`torchdata` | URL | File listing and opening data pipes |
| {doc}`dvc-objects` | filesystem | `find`, `walk`, `put`, and `get` |

## Workflows, catalogs, and archives

| Integration | Tested entry form | Tested workflow |
| --- | --- | --- |
| {doc}`airflow` | URL path | `ObjectStoragePath` read, write, and unlink |
| {doc}`prefect` | URL | Remote filesystem read and write |
| {doc}`intake` | URL | Catalog and CSV loading |
| {doc}`universal-pathlib` | URL path | Read, write, listing, and existence checks |
| {doc}`zipfile` | filesystem | Read one member without extracting the archive |

## Choosing an entry form

- **URL (`opendal+<service>://` or `opendal://`)**: use when the library
  delegates protocol resolution to fsspec, passing connection settings via
  `storage_options`.
- **Filesystem instance**: use when the library accepts an fsspec filesystem
  directly (for example DuckDB, Polars, or PyArrow `FSSpecHandler`) for full
  control over caching and scope.
- **Mapper (`fs.get_mapper(path)`)**: use for libraries that expect a mutable
  mapping, such as Xarray and Rechunker.

## Adding an integration

An integration page should follow a passing test, not precede one. Add the
smallest test that exercises the library's public fsspec entry point, then
document the same construction style and state what the test covers. See
{doc}`../contributing/development` for the checklist.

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
dvc-objects
airflow
prefect
intake
universal-pathlib
zipfile
```
