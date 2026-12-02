# Polars

For an eager read, pass an open file. For a lazy scan, give PyArrow the filesystem and pass its dataset to `scan_pyarrow_dataset`. Both forms below filter the same rows and project just the fare column; neither asks Polars to configure a second cloud client.

Run `uv run python examples/polars_parquet.py` from the project checkout. No credentials or external data are needed.

```{literalinclude} ../../examples/polars_parquet.py
:language: python
:lines: 3-
```
