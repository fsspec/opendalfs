# DuckDB

Register the filesystem on the connection, then pass the **qualified URL** to `read_parquet`. This keeps DuckDB on the supplied fsspec adapter. The example runs against a temporary directory; the integration test runs the same query against Silo using `opendal+s3://`.

Run `uv run python examples/duckdb_parquet.py` from the project checkout. No credentials or external data are needed.

```{literalinclude} ../../examples/duckdb_parquet.py
:language: python
:lines: 3-
```
