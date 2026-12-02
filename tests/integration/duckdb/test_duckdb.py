import pyarrow as pa
import pyarrow.parquet as pq

from examples.duckdb_parquet import fare_totals


def test_duckdb_reads_registered_s3_filesystem(s3_fs):
    path = "trips.parquet"
    with s3_fs.open(path, "wb") as stream:
        pq.write_table(pa.table({"zone": [2, 1, 2], "fare": [9, 4, 3]}), stream)
    assert fare_totals(s3_fs, path) == [(1, 4), (2, 12)]
