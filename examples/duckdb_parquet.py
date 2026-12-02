"""Run with: uv run python examples/duckdb_parquet.py"""

from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from opendalfs import register_service


def fare_totals(fs, path):
    with duckdb.connect() as con:
        con.register_filesystem(fs)
        return con.execute(
            "SELECT zone, SUM(fare) FROM read_parquet(?) GROUP BY zone ORDER BY zone",
            [fs.unstrip_protocol(path)],
        ).fetchall()


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        fs = register_service("fs")(root=root)
        with fs.open("trips.parquet", "wb") as stream:
            pq.write_table(pa.table({"zone": [2, 1, 2], "fare": [9, 4, 3]}), stream)
        print(fare_totals(fs, "trips.parquet"))
