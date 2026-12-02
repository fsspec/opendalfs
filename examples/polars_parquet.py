"""Run with: uv run python examples/polars_parquet.py"""

import polars as pl
import pyarrow.dataset as ds
from polars.testing import assert_frame_equal

from opendalfs import register_service


def airport_fares(fs, path):
    with fs.open(path, "rb") as stream:
        eager = pl.read_parquet(stream).filter(pl.col("airport")).select("fare")
    dataset = ds.dataset(path, filesystem=fs, format="parquet")
    lazy = pl.scan_pyarrow_dataset(dataset).filter(pl.col("airport")).select("fare")
    return eager, lazy.collect()


if __name__ == "__main__":
    fs = register_service("memory")()
    with fs.open("trips.parquet", "wb") as stream:
        pl.DataFrame({"airport": [False, True], "fare": [12, 35]}).write_parquet(stream)
    eager, lazy = airport_fares(fs, "trips.parquet")
    assert_frame_equal(eager, lazy)
    print(lazy)
