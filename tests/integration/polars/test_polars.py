import polars as pl
from polars.testing import assert_frame_equal

from examples.polars_parquet import airport_fares


def test_polars_eager_and_lazy_projection(opendal_fs, opendal_root):
    path = f"{opendal_root}/trips.parquet"
    opendal_fs.makedirs(opendal_root, exist_ok=True)
    with opendal_fs.open(path, "wb") as stream:
        pl.DataFrame({
            "airport": [False, True, True],
            "fare": [12, 35, 47],
        }).write_parquet(stream)
    eager, lazy = airport_fares(opendal_fs, path)
    assert_frame_equal(eager, pl.DataFrame({"fare": [35, 47]}))
    assert_frame_equal(lazy, eager)
