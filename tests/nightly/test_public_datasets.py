"""Set OPENDALFS_PUBLIC_DATASETS=1 to run these anonymous range reads."""

import os

import pytest
from fsspec.core import url_to_fs
from opendal.config import RetryLayerConfig


@pytest.mark.skipif(
    os.environ.get("OPENDALFS_PUBLIC_DATASETS") != "1",
    reason="live public dataset checks are opt-in",
)
@pytest.mark.parametrize(
    ("url", "options", "prefix"),
    [
        pytest.param(
            "opendal+s3://gdelt-open-data/events/20150914.export.csv",
            {"anon": True, "region": "us-east-1"},
            b"466495508\t20140914\t",
            id="s3-gdelt",
        ),
        pytest.param(
            "opendal+gcs://gcp-public-data-landsat/LC08/01/001/002/"
            "LC08_L1GT_001002_20160817_20170322_01_T2/"
            "LC08_L1GT_001002_20160817_20170322_01_T2_ANG.txt",
            {"token": "anon"},
            b"GROUP = FILE_HEADER",
            id="gcs-landsat",
        ),
        pytest.param(
            "opendal+azblob://censusdatacontainer/raw/us_population.csv",
            {
                "anon": True,
                "endpoint": "https://azureopendatastorage.blob.core.windows.net",
                "account_name": "azureopendatastorage",
            },
            b"decennialTime,stateName,countyName,population",
            id="azure-census",
        ),
        pytest.param(
            "opendal+huggingface://google-bert/bert-base-uncased/config.json",
            {"token": False},
            b'{\n  "architectures":',
            id="hf-bert",
        ),
        pytest.param(
            "opendal+huggingface://datasets/rajpurkar/squad/README.md",
            {"token": False},
            b"---\nannotations_creators:",
            id="hf-squad",
        ),
    ],
)
def test_public_dataset_prefix(url, options, prefix):
    # OpenDAL retries temporary service errors; permanent errors propagate immediately.
    fs, path = url_to_fs(
        url, layers=[RetryLayerConfig(name="retry", max_times=1)], **options
    )
    assert fs.cat_file(path, start=0, end=len(prefix)) == prefix
