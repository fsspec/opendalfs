"""Behavior parity checks comparing opendalfs S3 adapter against s3fs."""

from datetime import datetime

import fsspec


def _file_behavior(fs, *, url: str, path: str, name_prefix: str) -> dict:
    fs.pipe_file(url, b"hello from silo")
    info = fs.info(url)

    return {
        "exists": fs.exists(url),
        "isfile": fs.isfile(url),
        "isdir": fs.isdir(url),
        "name": info["name"].removeprefix(name_prefix),
        "size": info["size"],
        "type": info["type"],
        "read_url": fs.cat_file(url),
        "read_path": fs.cat_file(path),
        "read_roundtrip_url": fs.cat_file(fs.unstrip_protocol(path)),
    }


def _directory_behavior(fs, *, url: str, path: str, name_prefix: str) -> dict:
    fs.pipe_file(f"{url}/part.txt", b"one row")

    def relative_name(info: dict) -> str:
        return info["name"].removeprefix(name_prefix)

    return {
        "exists": fs.exists(url),
        "exists_with_slash": fs.exists(f"{url}/"),
        "isdir": fs.isdir(url),
        "isfile": fs.isfile(url),
        "info": {
            "name": relative_name(fs.info(url)),
            "size": fs.info(url)["size"],
            "type": fs.info(url)["type"],
        },
        "info_with_slash": {
            "name": relative_name(fs.info(f"{url}/")),
            "size": fs.info(f"{url}/")["size"],
            "type": fs.info(f"{url}/")["type"],
        },
        "listing": [
            {
                "name": relative_name(info),
                "size": info["size"],
                "type": info["type"],
            }
            for info in fs.ls(path, detail=True)
        ],
    }


def _missing_file_behavior(fs, *, url: str) -> dict[str, str]:
    operations = {
        "info": lambda: fs.info(url),
        "cat": lambda: fs.cat_file(url),
        "open": lambda: fs.open(url, "rb"),
        "copy": lambda: fs.cp_file(url, f"{url}-copy"),
    }
    failures = {}
    for name, operation in operations.items():
        try:
            operation()
        except Exception as error:
            failures[name] = type(error).__name__
    return failures


def _transfer_behavior(fs, *, url: str, tmp_path) -> dict:
    source = tmp_path / f"{fs.protocol}-source.txt"
    downloaded = tmp_path / f"{fs.protocol}-downloaded.txt"
    source.write_bytes(b"transferred through fsspec")

    fs.put_file(source, url)
    modified = fs.modified(url)
    fs.get_file(url, downloaded)

    return {
        "content": downloaded.read_bytes(),
        "modified_is_datetime": isinstance(modified, datetime),
        "modified_has_timezone": modified.tzinfo is not None,
    }


def test_file_url_behavior_matches_s3fs(s3_fs, s3fs_fs, s3_config):
    bucket = s3_config.bucket
    expected = _file_behavior(
        s3fs_fs,
        url=f"s3://{bucket}/parity/file.txt",
        path=f"{bucket}/parity/file.txt",
        name_prefix=f"{bucket}/",
    )
    actual = _file_behavior(
        s3_fs,
        url=f"opendal+s3://{bucket}/parity/file.txt",
        path=f"{bucket}/parity/file.txt",
        name_prefix=f"{bucket}/",
    )

    assert actual == expected


def test_implicit_directory_behavior_matches_s3fs(s3_fs, s3fs_fs, s3_config):
    bucket = s3_config.bucket
    expected = _directory_behavior(
        s3fs_fs,
        url=f"s3://{bucket}/parity-dir",
        path=f"{bucket}/parity-dir",
        name_prefix=f"{bucket}/",
    )
    actual = _directory_behavior(
        s3_fs,
        url=f"opendal+s3://{bucket}/parity-dir",
        path=f"{bucket}/parity-dir",
        name_prefix=f"{bucket}/",
    )

    assert actual == expected


def test_missing_file_behavior_matches_s3fs(s3_fs, s3fs_fs, s3_config):
    bucket = s3_config.bucket
    expected = _missing_file_behavior(s3fs_fs, url=f"s3://{bucket}/missing-file")
    actual = _missing_file_behavior(s3_fs, url=f"opendal+s3://{bucket}/missing-file")

    assert actual == expected


def test_file_transfer_and_modified_behavior_matches_s3fs(
    s3_fs, s3fs_fs, s3_config, tmp_path
):
    bucket = s3_config.bucket
    expected = _transfer_behavior(
        s3fs_fs,
        url=f"s3://{bucket}/transfer/reference.txt",
        tmp_path=tmp_path,
    )
    actual = _transfer_behavior(
        s3_fs,
        url=f"opendal+s3://{bucket}/transfer/actual.txt",
        tmp_path=tmp_path,
    )

    assert actual == expected


def test_glob_result_reopens_as_service_url(s3_fs, s3_config):
    data_url = f"opendal+s3://{s3_config.bucket}/glob-roundtrip/DataSet/records.jsonl"
    s3_fs.pipe_file(data_url, b"one record")

    [matched_path] = s3_fs.glob(
        f"opendal+s3://{s3_config.bucket}/glob-roundtrip/**/*.jsonl",
        detail=True,
    )

    assert matched_path == f"{s3_config.bucket}/glob-roundtrip/DataSet/records.jsonl"
    matched_url = s3_fs.unstrip_protocol(matched_path)
    with fsspec.open(matched_url, **s3_fs.storage_options) as matched_file:
        assert matched_file.read() == b"one record"
