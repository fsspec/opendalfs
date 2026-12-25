"""Buffered sync and async file stream behavior tests."""

import gc

import pytest


def _require_multipart_write(fs, gcs_config) -> None:
    if not fs.operator.capability().write_can_multi:
        pytest.skip(f"{fs.scheme} does not support multipart writes")
    if (
        fs.scheme == "gcs"
        and gcs_config.endpoint.rstrip("/") != "https://storage.googleapis.com"
    ):
        pytest.skip(
            "fake-gcs-server does not implement GCS XML multipart uploads (?uploads)"
        )


def test_open_read_seek(any_fs):
    any_fs.pipe_file("readseek.txt", b"0123456789")

    with any_fs.open("readseek.txt", "rb") as f:
        assert f.read(3) == b"012"
        assert f.tell() == 3

        f.seek(5)
        assert f.read(2) == b"56"

        f.seek(-3, 2)
        assert f.read() == b"789"


def test_open_write_chunked(any_fs):
    with any_fs.open("chunked.txt", "wb", block_size=3) as f:
        f.write(b"abc")
        f.write(b"def")
        f.write(b"gh")

    assert any_fs.cat_file("chunked.txt") == b"abcdefgh"


def test_open_append(any_fs):
    with any_fs.open("append.txt", "ab", block_size=2) as f:
        assert f.tell() == 0
        f.write(b"hello")

    with any_fs.open("append.txt", "ab", block_size=2) as f:
        assert f.tell() == 5
        f.write(b"world")

    assert any_fs.cat_file("append.txt") == b"helloworld"


def test_open_write_concurrent_roundtrip(any_fs, gcs_config):
    _require_multipart_write(any_fs, gcs_config)
    data = b"x" * (6 * 2**20 + 7)
    with any_fs.open(
        "concurrent.bin",
        "wb",
        write_options={"concurrent": 4, "chunk": 5 * 2**20},
    ) as f:
        f.write(data)

    assert any_fs.cat_file("concurrent.bin") == data


def test_failed_open_does_not_emit_an_unraisable_error(memory_fs, recwarn):
    with pytest.raises(FileNotFoundError):
        memory_fs.open("missing.txt", "rb")

    gc.collect()

    assert not any(
        issubclass(warning.category, pytest.PytestUnraisableExceptionWarning)
        for warning in recwarn
    )


@pytest.mark.asyncio
async def test_open_async_read_seek(any_async_fs):
    await any_async_fs._pipe_file("readseek.txt", b"0123456789")

    async with await any_async_fs.open_async("readseek.txt", "rb") as f:
        assert await f.read(3) == b"012"
        assert f.tell() == 3

        f.seek(5)
        assert await f.read(2) == b"56"

        f.seek(-3, 2)
        assert await f.read() == b"789"


@pytest.mark.asyncio
async def test_open_async_write_chunked(any_async_fs):
    async with await any_async_fs.open_async("chunked.txt", "wb", block_size=3) as f:
        await f.write(b"abc")
        await f.write(b"def")
        await f.write(b"gh")

    assert await any_async_fs._cat_file("chunked.txt") == b"abcdefgh"


@pytest.mark.asyncio
async def test_open_async_exclusive_create(any_async_fs):
    await any_async_fs._pipe_file("exists.txt", b"x")

    with pytest.raises(FileExistsError):
        async with await any_async_fs.open_async("exists.txt", "xb") as f:
            await f.write(b"y")


@pytest.mark.asyncio
async def test_open_async_append(any_async_fs):
    async with await any_async_fs.open_async("append.txt", "ab", block_size=2) as f:
        assert f.tell() == 0
        await f.write(b"hello")

    async with await any_async_fs.open_async("append.txt", "ab", block_size=2) as f:
        assert f.tell() == 5
        await f.write(b"world")

    assert await any_async_fs._cat_file("append.txt") == b"helloworld"


@pytest.mark.asyncio
async def test_cat_file_ranges_async(any_async_fs):
    await any_async_fs._pipe_file("range.txt", b"0123456789")

    assert await any_async_fs._cat_file("range.txt", start=2, end=5) == b"234"
    assert await any_async_fs._cat_file("range.txt", start=-4) == b"6789"
    assert await any_async_fs._cat_file("range.txt", end=-1) == b"012345678"
    assert await any_async_fs._cat_file("range.txt", start=-4, end=-1) == b"678"
    assert await any_async_fs._cat_file("range.txt", start=5, end=5) == b""
    assert await any_async_fs._cat_file("range.txt", start=0, end=50) == b"0123456789"
    assert await any_async_fs._cat_file("range.txt", start=50, end=60) == b""


@pytest.mark.asyncio
async def test_open_async_read_clips_at_eof(any_async_fs):
    await any_async_fs._pipe_file("short.bin", b"a")

    async with await any_async_fs.open_async("short.bin", "rb") as f:
        assert await f.read(10) == b"a"
        assert await f.read(1) == b""


def test_transaction_commit_and_abort_rollback(any_fs):
    any_fs.pipe_file("tx.txt", b"old")

    with pytest.raises(RuntimeError), any_fs.transaction:
        with any_fs.open("tx.txt", "wb", block_size=2) as f:
            f.write(b"aborted")
        raise RuntimeError("abort")

    assert any_fs.cat_file("tx.txt") == b"old"

    with any_fs.transaction, any_fs.open("tx.txt", "wb", block_size=2) as f:
        f.write(b"committed")

    assert any_fs.cat_file("tx.txt") == b"committed"


def test_buffered_write_beyond_block_size_on_all_backends(any_fs):
    data = b"w" * (300 * 1024)
    with any_fs.open("large-buffered.bin", "wb", block_size=64 * 1024) as f:
        f.write(data)

    assert any_fs.cat_file("large-buffered.bin") == data


@pytest.mark.asyncio
async def test_open_async_rejects_autocommit_false(any_async_fs):
    with pytest.raises(ValueError, match="autocommit=False"):
        await any_async_fs.open_async("tx.bin", "wb", autocommit=False)


@pytest.mark.asyncio
async def test_open_async_write_concurrent_roundtrip(any_async_fs, gcs_config):
    _require_multipart_write(any_async_fs, gcs_config)
    data = b"y" * (6 * 2**20 + 3)
    async with await any_async_fs.open_async(
        "concurrent.bin",
        "wb",
        write_options={"concurrent": 4, "chunk": 5 * 2**20},
    ) as f:
        await f.write(data)

    assert await any_async_fs._cat_file("concurrent.bin") == data
