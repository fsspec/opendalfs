import errno
import gc

import pytest


def test_open_read_seek(any_fs):
    data = b"0123456789"
    any_fs.pipe_file("readseek.txt", data)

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


def test_open_exclusive_create(any_fs):
    any_fs.pipe_file("exists.txt", b"x")

    with pytest.raises(FileExistsError), any_fs.open("exists.txt", "xb") as f:
        f.write(b"y")


def test_failed_open_does_not_emit_an_unraisable_error(memory_fs, recwarn):
    with pytest.raises(FileNotFoundError):
        memory_fs.open("missing.txt", "rb")

    gc.collect()

    assert not any(
        issubclass(warning.category, pytest.PytestUnraisableExceptionWarning)
        for warning in recwarn
    )


def test_cat_file_reports_directory_error(memory_fs):
    memory_fs.mkdir("directory")

    with pytest.raises(IsADirectoryError) as caught:
        memory_fs.cat_file("directory/")

    assert caught.value.errno == errno.EISDIR
    assert caught.value.filename == "directory/"


@pytest.mark.asyncio
async def test_open_async_read_seek():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)
    data = b"0123456789"
    await fs._pipe_file("readseek.txt", data)

    async with await fs.open_async("readseek.txt", "rb") as f:
        assert await f.read(3) == b"012"
        assert f.tell() == 3

        f.seek(5)
        assert await f.read(2) == b"56"

        f.seek(-3, 2)
        assert await f.read() == b"789"


@pytest.mark.asyncio
async def test_open_async_write_chunked():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)

    async with await fs.open_async("chunked.txt", "wb", block_size=3) as f:
        await f.write(b"abc")
        await f.write(b"def")
        await f.write(b"gh")

    assert await fs._cat_file("chunked.txt") == b"abcdefgh"


@pytest.mark.asyncio
async def test_open_async_exclusive_create():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)
    await fs._pipe_file("exists.txt", b"x")

    with pytest.raises(FileExistsError):
        async with await fs.open_async("exists.txt", "xb") as f:
            await f.write(b"y")


@pytest.mark.asyncio
async def test_open_async_append_emulated():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)
    await fs._pipe_file("append.txt", b"hello")

    async with await fs.open_async("append.txt", "ab", block_size=2) as f:
        assert f.tell() == 5
        await f.write(b"world")

    assert await fs._cat_file("append.txt") == b"helloworld"


@pytest.mark.asyncio
async def test_open_async_append_s3(s3_fs):
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(
        "s3",
        **{k: v for k, v in s3_fs.storage_options.items() if k != "asynchronous"},
        asynchronous=True,
        skip_instance_cache=True,
    )
    async with await fs.open_async("append-async.txt", "ab", block_size=2) as f:
        assert f.tell() == 0
        await f.write(b"hello")

    async with await fs.open_async("append-async.txt", "ab", block_size=2) as f:
        assert f.tell() == 5
        await f.write(b"world")

    assert await fs._cat_file("append-async.txt") == b"helloworld"


@pytest.mark.asyncio
async def test_cat_file_ranges_async():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)
    await fs._pipe_file("range.txt", b"0123456789")

    assert await fs._cat_file("range.txt", start=2, end=5) == b"234"
    assert await fs._cat_file("range.txt", start=-4) == b"6789"
    assert await fs._cat_file("range.txt", end=-1) == b"012345678"
    assert await fs._cat_file("range.txt", start=-4, end=-1) == b"678"
    assert await fs._cat_file("range.txt", start=5, end=5) == b""


def test_writer_options_defaults(memory_fs):
    opts = memory_fs._writer_options(memory_fs.operator, {}, exclusive=False)
    assert opts == {"concurrent": 8}


def test_writer_options_file_override(memory_fs):
    opts = memory_fs._writer_options(
        memory_fs.operator,
        {"write_concurrent": 4, "write_chunk": 5 * 2**20},
        exclusive=False,
    )
    assert opts == {"concurrent": 4, "chunk": 5 * 2**20}

    opts = memory_fs._writer_options(
        memory_fs.operator, {"write_concurrent": 0}, exclusive=False
    )
    assert opts == {}


def test_open_write_concurrent_roundtrip(any_fs):
    data = b"x" * (6 * 2**20 + 7)
    with any_fs.open(
        "concurrent.bin", "wb", write_concurrent=4, write_chunk=5 * 2**20
    ) as f:
        assert f.kwargs["write_concurrent"] == 4
        f.write(data)

    assert any_fs.cat_file("concurrent.bin") == data


@pytest.mark.asyncio
async def test_open_async_write_concurrent_roundtrip():
    from opendalfs import OpendalFileSystem

    fs = OpendalFileSystem(scheme="memory", asynchronous=True, skip_instance_cache=True)
    data = b"y" * (6 * 2**20 + 3)
    async with await fs.open_async(
        "concurrent.bin", "wb", write_concurrent=4, write_chunk=5 * 2**20
    ) as f:
        assert f.kwargs["write_concurrent"] == 4
        await f.write(data)

    assert await fs._cat_file("concurrent.bin") == data
