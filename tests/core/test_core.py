"""Core filesystem behavior and regression tests across all OpenDAL backends."""

import errno
from pathlib import PurePosixPath

import pytest

from opendalfs import OpendalFileSystem


def test_fsspec_configuration_is_accepted():
    fs = OpendalFileSystem(
        scheme="memory",
        batch_size=2,
        use_listings_cache=False,
        listings_expiry_time=10,
        max_paths=2,
        skip_instance_cache=True,
    )

    fs.pipe_file("configured.txt", b"works")

    assert fs.cat_file("configured.txt") == b"works"


def test_pathlike_inputs_follow_fsspec_path_conventions(any_fs):
    path = PurePosixPath("pathlike/file.txt")

    any_fs.pipe_file(path, b"works")

    assert any_fs.cat_file(path) == b"works"


def test_file_transfer_accepts_block_size(any_fs, tmp_path):
    source = tmp_path / "source.bin"
    downloaded = tmp_path / "downloaded.bin"
    content = b"transfer buffer boundary"
    source.write_bytes(content)

    any_fs.put_file(source, "target.bin", block_size=3)
    any_fs.get_file("target.bin", downloaded, block_size=5)

    assert downloaded.read_bytes() == content


def test_cat_file_ranges(any_fs):
    any_fs.pipe_file("range.txt", b"0123456789")

    assert any_fs.cat_file("range.txt", start=2, end=5) == b"234"
    assert any_fs.cat_file("range.txt", start=-4) == b"6789"
    assert any_fs.cat_file("range.txt", end=-1) == b"012345678"
    assert any_fs.cat_file("range.txt", start=-4, end=-1) == b"678"
    assert any_fs.cat_file("range.txt", start=5, end=5) == b""


def test_ls_and_info_fsspec_shape(any_fs):
    any_fs.pipe_file("a/b.txt", b"hello")
    any_fs.pipe_file("a/c/d.txt", b"x")

    file_info = any_fs.info("a/b.txt")
    assert file_info["name"] == "a/b.txt"
    assert file_info["size"] == 5
    assert file_info["type"] == "file"

    dir_info = any_fs.info("a/")
    assert dir_info["name"] == "a"
    assert dir_info["size"] >= 0
    assert dir_info["type"] == "directory"

    paths = any_fs.ls("a", detail=False)
    assert set(paths) == {"a/b.txt", "a/c"}

    detailed = any_fs.ls("a", detail=True)
    by_name = {item["name"]: item for item in detailed}
    assert by_name["a/b.txt"]["size"] == 5
    assert by_name["a/b.txt"]["type"] == "file"
    assert by_name["a/c"]["size"] >= 0
    assert by_name["a/c"]["type"] == "directory"


def test_mv_semantics(any_fs):
    content = b"hello"
    any_fs.pipe_file("src/file.txt", content)

    any_fs.mv("src/file.txt", "src/file.txt")
    assert any_fs.cat_file("src/file.txt") == content

    any_fs.mv("src/file.txt", "src/moved.txt")
    assert not any_fs.exists("src/file.txt")
    assert any_fs.cat_file("src/moved.txt") == content

    any_fs.pipe_file("dest/existing.txt", b"keep")
    any_fs.mv("src/moved.txt", "dest/")
    assert not any_fs.exists("src/moved.txt")
    assert any_fs.cat_file("dest/moved.txt") == content


def test_directory_listing_reflects_mutations(any_fs):
    any_fs.pipe_file("a/one.txt", b"1")
    first = any_fs.ls("a", detail=True)
    assert {item["name"] for item in first} == {"a/one.txt"}

    any_fs.pipe_file("a/two.txt", b"2")
    second = any_fs.ls("a", detail=True)
    assert {item["name"] for item in second} == {"a/one.txt", "a/two.txt"}

    any_fs.rm_file("a/one.txt")
    third = any_fs.ls("a", detail=True)
    assert {item["name"] for item in third} == {"a/two.txt"}


def test_recursive_listing_descends_into_cached_directories(any_fs):
    any_fs.pipe_file("seed/ds/part=p0/data.parquet", b"p0")
    any_fs.pipe_file("seed/ds/part=p1/data.parquet", b"p1")

    any_fs.ls("seed/ds", detail=True)
    assert any_fs.ls("seed/ds/part=p0", detail=False) == [
        "seed/ds/part=p0/data.parquet"
    ]
    assert set(any_fs.find("seed/ds", withdirs=True)) == {
        "seed/ds",
        "seed/ds/part=p0",
        "seed/ds/part=p0/data.parquet",
        "seed/ds/part=p1",
        "seed/ds/part=p1/data.parquet",
    }


def test_cat_file_reports_directory_error(any_fs):
    any_fs.pipe_file("directory/child.txt", b"x")

    with pytest.raises(IsADirectoryError) as caught:
        any_fs.cat_file("directory/")

    assert caught.value.errno == errno.EISDIR
    assert caught.value.filename == "directory/"


def test_exclusive_writes_preserve_existing_content(any_fs):
    any_fs.pipe_file("exclusive.txt", b"original")

    with pytest.raises(FileExistsError):
        any_fs.pipe_file("exclusive.txt", b"replacement", mode="create")
    with pytest.raises(FileExistsError), any_fs.open("exclusive.txt", "xb") as file:
        file.write(b"replacement")

    assert any_fs.cat_file("exclusive.txt") == b"original"


def test_ls_missing_path_does_not_poison_dircache(any_fs):
    with pytest.raises(FileNotFoundError):
        any_fs.ls("missing-dir")

    assert not any_fs.exists("missing-dir")
    assert not any_fs.isdir("missing-dir")


def test_double_slash_write_invalidates_dircache(any_fs):
    any_fs.pipe_file("d/x", b"a")
    any_fs.ls("d")
    any_fs.pipe_file("d//x", b"bb")
    assert any_fs.info("d/x")["size"] == 2


def test_trailing_slash_rm_does_not_delete_regular_file(any_fs):
    any_fs.pipe_file("x", b"object")

    with pytest.raises((FileNotFoundError, NotADirectoryError)):
        any_fs.rm_file("x/")
    with pytest.raises((FileNotFoundError, NotADirectoryError)):
        any_fs.rm("x/")

    assert any_fs.cat_file("x") == b"object"


def test_mv_rejects_moving_directory_into_descendant(any_fs):
    any_fs.pipe_file("src/sub/file", b"data")

    with pytest.raises(ValueError, match="descendant"):
        any_fs.mv("src", "src/nested", recursive=True)
    with pytest.raises(ValueError, match="maxdepth"):
        any_fs.mv("src", "dst", recursive=True, maxdepth=1)

    any_fs.mv("src", "src/", recursive=True)
    any_fs.mv(["src/sub/file"], ["src/sub/file"])
    assert any_fs.cat_file("src/sub/file") == b"data"


def test_recursive_get_with_empty_directory_and_implicit_rm(any_fs, tmp_path):
    any_fs.mkdir("tree/empty")
    any_fs.pipe_file("tree/file.txt", b"hello")

    dest = tmp_path / "downloaded"
    any_fs.get("tree", str(dest), recursive=True)
    assert (dest / "empty").is_dir()
    assert (dest / "file.txt").read_bytes() == b"hello"

    any_fs.pipe_file("implicit/sub/file.txt", b"bye")
    any_fs.rm("implicit/", recursive=True)
    assert not any_fs.exists("implicit/sub/file.txt")

    with pytest.raises(FileNotFoundError):
        any_fs.rm("never-existed/", recursive=True)
    with pytest.raises(FileNotFoundError):
        any_fs.cp_file("never-existed/", "copied-ghost")
    assert not any_fs.exists("copied-ghost")


def test_put_file_create_mode_and_ls_trailing_slash_cache(any_fs, tmp_path):
    any_fs.pipe_file("parent/target.txt", b"original")
    any_fs.ls("parent")

    local = tmp_path / "upload.txt"
    local.write_bytes(b"replacement")
    with pytest.raises(FileExistsError):
        any_fs.put_file(str(local), "parent/target.txt", mode="create")
    assert any_fs.cat_file("parent/target.txt") == b"original"

    any_fs.ls("parent/target.txt")
    with pytest.raises(FileNotFoundError):
        any_fs.ls("parent/target.txt/")


@pytest.mark.asyncio
async def test_async_mv_same_path_and_recursive_rm(any_async_fs):
    await any_async_fs._pipe_file("same.txt", b"keep")
    await any_async_fs._mv_file("same.txt", "same.txt")
    assert await any_async_fs._cat_file("same.txt") == b"keep"

    for i in range(10):
        await any_async_fs._pipe_file(f"rm_tree/{i}/nested/file.txt", b"x")
    await any_async_fs._rm("rm_tree", recursive=True)
    assert not await any_async_fs._exists("rm_tree")


def test_recursive_find_populates_dircache_and_handles_edge_cases(any_fs):
    any_fs.pipe_file("tree/a.txt", b"1")
    any_fs.pipe_file("tree/sub/deep/c.txt", b"3")
    any_fs.mkdir("tree/empty")
    any_fs.invalidate_cache()

    assert any_fs.find("tree") == ["tree/a.txt", "tree/sub/deep/c.txt"]
    assert any_fs.find("tree", withdirs=True) == [
        "tree",
        "tree/a.txt",
        "tree/empty",
        "tree/sub",
        "tree/sub/deep",
        "tree/sub/deep/c.txt",
    ]
    assert any_fs.find("tree", maxdepth=1) == ["tree/a.txt"]
    assert any_fs.find("tree/a.txt") == ["tree/a.txt"]
    assert any_fs.find("tree/empty") == []
    assert any_fs.find("tree/empty", withdirs=True) == ["tree/empty"]

    detail = any_fs.find("tree", detail=True)
    assert detail["tree/sub/deep/c.txt"]["size"] == 1
    assert any_fs.ls("tree/sub/deep", detail=False) == ["tree/sub/deep/c.txt"]

    assert any_fs.find("tree/does-not-exist") == []
    assert any_fs.find("tree/does-not-exist", detail=True) == {}
    assert any_fs.find("tree/a.txt/") == ["tree/a.txt"]

    assert any_fs.find("tree", prefix="a") == ["tree/a.txt"]
    assert any_fs.find("tree", prefix="sub") == ["tree/sub/deep/c.txt"]
    assert any_fs.find("tree", prefix="sub", withdirs=True) == [
        "tree/sub",
        "tree/sub/deep",
        "tree/sub/deep/c.txt",
    ]
    assert list(any_fs.find("tree", prefix="a", detail=True)) == ["tree/a.txt"]
    assert any_fs.find("tree", prefix="missing") == []
