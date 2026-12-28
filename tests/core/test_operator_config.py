"""Tests for structured context/layers configuration and OpenDAL URIs."""

from __future__ import annotations

import errno
import http.server
import pickle
import threading
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, cast

import fsspec
import pytest
from fsspec.spec import AbstractFileSystem
from opendal.config import (
    ContextConfig,
    HttpContextConfig,
    RetryLayerConfig,
    TimeoutLayerConfig,
)
from opendal.exceptions import Unexpected

from opendalfs import HTTPFileSystem, OpendalFileSystem, S3FileSystem, from_uri
from opendalfs.errors import (
    BucketScopeError,
    OpendalFSError,
    ServiceNotFoundError,
    UnsupportedOperationError,
)


@dataclass
class _ServerState:
    hits: int = 0
    user_agents: list[str | None] = field(default_factory=list)


def _start_flaky_http_server(
    *, fail_times: int = 1
) -> tuple[http.server.ThreadingHTTPServer, str, _ServerState]:
    state = _ServerState()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            state.hits += 1
            state.user_agents.append(self.headers.get("User-Agent"))
            if state.hits <= fail_times:
                self.send_response(503)
                self.end_headers()
                return
            body = b"recovered"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}", state


def test_default_retry_layer_and_explicit_layer_overrides():
    server, endpoint, state = _start_flaky_http_server(fail_times=1)
    try:
        # Default non-URI construction retries transient errors out of the box.
        default_fs = OpendalFileSystem(
            "http", endpoint=endpoint, skip_instance_cache=True
        )
        assert default_fs.cat_file("hello.txt") == b"recovered"
        assert state.hits == 2

        # Passing layers=() disables default layers; transient 503 surfaces as OSError(EIO).
        state.hits = 0
        no_layers = OpendalFileSystem(
            "http", endpoint=endpoint, layers=(), skip_instance_cache=True
        )
        with pytest.raises(OSError) as exc_info:
            no_layers.cat_file("hello.txt")
        assert exc_info.value.errno == errno.EIO
        assert isinstance(exc_info.value.__cause__, Unexpected)
        assert state.hits == 1

        # Passing an explicit layer sequence replaces defaults without merging retry.
        state.hits = 0
        timeout_only = HTTPFileSystem(
            endpoint=endpoint,
            skip_instance_cache=True,
            layers=[TimeoutLayerConfig(name="timeout", timeout=timedelta(seconds=5))],
        )
        with pytest.raises(OSError) as exc_info:
            timeout_only.cat_file("hello.txt")
        assert exc_info.value.errno == errno.EIO
        assert isinstance(exc_info.value.__cause__, Unexpected)
        assert state.hits == 1

        state.hits = 0
        with_layers = HTTPFileSystem(
            endpoint=endpoint,
            skip_instance_cache=True,
            layers=[
                TimeoutLayerConfig(name="timeout", timeout=timedelta(seconds=5)),
                RetryLayerConfig(
                    name="retry",
                    max_times=2,
                    min_delay=timedelta(milliseconds=1),
                ),
            ],
        )
        assert with_layers.cat_file("hello.txt") == b"recovered"
        assert state.hits == 2

        state.hits = 0
        restored = pickle.loads(pickle.dumps(with_layers))  # noqa: S301
        assert restored.cat_file("hello.txt") == b"recovered"
        assert state.hits == 2
    finally:
        server.shutdown()


def test_structured_context_works_with_url_to_fs_and_lazy_adapters():
    server, endpoint, state = _start_flaky_http_server(fail_times=0)
    try:
        ctx = ContextConfig(http=HttpContextConfig(user_agent="opendalfs-test/1.0"))
        fs, path = fsspec.core.url_to_fs(
            f"opendal+http://{endpoint.removeprefix('http://')}/hello.txt",
            context=ctx,
            skip_instance_cache=True,
        )
        assert fs.cat_file(path) == b"recovered"
        restored = pickle.loads(pickle.dumps(fs))  # noqa: S301
        assert restored.cat_file(path) == b"recovered"
        assert state.user_agents == ["opendalfs-test/1.0", "opendalfs-test/1.0"]
    finally:
        server.shutdown()


def test_uri_construction_overrides_and_serialization():
    mem = from_uri("memory:///workspace", skip_instance_cache=True)
    assert type(mem) is OpendalFileSystem
    mem.pipe_file("nested/data.txt", b"hello")
    assert mem.cat_file("nested/data.txt") == b"hello"

    server, endpoint, state = _start_flaky_http_server(fail_times=1)
    try:
        # URI construction delegates layers strictly to the URI itself (no implicit retry).
        plain_uri = from_uri(endpoint, skip_instance_cache=True)
        with pytest.raises(OSError) as exc_info:
            plain_uri.cat_file("hello.txt")
        assert exc_info.value.errno == errno.EIO
        assert isinstance(exc_info.value.__cause__, Unexpected)
        assert state.hits == 1

        # URI directly passed to OpendalFileSystem or from_uri(), with query overrides.
        uri = f"{endpoint}?context.http.user_agent=from-uri&layers=retry&layer.retry.max_times=0"
        overrides: dict[str, Any] = {
            "context.http.user_agent": "from-override",
            "layer.retry.max_times": "2",
            "layer.retry.min_delay": "1ms",
            "skip_instance_cache": True,
        }
        direct = OpendalFileSystem(uri, **overrides)
        via_factory = from_uri(uri, **overrides)
        for instance in (
            direct,
            via_factory,
            pickle.loads(pickle.dumps(via_factory)),  # noqa: S301
            AbstractFileSystem.from_dict(via_factory.to_dict()),
        ):
            state.hits = 0
            state.user_agents.clear()
            assert instance.cat_file("hello.txt") == b"recovered"
            assert state.hits == 2
            assert state.user_agents == ["from-override", "from-override"]
    finally:
        server.shutdown()

    assert from_uri("memory:///cached") is OpendalFileSystem("memory:///cached")


def test_invalid_inputs_rejected():
    with pytest.raises(ValueError, match="non-empty"):
        OpendalFileSystem("   ", skip_instance_cache=True)

    for bad_uri in ("   ", "memory", "memory:", "memory?root=/a", "://foo", "a/b://c"):
        with pytest.raises(ValueError, match="valid OpenDAL URI"):
            from_uri(bad_uri)

    with pytest.raises(TypeError, match="sequence of layer config mappings"):
        OpendalFileSystem("memory", layers=cast(Any, "retry"), skip_instance_cache=True)

    with pytest.raises(TypeError, match="sequence of layer config mappings"):
        S3FileSystem(layers=cast(Any, "retry"), skip_instance_cache=True)

    with pytest.raises(ValueError, match="Cannot combine context or layers"):
        from_uri(
            "memory://",
            layers=[RetryLayerConfig(name="retry", max_times=1)],
            skip_instance_cache=True,
        )

    with pytest.raises(ValueError, match="Cannot combine context or layers"):
        from_uri("memory://", layers=(), skip_instance_cache=True)

    with pytest.raises(TypeError, match=r"OpendalFileSystem\.from_uri"):
        S3FileSystem.from_uri("memory://")

    with pytest.raises(TypeError, match="write_options must be a mapping"):
        OpendalFileSystem(
            "memory", write_options=cast(Any, 8), skip_instance_cache=True
        )

    with pytest.raises(TypeError, match="read_options must be a mapping"):
        OpendalFileSystem("memory", read_options=cast(Any, 8), skip_instance_cache=True)

    for bad_block_size in (0, -1, True):
        with pytest.raises(ValueError, match="positive integer"):
            OpendalFileSystem(
                "memory", block_size=cast(Any, bad_block_size), skip_instance_cache=True
            )


def test_block_size_and_io_options_across_read_and_write_paths(tmp_path):
    fs = OpendalFileSystem(
        "memory",
        block_size=4096,
        write_options={
            "content_type": "text/plain",
            "cache_control": "max-age=60",
            "concurrent": 2,
        },
        read_options={"chunk": 4, "concurrent": 2},
        skip_instance_cache=True,
    )
    assert fs.blocksize == 4096
    with fs.open("open.txt", "wb") as f:
        assert f.blocksize == 4096
        f.write(b"hello world")

    meta = fs.operator.stat("open.txt")
    assert meta.content_type == "text/plain"
    assert meta.cache_control == "max-age=60"

    # Per-call write_options merge over instance defaults on open, pipe_file, and put_file.
    with fs.open(
        "override.txt", "wb", write_options={"content_type": "application/json"}
    ) as f:
        f.write(b"{}")
    override_meta = fs.operator.stat("override.txt")
    assert override_meta.content_type == "application/json"
    assert override_meta.cache_control == "max-age=60"

    fs.pipe_file(
        "piped.txt",
        b"0123456789abcdef",
        write_options={"content_type": "text/csv", "if_not_exists": True},
    )
    assert fs.operator.stat("piped.txt").content_type == "text/csv"
    with pytest.raises(OSError, match="ConditionNotMatch"):
        fs.pipe_file("piped.txt", b"dup", write_options={"if_not_exists": True})
    assert fs.cat_file("piped.txt") == b"0123456789abcdef"

    src = tmp_path / "source.bin"
    src.write_bytes(b"put-payload-data")
    fs.put_file(
        src, "put.bin", write_options={"content_type": "application/octet-stream"}
    )
    assert fs.operator.stat("put.bin").content_type == "application/octet-stream"

    # Read options apply across cat_file, get_file, and open("rb").
    assert fs.cat_file("piped.txt") == b"0123456789abcdef"
    assert fs.cat_file("piped.txt", start=2, end=10) == b"23456789"
    assert fs.cat_file("piped.txt", read_options={"offset": 4, "size": 4}) == b"4567"

    dst = tmp_path / "downloaded.bin"
    fs.get_file(
        "piped.txt", dst, read_options={"chunk": 4, "concurrent": 2, "prefetch": 1}
    )
    assert dst.read_bytes() == b"0123456789abcdef"

    with fs.open("piped.txt", "rb", read_options={"chunk": 4, "concurrent": 2}) as f:
        assert f.blocksize == 4096
        assert f.read() == b"0123456789abcdef"

    # Explicit rejection: mismatched modes, invalid block_size, and unknown keys fail loudly.
    with pytest.raises(ValueError, match="write_options can only be used"):
        fs.open("piped.txt", "rb", write_options={"concurrent": 1})
    with pytest.raises(ValueError, match="read_options can only be used"):
        fs.open("piped.txt", "wb", read_options={"concurrent": 1})
    for bad_block_size in (0, -1, True):
        with pytest.raises(ValueError, match="positive integer"):
            fs.get_file("piped.txt", dst, block_size=cast(Any, bad_block_size))
        with pytest.raises(ValueError, match="positive integer"):
            fs.put_file(src, "bad-put.bin", block_size=cast(Any, bad_block_size))
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        fs.pipe_file("bad.txt", b"x", write_options=cast(Any, {"unknown_opt": 1}))
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        fs.cat_file("piped.txt", read_options=cast(Any, {"unknown_opt": 1}))

    # Pickle, to_dict/from_dict, to_json/from_json, and from_uri preserve adapter/I/O options.
    restored = pickle.loads(pickle.dumps(fs))  # noqa: S301
    assert restored.blocksize == 4096
    restored.pipe_file("after-pickle.txt", b"ok")
    assert restored.operator.stat("after-pickle.txt").content_type == "text/plain"

    json_fs = OpendalFileSystem(
        "memory",
        context=cast(Any, {"http": {"timeout": "30s"}}),
        layers=cast(Any, [{"name": "timeout", "timeout": "10s"}]),
        skip_instance_cache=True,
    )
    from_json = AbstractFileSystem.from_json(json_fs.to_json())
    from_json.pipe_file("json.txt", b"ok")
    assert from_json.cat_file("json.txt") == b"ok"

    via_uri = from_uri(
        "memory:///scoped",
        block_size=2048,
        write_options={"content_type": "text/markdown"},
        read_options={"chunk": 4, "concurrent": 2},
        skip_instance_cache=True,
    )
    assert via_uri.blocksize == 2048
    via_uri.pipe_file("doc.md", b"# hi")
    assert via_uri.operator.stat("doc.md").content_type == "text/markdown"
    assert via_uri.cat_file("doc.md") == b"# hi"


@pytest.mark.asyncio
async def test_open_async_read_and_write_options():
    fs = OpendalFileSystem(
        "memory",
        asynchronous=True,
        block_size=4096,
        write_options={"content_type": "text/plain"},
        read_options={"chunk": 4, "concurrent": 2},
        skip_instance_cache=True,
    )
    async with await fs.open_async(
        "async.txt", "wb", write_options={"cache_control": "no-cache"}
    ) as f:
        assert f.blocksize == 4096
        await f.write(b"async-body")

    meta = fs.operator.stat("async.txt")
    assert meta.content_type == "text/plain"
    assert meta.cache_control == "no-cache"

    async with await fs.open_async("async.txt", "rb") as f:
        assert f.blocksize == 4096
        assert await f.read() == b"async-body"

    with pytest.raises(ValueError, match="write_options can only be used"):
        await fs.open_async("async.txt", "rb", write_options={"concurrent": 1})
    with pytest.raises(ValueError, match="read_options can only be used"):
        await fs.open_async("async.txt", "wb", read_options={"concurrent": 1})


def test_exception_hierarchy_matches_fsspec_semantics():
    assert issubclass(ServiceNotFoundError, (OpendalFSError, LookupError))
    assert not issubclass(ServiceNotFoundError, OSError)

    assert issubclass(BucketScopeError, (OpendalFSError, ValueError))
    assert not issubclass(BucketScopeError, OSError)

    assert issubclass(
        UnsupportedOperationError, (OpendalFSError, OSError, NotImplementedError)
    )
    err = UnsupportedOperationError(errno.ENOTSUP, "unsupported", "a/b")
    assert err.errno == errno.ENOTSUP
    assert err.filename == "a/b"
