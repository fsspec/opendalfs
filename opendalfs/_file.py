from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from fsspec.asyn import AbstractAsyncStreamedFile
from fsspec.spec import AbstractBufferedFile
from opendal import AsyncOperator, Operator
from opendal.exceptions import NotFound
from opendal.file import AsyncFile as OpendalAsyncFile
from opendal.file import File as OpendalFile

from .errors import _OPENDAL_ERRORS, _to_os_error

if TYPE_CHECKING:
    from ._fs import _Operator


def _if_not_exists(operator: Operator | AsyncOperator, exclusive: bool) -> bool | None:
    if exclusive and operator.capability().write_with_if_not_exists:
        return True
    return None


def _can_multi_write(operator: Operator | AsyncOperator) -> bool:
    return bool(getattr(operator.capability(), "write_can_multi", True))


def _range_length(start: int, end: int) -> int:
    return max(0, end - start)


def _clamped_range(start: int, end: int, size: int | None) -> tuple[int, int]:
    if size is not None:
        end = min(end, size)
    start = max(0, start)
    return start, max(0, end - start)


def _supports_native_append(
    fs: Any, path: str, operator: Operator | AsyncOperator
) -> bool:
    if not getattr(operator.capability(), "write_can_append", False):
        return False
    if fs.scheme != "s3":
        return True
    # OpenDAL's S3 append uses x-amz-write-offset-bytes, which only S3 Express
    # One Zone directory buckets (*--x-s3) support. Standard S3 and S3-compatible
    # servers reject it with HTTP 400, so fall back to read-and-rewrite emulation.
    bucket = fs.storage_options.get("bucket")
    if not bucket and hasattr(fs, "_split_authority"):
        bucket, _ = fs._split_authority(path)
    return isinstance(bucket, str) and bucket.endswith("--x-s3")


class OpendalBufferedFile(AbstractBufferedFile):
    """Buffered file implementation for OpenDAL"""

    _opendal_writer: OpendalFile | None
    _append_via_write: bool
    _initiated: bool
    _staged_prefix: bytes
    _staged_buffer: bytes | None

    def __init__(
        self,
        fs,
        path,
        mode="rb",
        block_size="default",
        autocommit=True,
        cache_type="readahead",
        cache_options=None,
        size=None,
        *,
        handle: _Operator,
        operator_path: str,
        read_options: Mapping[str, Any] | None = None,
        write_options: Mapping[str, Any] | None = None,
        **kwargs,
    ):
        self._handle = handle
        self._operator_path = operator_path
        self._read_options = dict(read_options) if read_options is not None else None
        self._write_options = dict(write_options) if write_options is not None else None
        self._opendal_writer = None
        self._append_via_write = False
        self._initiated = False
        self._staged_prefix = b""
        self._staged_buffer = None

        super().__init__(
            fs,
            path,
            mode=mode,
            block_size=block_size,
            autocommit=autocommit,
            cache_type=cache_type,
            cache_options=cache_options,
            size=size,
            **kwargs,
        )

        if mode == "ab":
            # Match python semantics: append writes start from end-of-file.
            try:
                self.loc = self.details["size"]
            except FileNotFoundError:
                self.loc = 0

    @property
    def _buffer_until_commit(self) -> bool:
        return (not self.autocommit) or (not _can_multi_write(self._handle.sync_op))

    def _fetch_range(self, start: int, end: int):
        """Download data between start and end"""
        start, length = _clamped_range(start, end, self.size)
        if not length:
            return b""

        try:
            return self._handle.sync_op.read(
                self._operator_path,
                **self.fs._read_options(self._read_options, offset=start, size=length),
            )
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, self.path) from err

    def _write_payload(self, payload: bytes) -> None:
        exclusive = self.mode == "xb"
        op = self._handle.sync_op
        try:
            if self.mode == "ab" and self._append_via_write:
                if payload:
                    op.write(
                        self._operator_path,
                        payload,
                        **self.fs._write_options(op, self._write_options, append=True),
                    )
                elif not op.exists(self._operator_path):
                    op.write(
                        self._operator_path,
                        b"",
                        **self.fs._write_options(op, self._write_options),
                    )
            elif not payload or not _can_multi_write(op):
                op.write(
                    self._operator_path,
                    payload,
                    **self.fs._write_options(
                        op, self._write_options, exclusive=exclusive
                    ),
                )
            else:
                writer = op.open(
                    self._operator_path,
                    "wb",
                    **self.fs._write_options(
                        op, self._write_options, exclusive=exclusive
                    ),
                )
                writer.write(payload)
                writer.flush()
                writer.close()
        except _OPENDAL_ERRORS as err:
            mapped = _to_os_error(err, self.path, exclusive=exclusive)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        self.fs.invalidate_cache(self.path)

    def _upload_chunk(self, final: bool = False):
        """Upload partial chunk of data"""
        if not self._initiated:
            raise RuntimeError("Upload has not been initiated")

        if self._buffer_until_commit and not final:
            return False

        self.buffer.seek(0)
        chunk = self.buffer.read()

        if self._buffer_until_commit:
            payload = self._staged_prefix + chunk
            self._staged_prefix = b""
            if not self.autocommit:
                self._staged_buffer = payload
            else:
                self._write_payload(payload)
            return None

        if not chunk and not final:
            return False
        if self.mode == "ab" and self._append_via_write:
            self._write_payload(chunk)
            return None
        if not chunk:
            self._commit_upload()
            return None

        self._write_stream_chunk(chunk)
        if final:
            self._commit_upload()
        return None

    def _write_stream_chunk(self, chunk: bytes) -> None:
        exclusive = self.mode == "xb"
        try:
            if self._opendal_writer is None:
                self._opendal_writer = self._handle.sync_op.open(
                    self._operator_path,
                    "wb",
                    **self.fs._write_options(
                        self._handle.sync_op,
                        self._write_options,
                        exclusive=exclusive,
                    ),
                )
            self._opendal_writer.write(chunk)
        except _OPENDAL_ERRORS as err:
            self._opendal_writer = None
            mapped = _to_os_error(err, self.path, exclusive=exclusive)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        except BaseException:
            self._opendal_writer = None
            raise

    def _initiate_upload(self) -> None:
        """Prepare for uploading"""
        if self._initiated:
            return

        try:
            if (
                self.mode == "xb"
                and not _if_not_exists(self._handle.sync_op, True)
                and self._handle.sync_op.exists(self._operator_path)
            ):
                raise FileExistsError(self.path)

            if self.mode == "ab":
                if _supports_native_append(self.fs, self.path, self._handle.sync_op):
                    self._append_via_write = True
                    # Align offset with existing size for correct accounting.
                    self.offset = self.loc
                else:
                    # Fallback: emulate append by rewriting the full object.
                    try:
                        existing = self._handle.sync_op.read(
                            self._operator_path, **self.fs._read_options()
                        )
                    except (FileNotFoundError, NotFound):
                        existing = b""
                    if existing:
                        if self._buffer_until_commit:
                            self._staged_prefix = existing
                        else:
                            self._opendal_writer = self._handle.sync_op.open(
                                self._operator_path,
                                "wb",
                                **self.fs._write_options(
                                    self._handle.sync_op, self._write_options
                                ),
                            )
                            self._opendal_writer.write(existing)
                        self.offset = len(existing)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, self.path) from err

        self._initiated = True

    def _commit_upload(self) -> None:
        """Ensure upload is complete"""
        if self.mode == "ab" and self._append_via_write:
            self.fs.invalidate_cache(self.path)
            return

        exclusive = self.mode == "xb"
        writer = self._opendal_writer
        try:
            if writer is None:
                self._handle.sync_op.write(
                    self._operator_path,
                    b"",
                    **self.fs._write_options(
                        self._handle.sync_op,
                        self._write_options,
                        exclusive=exclusive,
                    ),
                )
            else:
                writer.flush()
                writer.close()
        except _OPENDAL_ERRORS as err:
            mapped = _to_os_error(err, self.path, exclusive=exclusive)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        finally:
            self._opendal_writer = None
        self.fs.invalidate_cache(self.path)

    def commit(self) -> None:
        """Publish deferred transaction writes."""
        if self._staged_buffer is not None:
            payload, self._staged_buffer = self._staged_buffer, None
            self._write_payload(payload)
        elif self._opendal_writer is not None:
            self._commit_upload()

    def discard(self) -> None:
        """Drop deferred transaction writes without modifying storage."""
        self._staged_buffer = None
        self._staged_prefix = b""
        self._opendal_writer = None
        self.closed = True

    def close(self):
        """Ensure data is written before closing"""
        if self.closed:
            return

        try:
            super().close()
        finally:
            self._opendal_writer = None


class OpendalAsyncBufferedFile(AbstractAsyncStreamedFile):
    """Async buffered file implementation for OpenDAL."""

    _opendal_writer: OpendalAsyncFile | None
    _append_via_write: bool
    _initiated: bool
    _exclusive_create: bool
    _staged_prefix: bytes

    def __init__(
        self,
        fs,
        path,
        mode="rb",
        block_size="default",
        autocommit=True,
        cache_type="readahead",
        cache_options=None,
        size=None,
        *,
        handle: _Operator,
        operator_path: str,
        read_options: Mapping[str, Any] | None = None,
        write_options: Mapping[str, Any] | None = None,
        **kwargs,
    ):
        self._handle = handle
        self._operator_path = operator_path
        self._read_options = dict(read_options) if read_options is not None else None
        self._write_options = dict(write_options) if write_options is not None else None
        self._opendal_writer = None
        self._append_via_write = False
        self._initiated = False
        self._exclusive_create = mode == "xb"
        self._staged_prefix = b""
        normalized_mode = "wb" if self._exclusive_create else mode
        super().__init__(
            fs,
            path,
            mode=normalized_mode,
            block_size=block_size,
            autocommit=autocommit,
            cache_type=cache_type,
            cache_options=cache_options,
            size=size,
            **kwargs,
        )

    async def _fetch_range(self, start: int, end: int):
        start, length = _clamped_range(start, end, self.size)
        if not length:
            return b""

        try:
            return await self._handle.async_op.read(
                self._operator_path,
                **self.fs._read_options(self._read_options, offset=start, size=length),
            )
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, self.path) from err

    async def _write_payload(self, payload: bytes) -> None:
        op = self._handle.async_op
        try:
            if self.mode == "ab" and self._append_via_write:
                if payload:
                    await op.write(
                        self._operator_path,
                        payload,
                        **self.fs._write_options(op, self._write_options, append=True),
                    )
                elif not await op.exists(self._operator_path):
                    await op.write(
                        self._operator_path,
                        b"",
                        **self.fs._write_options(op, self._write_options),
                    )
            else:
                await op.write(
                    self._operator_path,
                    payload,
                    **self.fs._write_options(
                        op, self._write_options, exclusive=self._exclusive_create
                    ),
                )
        except _OPENDAL_ERRORS as err:
            mapped = _to_os_error(err, self.path, exclusive=self._exclusive_create)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        self.fs.invalidate_cache(self.path)

    async def _write_stream_chunk(self, chunk: bytes) -> None:
        try:
            if self._opendal_writer is None:
                self._opendal_writer = await self._handle.async_op.open(
                    self._operator_path,
                    "wb",
                    **self.fs._write_options(
                        self._handle.async_op,
                        self._write_options,
                        exclusive=self._exclusive_create,
                    ),
                )
            await self._opendal_writer.write(chunk)
        except _OPENDAL_ERRORS as err:
            self._opendal_writer = None
            mapped = _to_os_error(err, self.path, exclusive=self._exclusive_create)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        except BaseException:
            self._opendal_writer = None
            raise

    async def _upload_chunk(self, final: bool = False):
        if not self._initiated:
            raise RuntimeError("Upload has not been initiated")

        if not _can_multi_write(self._handle.async_op):
            if not final:
                return False
            self.buffer.seek(0)
            payload = self._staged_prefix + self.buffer.read()
            self._staged_prefix = b""
            await self._write_payload(payload)
            return None

        self.buffer.seek(0)
        chunk = self.buffer.read()

        if not chunk and not final:
            return False
        if self.mode == "ab" and self._append_via_write:
            await self._write_payload(chunk)
            return None
        if not chunk:
            await self._commit_upload()
            return None

        await self._write_stream_chunk(chunk)
        if final:
            await self._commit_upload()
        return None

    async def _initiate_upload(self) -> None:
        if self._initiated:
            return

        try:
            if (
                self._exclusive_create
                and not _if_not_exists(self._handle.async_op, True)
                and await self._handle.async_op.exists(self._operator_path)
            ):
                raise FileExistsError(self.path)

            if self.mode == "ab":
                if _supports_native_append(self.fs, self.path, self._handle.async_op):
                    self._append_via_write = True
                    self.offset = self.loc
                else:
                    try:
                        existing = await self._handle.async_op.read(
                            self._operator_path, **self.fs._read_options()
                        )
                    except (FileNotFoundError, NotFound):
                        existing = b""
                    if existing:
                        if not _can_multi_write(self._handle.async_op):
                            self._staged_prefix = existing
                        else:
                            self._opendal_writer = await self._handle.async_op.open(
                                self._operator_path,
                                "wb",
                                **self.fs._write_options(
                                    self._handle.async_op, self._write_options
                                ),
                            )
                            await self._opendal_writer.write(existing)
                        self.offset = len(existing)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, self.path) from err

        self._initiated = True

    async def _commit_upload(self) -> None:
        if self.mode == "ab" and self._append_via_write:
            self.fs.invalidate_cache(self.path)
            return

        writer = self._opendal_writer
        try:
            if writer is None:
                await self._handle.async_op.write(
                    self._operator_path,
                    b"",
                    **self.fs._write_options(
                        self._handle.async_op,
                        self._write_options,
                        exclusive=self._exclusive_create,
                    ),
                )
            else:
                await writer.close()
        except _OPENDAL_ERRORS as err:
            mapped = _to_os_error(err, self.path, exclusive=self._exclusive_create)
            if isinstance(mapped, FileExistsError):
                self.closed = True
            raise mapped from err
        finally:
            self._opendal_writer = None
        self.fs.invalidate_cache(self.path)

    async def close(self):
        if self.closed:
            return
        try:
            await super().close()
        finally:
            self._opendal_writer = None
