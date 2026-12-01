from __future__ import annotations

from fsspec.asyn import AbstractAsyncStreamedFile
from fsspec.spec import AbstractBufferedFile
from opendal import AsyncOperator, Operator
from opendal.exceptions import NotFound
from opendal.file import AsyncFile as OpendalAsyncFile
from opendal.file import File as OpendalFile

from .errors import translate_error


def _if_not_exists(operator: Operator | AsyncOperator, exclusive: bool) -> bool | None:
    if exclusive and operator.capability().write_with_if_not_exists:
        return True
    return None


def _range_length(start: int, end: int) -> int:
    return max(0, end - start)


class OpendalBufferedFile(AbstractBufferedFile):
    """Buffered file implementation for OpenDAL"""

    _opendal_writer: OpendalFile | None
    _append_via_write: bool
    _initiated: bool

    @property
    def _operator_path(self) -> str:
        return self.fs._to_operator_path(self.path)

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
        **kwargs,
    ):
        self._opendal_writer = None
        self._append_via_write = False
        self._initiated = False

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

    def _fetch_range(self, start: int, end: int):
        """Download data between start and end"""
        if not (length := _range_length(start, end)):
            return b""

        with translate_error(self.path):
            return self.fs.operator.read(self._operator_path, offset=start, size=length)

    def _upload_chunk(self, final: bool = False):
        """Upload partial chunk of data"""
        if not self._initiated:
            raise RuntimeError("Upload has not been initiated")

        self.buffer.seek(0)
        chunk = self.buffer.read()

        if not chunk:
            if not final:
                return False
            if self.mode == "ab" and self._append_via_write:
                with translate_error(self.path):
                    if not self.fs.operator.exists(self._operator_path):
                        self.fs.operator.write(self._operator_path, b"")
                return None
            self._commit_upload()
            return None

        if self.mode == "ab" and self._append_via_write:
            with translate_error(self.path):
                self.fs.operator.write(self._operator_path, chunk, append=True)
            return None

        if self._opendal_writer is None:
            try:
                with translate_error(self.path, exclusive=self.mode == "xb"):
                    self._opendal_writer = self.fs.operator.open(
                        self._operator_path,
                        "wb",
                        **self.fs._writer_options(
                            self.fs.operator, self.kwargs, self.mode == "xb"
                        ),
                    )
            except FileExistsError:
                self.closed = True
                raise

        with translate_error(self.path, exclusive=self.mode == "xb"):
            self._opendal_writer.write(chunk)

        if final:
            self._commit_upload()
        return None

    def _initiate_upload(self) -> None:
        """Prepare for uploading"""
        if self._initiated:
            return

        with translate_error(self.path):
            if (
                self.mode == "xb"
                and not _if_not_exists(self.fs.operator, True)
                and self.fs.operator.exists(self._operator_path)
            ):
                raise FileExistsError(self.path)

            if self.mode == "ab":
                cap = self.fs.operator.capability()
                if getattr(cap, "write_can_append", False):
                    self._append_via_write = True
                    # Align offset with existing size for correct accounting.
                    self.offset = self.loc
                else:
                    # Fallback: emulate append by rewriting the full object.
                    try:
                        existing = self.fs.operator.read(self._operator_path)
                    except (FileNotFoundError, NotFound):
                        existing = b""
                    if existing:
                        self._opendal_writer = self.fs.operator.open(
                            self._operator_path,
                            "wb",
                            **self.fs._writer_options(
                                self.fs.operator, self.kwargs, False
                            ),
                        )
                        self._opendal_writer.write(existing)
                        self.offset = len(existing)

        self._initiated = True

    def _commit_upload(self) -> None:
        """Ensure upload is complete"""
        if self.mode == "ab" and self._append_via_write:
            self.fs.invalidate_cache(self.fs._parent(self.path))
            return

        writer = self._opendal_writer
        try:
            with translate_error(self.path, exclusive=self.mode == "xb"):
                if writer is None:
                    self.fs.operator.write(
                        self._operator_path,
                        b"",
                        if_not_exists=_if_not_exists(
                            self.fs.operator, self.mode == "xb"
                        ),
                    )
                else:
                    writer.flush()
                    writer.close()
        except FileExistsError:
            self.closed = True
            raise
        finally:
            self._opendal_writer = None
        self.fs.invalidate_cache(self.fs._parent(self.path))

    def close(self):
        """Ensure data is written before closing"""
        if self.closed:
            return

        try:
            super().close()
        finally:
            if self._opendal_writer is not None:
                try:
                    with translate_error(self.path, exclusive=self.mode == "xb"):
                        self._opendal_writer.close()
                finally:
                    self._opendal_writer = None


class OpendalAsyncBufferedFile(AbstractAsyncStreamedFile):
    """Async buffered file implementation for OpenDAL."""

    _opendal_writer: OpendalAsyncFile | None
    _append_via_write: bool
    _initiated: bool
    _exclusive_create: bool

    @property
    def _operator_path(self) -> str:
        return self.fs._to_operator_path(self.path)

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
        **kwargs,
    ):
        self._opendal_writer = None
        self._append_via_write = False
        self._initiated = False
        self._exclusive_create = mode == "xb"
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
        if not (length := _range_length(start, end)):
            return b""

        with translate_error(self.path):
            return await self.fs.async_fs.read(
                self._operator_path, offset=start, size=length
            )

    async def _upload_chunk(self, final: bool = False):
        if not self._initiated:
            raise RuntimeError("Upload has not been initiated")

        self.buffer.seek(0)
        chunk = self.buffer.read()

        if not chunk:
            if not final:
                return False
            if self.mode == "ab" and self._append_via_write:
                with translate_error(self.path):
                    if not await self.fs.async_fs.exists(self._operator_path):
                        await self.fs.async_fs.write(self._operator_path, b"")
                return None
            await self._commit_upload()
            return None

        if self.mode == "ab" and self._append_via_write:
            with translate_error(self.path):
                await self.fs.async_fs.write(self._operator_path, chunk, append=True)
            return None

        if self._opendal_writer is None:
            try:
                with translate_error(self.path, exclusive=self._exclusive_create):
                    self._opendal_writer = await self.fs.async_fs.open(
                        self._operator_path,
                        "wb",
                        **self.fs._writer_options(
                            self.fs.async_fs, self.kwargs, self._exclusive_create
                        ),
                    )
            except FileExistsError:
                self.closed = True
                raise

        with translate_error(self.path, exclusive=self._exclusive_create):
            await self._opendal_writer.write(chunk)

        if final:
            await self._commit_upload()
        return None

    async def _initiate_upload(self) -> None:
        if self._initiated:
            return

        with translate_error(self.path):
            if (
                self._exclusive_create
                and not _if_not_exists(self.fs.async_fs, True)
                and await self.fs.async_fs.exists(self._operator_path)
            ):
                raise FileExistsError(self.path)

            if self.mode == "ab":
                cap = self.fs.async_fs.capability()
                if getattr(cap, "write_can_append", False):
                    self._append_via_write = True
                    self.offset = self.loc
                else:
                    try:
                        existing = await self.fs.async_fs.read(self._operator_path)
                    except (FileNotFoundError, NotFound):
                        existing = b""
                    if existing:
                        self._opendal_writer = await self.fs.async_fs.open(
                            self._operator_path,
                            "wb",
                            **self.fs._writer_options(
                                self.fs.async_fs, self.kwargs, False
                            ),
                        )
                        await self._opendal_writer.write(existing)
                        self.offset = len(existing)

        self._initiated = True

    async def _commit_upload(self) -> None:
        if self.mode == "ab" and self._append_via_write:
            self.fs.invalidate_cache(self.fs._parent(self.path))
            return

        writer = self._opendal_writer
        try:
            with translate_error(self.path, exclusive=self._exclusive_create):
                if writer is None:
                    await self.fs.async_fs.write(
                        self._operator_path,
                        b"",
                        if_not_exists=_if_not_exists(
                            self.fs.async_fs, self._exclusive_create
                        ),
                    )
                else:
                    await writer.close()
        except FileExistsError:
            self.closed = True
            raise
        finally:
            self._opendal_writer = None
        self.fs.invalidate_cache(self.fs._parent(self.path))

    async def close(self):
        if self.closed:
            return

        try:
            await super().close()
        finally:
            if self._opendal_writer is not None:
                try:
                    with translate_error(self.path, exclusive=self._exclusive_create):
                        await self._opendal_writer.close()
                finally:
                    self._opendal_writer = None
