from __future__ import annotations

import errno
import logging
import os
import posixpath
from asyncio import AbstractEventLoop
from contextlib import suppress
from dataclasses import dataclass
from glob import has_magic
from typing import Any, Unpack

from fsspec.asyn import AsyncFileSystem, sync_wrapper
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.implementations.local import trailing_sep
from fsspec.utils import stringify_path, tokenize
from opendal import AsyncOperator, Operator
from opendal.exceptions import NotFound, Unsupported
from opendal.layers import RetryLayer

from ._file import (
    OpendalAsyncBufferedFile,
    OpendalBufferedFile,
    _if_not_exists,
    _range_length,
)
from ._options import OpendalFSOptions
from .errors import _OPENDAL_ERRORS, _to_os_error

logger = logging.getLogger("opendalfs")


@dataclass(frozen=True)
class _Operator:
    async_op: AsyncOperator
    sync_op: Operator


def _build_operator(
    scheme: str, *args: Any, retries: int = 5, **kwargs: Any
) -> _Operator:
    try:
        async_op = AsyncOperator(scheme, *args, **kwargs)
        if retries > 0:
            async_op = async_op.layer(RetryLayer(max_times=retries))
        return _Operator(async_op, async_op.to_operator())
    except _OPENDAL_ERRORS as err:
        raise _to_os_error(err) from err


class OpendalFileSystem(AsyncFileSystem):
    """OpenDAL implementation of fsspec AsyncFileSystem.

    This implementation provides both synchronous and asynchronous access to
    various storage backends supported by OpenDAL.
    """

    async_impl = True

    def __init__(
        self,
        scheme: str,
        *args: Any,
        asynchronous: bool = False,
        loop: AbstractEventLoop | None = None,
        batch_size: int | None = None,
        use_listings_cache: bool = True,
        listings_expiry_time: float | None = None,
        max_paths: int | None = None,
        retries: int = 5,
        write_concurrent: int = 8,
        write_chunk: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize OpendalFileSystem.

        Parameters
        ----------
        scheme : str
            The storage backend scheme (e.g., 's3', 'memory')
        asynchronous : bool
            Whether to return async versions of methods (default: False)
        loop : event loop (optional)
            Specific event loop to use
        batch_size : int, optional
            Maximum number of concurrent fsspec batch operations
        use_listings_cache : bool
            Whether fsspec should cache directory listings
        listings_expiry_time : float, optional
            Number of seconds before cached listings expire
        max_paths : int, optional
            Maximum number of cached directory listings
        retries : int
            Number of retries for temporary OpenDAL failures
        write_concurrent : int
            Number of concurrent part uploads for opened writers
            (default: 8). Set to 1 to restore sequential uploads.
            Overridable per file via ``fs.open(..., "wb", write_concurrent=n)``.
        write_chunk : int, optional
            Part size in bytes for opened writers; defaults to the OpenDAL
            backend's own part size. Overridable per file via
            ``fs.open(..., "wb", write_chunk=n)``.
        **kwargs : dict
            Passed only to the OpenDAL backend implementation
        """
        self._init_adapter(
            *args,
            asynchronous=asynchronous,
            loop=loop,
            batch_size=batch_size,
            use_listings_cache=use_listings_cache,
            listings_expiry_time=listings_expiry_time,
            max_paths=max_paths,
            retries=retries,
            write_concurrent=write_concurrent,
            write_chunk=write_chunk,
        )
        self.scheme = scheme
        handle = _build_operator(scheme, *args, retries=self.retries, **kwargs)
        self.async_fs = handle.async_op
        self.operator = handle.sync_op

    def _init_adapter(self, *args: Any, **options: Unpack[OpendalFSOptions]) -> None:
        self.retries = options.pop("retries", 5)
        self.write_concurrent = options.pop("write_concurrent", 8)
        self.write_chunk = options.pop("write_chunk", None)
        super().__init__(*args, **options)

    def _writer_options(
        self,
        operator: AsyncOperator | Operator,
        file_kwargs: dict[str, Any],
        exclusive: bool,
    ) -> dict[str, Any]:
        """Build OpenDAL writer options for an opened upload stream."""
        options: dict[str, Any] = {}
        if _if_not_exists(operator, exclusive):
            options["if_not_exists"] = True
        concurrent = file_kwargs.get("write_concurrent", self.write_concurrent)
        if concurrent:
            options["concurrent"] = concurrent
        chunk = file_kwargs.get("write_chunk", self.write_chunk)
        if chunk:
            options["chunk"] = chunk
        return options

    @staticmethod
    def _fsspec_type_from_mode(mode: Any) -> str:
        if hasattr(mode, "is_dir") and mode.is_dir():
            return "directory"
        if hasattr(mode, "is_file") and mode.is_file():
            return "file"
        return "other"

    @staticmethod
    def _directory_path(path: str) -> str:
        return path if not path or path.endswith("/") else path + "/"

    def _to_operator_path(self, path: str) -> str:
        """Convert an fsspec-facing path to an OpenDAL operator path."""
        path = stringify_path(path)
        normalized = self._strip_protocol(path).lstrip("/")
        if path.endswith("/"):
            return self._directory_path(normalized)
        return normalized

    # Async implementations using Rust's async methods directly
    #
    async def _ls(self, path: str, detail=True, **kwargs):
        """List contents of path"""
        path = self._to_operator_path(path)
        cache_path = path.rstrip("/")
        refresh = bool(kwargs.pop("refresh", False))

        if not refresh and cache_path in self.dircache:
            cached = self.dircache[cache_path]
            return cached if detail else [info["name"] for info in cached]

        if path and not path.endswith("/"):
            try:
                metadata = await self.async_fs.stat(path)
            except NotFound:
                pass
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path) from err
            else:
                info = self._info_from_metadata(path, metadata)
                if info["type"] != "directory":
                    out = [info]
                    self.dircache[cache_path] = out
                    return out if detail else [info["name"]]

        out: list[dict[str, Any]] = []
        try:
            lister = await self.async_fs.list(self._directory_path(path))
            async for entry in lister:
                info = self._info_from_metadata(entry.path, entry.metadata)
                # Some OpenDAL backends include the listed directory itself.  fsspec's
                # ``ls`` contract only returns its children.
                is_listed_directory = (
                    info["type"] == "directory"
                    and info["name"].rstrip("/") == cache_path
                )
                if not is_listed_directory:
                    out.append(info)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

        self.dircache[cache_path] = out
        return out if detail else [info["name"] for info in out]

    def _info_from_metadata(self, path: str, metadata: Any) -> dict[str, Any]:
        entry_type = self._fsspec_type_from_mode(metadata.mode)
        info: dict[str, Any] = {
            "name": path.rstrip("/") if entry_type == "directory" else path,
            "size": metadata.content_length,
            "type": entry_type,
        }
        for output_name, value in (
            ("etag", metadata.etag),
            ("content_md5", metadata.content_md5),
            ("version", metadata.version),
            ("mtime", metadata.last_modified),
        ):
            if value is not None:
                info[output_name] = value
        return info

    async def _info(self, path: str, **kwargs):
        """Get path info"""
        path = self._to_operator_path(path)
        logger.debug(f"Getting info for: {path}")

        canonical_path = path.rstrip("/")
        refresh = bool(kwargs.pop("refresh", False))
        if not refresh:
            cached = self._ls_from_cache(canonical_path)
            if cached is not None:
                exact = [info for info in cached if info["name"] == canonical_path]
                if exact and (
                    not path.endswith("/") or exact[0]["type"] == "directory"
                ):
                    return exact[0]
                if not exact:
                    return {"name": canonical_path, "size": 0, "type": "directory"}

        try:
            try:
                info = await self.async_fs.stat(path)
            except NotFound as err:
                missing = err
            else:
                return self._info_from_metadata(path, info)

            directory_path = self._directory_path(canonical_path)
            if path and not path.endswith("/"):
                with suppress(NotFound):
                    info = await self.async_fs.stat(directory_path)
                    return self._info_from_metadata(path, info)

            with suppress(NotFound):
                lister = await self.async_fs.list(directory_path, limit=1)
                async for _ in lister:
                    return {"name": canonical_path, "size": 0, "type": "directory"}

            raise missing
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

    async def _mkdir(self, path: str, create_parents: bool = True, **kwargs) -> None:
        """Create directory"""
        if await self._exists(path, refresh=True):
            raise FileExistsError(path)

        parent = self._parent(path)
        if not create_parents and parent and not await self._isdir(parent):
            raise FileNotFoundError(parent)

        base = self._to_operator_path(path).rstrip("/")
        if not self.async_fs.capability().create_dir:
            return

        try:
            await self.async_fs.create_dir(self._directory_path(base))
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        self.invalidate_cache(path)

    async def _makedirs(self, path: str, exist_ok: bool = False) -> None:
        """Create a directory and any missing parents."""
        try:
            await self._mkdir(path, create_parents=True)
        except FileExistsError:
            if exist_ok and await self._isdir(path):
                return
            raise

    async def _rmdir(self, path: str) -> None:
        """Remove directory"""
        info = await self._info(path, refresh=True)
        if info["type"] != "directory":
            raise NotADirectoryError(path)

        if await self._ls(path, detail=False, refresh=True):
            raise OSError(errno.ENOTEMPTY, "Directory not empty", path)
        operator_path = self._directory_path(self._to_operator_path(path).rstrip("/"))
        try:
            await self.async_fs.delete(operator_path)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        self.invalidate_cache(path)

    rmdir = sync_wrapper(_rmdir)

    async def _rm_file(self, path: str, **kwargs) -> None:
        """Remove file"""
        try:
            info = await self._info(path, refresh=True)
        except FileNotFoundError:
            info = None

        operator_path = self._to_operator_path(path).rstrip("/")
        operator_path = (
            self._directory_path(operator_path)
            if info is not None and info["type"] == "directory"
            else operator_path
        )
        try:
            await self.async_fs.delete(operator_path)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        self.invalidate_cache(path)

    async def _cp_file(self, path1: str, path2: str, **kwargs) -> None:
        """Copy file from path1 to path2."""
        source_is_directory = trailing_sep(stringify_path(path1)) or await self._isdir(
            path1
        )
        destination_parent = self._parent(path2)
        path1 = self._to_operator_path(path1)
        path2 = self._to_operator_path(path2)
        capability = self.async_fs.capability()
        # fsspec expands recursive copies into both files and directories,
        # while OpenDAL's copy operation is intentionally file-only.
        if source_is_directory:
            if capability.create_dir:
                try:
                    await self.async_fs.create_dir(self._directory_path(path2))
                except _OPENDAL_ERRORS as err:
                    raise _to_os_error(err, path2) from err
                self.invalidate_cache(destination_parent)
            return
        if capability.copy:
            try:
                await self.async_fs.copy(path1, path2)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path1) from err
        else:
            data = await self._read(path1)
            try:
                await self.async_fs.write(path2, data)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path2) from err
        self.invalidate_cache(destination_parent)

    async def _read(self, path: str, **kwargs):
        try:
            return await self.async_fs.read(path, **kwargs)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs
    ):
        """Get file content as bytes (async implementation)."""
        path = self._to_operator_path(path)
        if start is None and end is None:
            return await self._read(path)

        size = None
        negative_index_size = 0
        if (start is not None and start < 0) or (end is not None and end < 0):
            try:
                info = await self.async_fs.stat(path)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path) from err
            size = info.content_length
            negative_index_size = size

        if start is None:
            start = 0
        elif start < 0:
            start = max(0, negative_index_size + start)

        if end is None:
            if size is not None:
                end = size
        elif end < 0:
            end = negative_index_size + end

        if end is None:
            if start == 0:
                return await self._read(path)
            return await self._read(path, offset=start)

        if not (length := _range_length(start, end)):
            return b""
        return await self._read(path, offset=start, size=length)

    async def _get_file(
        self,
        rpath,
        lpath,
        callback=DEFAULT_CALLBACK,
        block_size: int | None = None,
        **kwargs,
    ) -> None:
        """Download a remote file to a local path."""
        block_size = self.blocksize if block_size is None else block_size
        lpath = os.fspath(lpath)
        if os.path.isdir(lpath):
            return

        info = await self._info(rpath)
        rpath = self._to_operator_path(rpath)
        callback.set_size(info["size"])
        try:
            reader = await self.async_fs.open(rpath, "rb")
            try:
                with open(lpath, "wb") as target:
                    while chunk := await reader.read(block_size):
                        callback.relative_update(target.write(chunk))
            finally:
                await reader.close()
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, rpath) from err

    async def _put_file(
        self,
        lpath,
        rpath,
        mode="overwrite",
        block_size: int | None = None,
        **kwargs,
    ) -> None:
        """Upload a local file to a remote path."""
        block_size = self.blocksize if block_size is None else block_size
        callback = kwargs.pop("callback", DEFAULT_CALLBACK)
        lpath = os.fspath(lpath)
        if os.path.isdir(lpath):
            return

        if mode == "create" and await self._exists(rpath):
            raise FileExistsError(rpath)

        destination_parent = self._parent(rpath)
        rpath = self._to_operator_path(rpath)
        callback.set_size(os.path.getsize(lpath))
        try:
            writer = await self.async_fs.open(
                rpath, "wb", **self._writer_options(self.async_fs, {}, False)
            )
            try:
                with open(lpath, "rb") as source:
                    while chunk := source.read(block_size):
                        await writer.write(chunk)
                        callback.relative_update(len(chunk))
            finally:
                await writer.close()
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, rpath) from err
        self.invalidate_cache(destination_parent)

    async def _pipe_file(
        self, path: str, value: bytes, mode: str = "overwrite", **kwargs
    ) -> None:
        """Write bytes into file (async implementation)."""
        exclusive = mode == "create"
        if_not_exists = _if_not_exists(self.async_fs, exclusive)
        if exclusive and not if_not_exists and await self._exists(path):
            raise FileExistsError(path)
        parent = self._parent(path)
        path = self._to_operator_path(path)
        try:
            await self.async_fs.write(path, value, if_not_exists=if_not_exists)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path, exclusive=exclusive) from err
        self.invalidate_cache(parent)

    async def _opendal_rename(self, source: str, target: str) -> None:
        source = self._to_operator_path(source)
        target = self._to_operator_path(target)
        try:
            await self.async_fs.rename(source, target)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, source) from err

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_options=None,
        **kwargs: Any,
    ) -> OpendalBufferedFile:
        """Open a file for reading or writing"""
        path = self._strip_protocol(path)
        operator_path = self._to_operator_path(path)
        # Match Python/fsspec's eager exclusive-create contract.  Backends with
        # conditional writes still enforce atomicity when the upload commits.
        if mode == "xb":
            try:
                if self.operator.exists(operator_path):
                    raise FileExistsError(path)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path) from err
        return OpendalBufferedFile(
            self,
            path,
            mode,
            block_size,
            autocommit,
            cache_options=cache_options,
            **kwargs,
        )

    async def open_async(self, path, mode="rb", **kwargs):
        if "b" not in mode or kwargs.get("compression"):
            raise ValueError

        path = self._strip_protocol(path)
        operator_path = self._to_operator_path(path)

        try:
            if mode == "xb" and await self.async_fs.exists(operator_path):
                raise FileExistsError(path)

            size = None
            if mode == "rb":
                info = await self.async_fs.stat(operator_path)
                size = info.content_length

            file = OpendalAsyncBufferedFile(self, path, mode, size=size, **kwargs)

            if mode == "ab":
                try:
                    info = await self.async_fs.stat(operator_path)
                    file.loc = info.content_length
                except NotFound:
                    file.loc = 0
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

        return file

    async def _modified(self, path: str):
        """Get modified time (async version)"""
        path = self._to_operator_path(path)
        try:
            info = await self.async_fs.stat(path)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        return info.last_modified

    modified = sync_wrapper(_modified)

    def checksum(self, path: str) -> int:
        """Return an fsspec checksum token for the current file version."""
        info = self.info(path, refresh=True)
        etag = info.get("etag")
        if etag is not None:
            # OpenDAL preserves backend ETags as opaque strings.  Tokenization
            # only adapts that value to fsspec's integer checksum interface.
            return int(tokenize(etag), 16)

        # Match AbstractFileSystem.checksum for backends without ETags.  This
        # remains a metadata-only token and lets fsspec consumers use services
        # such as memory and fs.
        return int(tokenize(info), 16)

    def mv(
        self,
        path1,
        path2,
        recursive: bool = False,
        maxdepth: int | None = None,
        **kwargs,
    ):
        if (
            isinstance(path1, str)
            and isinstance(path2, str)
            and not recursive
            and maxdepth is None
            and not has_magic(path1)
        ):
            destination_is_directory = trailing_sep(path2) or self.isdir(path2)
            src = self._to_operator_path(path1)
            dst = self._to_operator_path(path2)
            if destination_is_directory:
                base = src.rstrip("/").split("/")[-1]
                dst = dst.rstrip("/") + "/" + base
            try:
                self.operator.rename(src, dst)
            except Unsupported:
                pass
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, src) from err
            else:
                self.invalidate_cache(path1)
                self.invalidate_cache(path2)
                return None
        return super().mv(
            path1, path2, recursive=recursive, maxdepth=maxdepth, **kwargs
        )

    def invalidate_cache(self, path: str | None = None):
        if path is None:
            self.dircache.clear()
            super().invalidate_cache(path)
            return

        stripped = self._to_operator_path(path).rstrip("/")
        current = stripped
        while True:
            self.dircache.pop(current, None)
            if not current:
                break
            current = posixpath.dirname(current)
        prefix = stripped + "/"
        for key in list(self.dircache):
            if key.startswith(prefix):
                self.dircache.pop(key, None)
        super().invalidate_cache(stripped)
