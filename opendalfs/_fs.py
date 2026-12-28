from __future__ import annotations

import copy
import errno
import logging
import os
import posixpath
import re
from asyncio import AbstractEventLoop
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from glob import has_magic
from typing import Any, ClassVar, Unpack

from fsspec.asyn import AsyncFileSystem, _run_coros_in_chunks, sync_wrapper
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.implementations.local import trailing_sep
from fsspec.utils import stringify_path, tokenize
from opendal import AsyncOperator, Operator
from opendal.config import ContextConfig, LayerConfig, RetryLayerConfig
from opendal.exceptions import (
    NotADirectory,
    NotFound,
    RangeNotSatisfied,
    Unexpected,
    Unsupported,
)
from opendal.options import ReadKwargs, WriteKwargs

from ._file import (
    OpendalAsyncBufferedFile,
    OpendalBufferedFile,
    _can_multi_write,
    _if_not_exists,
    _range_length,
)
from ._options import OpendalFSOptions
from .errors import _OPENDAL_ERRORS, UnsupportedOperationError, _to_os_error

logger = logging.getLogger("opendalfs")


@dataclass(frozen=True)
class _Operator:
    async_op: AsyncOperator
    sync_op: Operator


_URI_SCHEME_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*)://")

_DEFAULT_LAYERS: tuple[LayerConfig, ...] = (
    RetryLayerConfig(name="retry", max_times=5),
)
_DEFAULT_WRITE_OPTIONS: WriteKwargs = {"concurrent": 8}


def _validate_block_size(block_size: int | None) -> int | None:
    if block_size is not None and (
        isinstance(block_size, bool)
        or not isinstance(block_size, int)
        or block_size <= 0
    ):
        raise ValueError("block_size must be a positive integer")
    return block_size


def _build_operator(
    target: str,
    *,
    context: ContextConfig | None = None,
    layers: Sequence[LayerConfig] | None = None,
    **kwargs: Any,
) -> _Operator:
    try:
        if _URI_SCHEME_RE.match(target):
            if context is not None or layers is not None:
                raise ValueError(
                    "Cannot combine context or layers with an OpenDAL URI; "
                    "configure them in the URI query string"
                )
            async_op = AsyncOperator.from_uri(target, **kwargs)
        else:
            effective_layers = _DEFAULT_LAYERS if layers is None else layers
            config: Any = {"scheme": target, **kwargs}
            async_op = AsyncOperator.from_config(
                config,
                context=context,
                layers=effective_layers or None,
            )
        return _Operator(async_op, async_op.to_operator())
    except _OPENDAL_ERRORS as err:
        raise _to_os_error(err) from err


class OpendalFileSystem(AsyncFileSystem):
    """OpenDAL implementation of fsspec AsyncFileSystem.

    This implementation provides both synchronous and asynchronous access to
    various storage backends supported by OpenDAL.
    """

    protocol: ClassVar[str | tuple[str, ...]] = "opendal"
    async_impl = True
    _default_block_size: int | None = None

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
        block_size: int | None = None,
        read_options: ReadKwargs | None = None,
        write_options: WriteKwargs | None = None,
        context: ContextConfig | None = None,
        layers: Sequence[LayerConfig] | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize OpendalFileSystem.

        Parameters
        ----------
        scheme : str
            An OpenDAL service scheme (e.g., ``'s3'``, ``'memory'``) or a
            trusted OpenDAL operator URI (e.g., ``'s3://bucket/root?region=us-east-1'``)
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
        block_size : int, optional
            Default buffer and transfer block size in bytes for opened files
            and file transfers
        read_options : ReadKwargs, optional
            Default OpenDAL read options (e.g., ``chunk``, ``concurrent``,
            ``prefetch``, ``gap``) applied to read operations; overridable per
            call via ``read_options=``
        write_options : WriteKwargs, optional
            Default OpenDAL write options (e.g., ``concurrent``, ``chunk``,
            ``content_type``, ``cache_control``, ``user_metadata``). Defaults
            to ``None``, which applies ``{"concurrent": 8}``. Pass ``{}`` to
            disable default write options, or a mapping to replace them.
            Overridable per call via ``write_options=``
        context : ContextConfig, optional
            Per-operator OpenDAL runtime context (e.g., HTTP proxy and timeouts)
        layers : Sequence[LayerConfig], optional
            Ordered OpenDAL layer configurations applied from innermost to
            outermost. Defaults to ``None``, which applies a default retry
            layer (``max_times=5``) for non-URI construction. Pass ``()`` to
            disable default layers, or an explicit sequence to replace them.
            When ``scheme`` is an OpenDAL URI, configure layers in the URI
            query string instead.
        **kwargs : dict
            Service-specific options (or URI query overrides when ``scheme`` is a URI)
        """
        if not isinstance(scheme, str) or not scheme.strip():
            raise ValueError("scheme must be a non-empty string or OpenDAL URI")
        _validate_block_size(block_size)
        if read_options is not None and not isinstance(read_options, Mapping):
            raise TypeError("read_options must be a mapping of OpenDAL read options")
        if write_options is not None and not isinstance(write_options, Mapping):
            raise TypeError("write_options must be a mapping of OpenDAL write options")
        if layers is not None and isinstance(layers, (str, bytes)):
            raise TypeError(
                "layers must be a sequence of layer config mappings; "
                "use an OpenDAL URI for string layer configuration"
            )
        self._init_adapter(
            *args,
            asynchronous=asynchronous,
            loop=loop,
            batch_size=batch_size,
            use_listings_cache=use_listings_cache,
            listings_expiry_time=listings_expiry_time,
            max_paths=max_paths,
            block_size=block_size,
            read_options=read_options,
            write_options=write_options,
        )
        self._target = scheme
        if match := _URI_SCHEME_RE.match(scheme):
            self.scheme = match.group(1).lower()
        else:
            self.scheme = scheme.strip().lower()
        self._operator_context = copy.deepcopy(context) if context is not None else None
        self._operator_layers: tuple[LayerConfig, ...] | None = (
            tuple(copy.deepcopy(layer) for layer in layers)
            if layers is not None
            else None
        )
        self._init_operator(*args, **kwargs)

    @classmethod
    def from_uri(cls, uri: str, **kwargs: Any) -> OpendalFileSystem:
        """Create an ``OpendalFileSystem`` from a trusted OpenDAL operator URI.

        The URI follows OpenDAL's unified operator configuration format
        (service options, ``context.<name>.<field>``, ``layers``, and
        ``layer.<name>.<field>``). The URI path sets the operator root.
        Additional ``**kwargs`` may supply fsspec/I/O options (such as
        ``block_size``, ``read_options``, ``write_options``, or
        ``asynchronous``) as well as URI query overrides; ``context`` and
        ``layers`` must be configured in the URI itself.
        """
        if cls is not OpendalFileSystem:
            raise TypeError(
                "Use OpendalFileSystem.from_uri() or opendalfs.from_uri() "
                "to construct a filesystem from an OpenDAL URI"
            )
        if not isinstance(uri, str) or not _URI_SCHEME_RE.match(uri):
            raise ValueError(
                "uri must be a valid OpenDAL URI with a scheme "
                "(for example 's3://bucket/root')"
            )
        return cls(uri, **kwargs)

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        self._handle = _build_operator(
            self._target,
            context=self._operator_context,
            layers=self._operator_layers,
            **kwargs,
        )

    def _single_handle(self) -> _Operator:
        handle = getattr(self, "_handle", None)
        if handle is None:
            raise UnsupportedOperationError(
                f"{type(self).__name__} routes paths dynamically across multiple "
                "operators; pin the scope in the constructor to access a single operator"
            )
        return handle

    @property
    def async_fs(self) -> AsyncOperator:
        return self._single_handle().async_op

    @property
    def operator(self) -> Operator:
        return self._single_handle().sync_op

    def _init_adapter(self, *args: Any, **options: Unpack[OpendalFSOptions]) -> None:
        block_size = options.pop("block_size", None)
        self._default_block_size = block_size
        if block_size is not None:
            self.blocksize = block_size
        read_options = options.pop("read_options", None)
        write_options = options.pop("write_options", None)
        self._default_read_options: dict[str, Any] = (
            dict(copy.deepcopy(read_options)) if read_options is not None else {}
        )
        self._default_write_options: dict[str, Any] = (
            dict(_DEFAULT_WRITE_OPTIONS)
            if write_options is None
            else dict(copy.deepcopy(write_options))
        )
        self._cache_generation = 0
        super().__init__(*args, **options)

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, list):
            return [cls._strip_protocol(item) for item in path]
        return super()._strip_protocol(path).lstrip("/")

    def unstrip_protocol(self, name: str) -> str:
        protos = (self.protocol,) if isinstance(self.protocol, str) else self.protocol
        for protocol in protos:
            if name.startswith(f"{protocol}://"):
                return name
        return f"{protos[0]}:///{self._strip_protocol(name)}"

    def _read_options(
        self,
        override: Mapping[str, Any] | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Build OpenDAL read options by merging defaults with per-call overrides."""
        if override is not None and not isinstance(override, Mapping):
            raise TypeError("read_options must be a mapping of OpenDAL read options")
        options = dict(self._default_read_options)
        if override:
            options.update(override)
        options.update(extra)
        return options

    def _write_options(
        self,
        operator: AsyncOperator | Operator,
        override: Mapping[str, Any] | None = None,
        *,
        exclusive: bool = False,
        **extra: Any,
    ) -> dict[str, Any]:
        """Build OpenDAL write options by merging defaults with per-call overrides."""
        if override is not None and not isinstance(override, Mapping):
            raise TypeError("write_options must be a mapping of OpenDAL write options")
        options = dict(self._default_write_options)
        if override:
            options.update(override)
        options.update(extra)
        if _if_not_exists(operator, exclusive):
            options["if_not_exists"] = True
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
        normalized = re.sub(r"/+", "/", self._strip_protocol(path)).lstrip("/")
        if path.endswith("/"):
            return self._directory_path(normalized)
        return normalized

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        return self._handle, self._to_operator_path(path)

    def _path_prefix(self, path: str) -> str:
        """Prefix that maps an operator entry back to its fsspec namespace."""
        return ""

    # Async implementations using Rust's async methods directly
    #
    def _cache_listing(
        self, cache_path: str, entries: list[dict[str, Any]], generation: int
    ) -> None:
        if self._cache_generation == generation:
            self.dircache[cache_path] = entries

    async def _stat_empty_ls(
        self,
        operator: AsyncOperator,
        operator_path: str,
        directory_path: str,
        prefix: str,
    ) -> list[dict[str, Any]]:
        if operator_path.endswith("/"):
            await operator.stat(directory_path)
            return []
        try:
            metadata = await operator.stat(operator_path)
        except NotFound:
            await operator.stat(directory_path)
            return []
        info = self._info_from_metadata(prefix + operator_path, metadata)
        return [info] if info["type"] != "directory" else []

    async def _ls(self, path: str, detail=True, **kwargs):
        """List contents of path"""
        handle, operator_path = self._resolve_operator(path)
        prefix = self._path_prefix(path)
        cache_path = (prefix + operator_path).rstrip("/")
        refresh = bool(kwargs.pop("refresh", False))

        if not refresh and cache_path in self.dircache:
            cached = self.dircache[cache_path]
            single_file = (
                len(cached) == 1
                and cached[0]["name"] == cache_path
                and cached[0]["type"] != "directory"
            )
            if not (operator_path.endswith("/") and single_file):
                return cached if detail else [info["name"] for info in cached]

        generation = self._cache_generation
        out: list[dict[str, Any]] = []
        directory_path = self._directory_path(operator_path)
        try:
            try:
                lister = await handle.async_op.list(directory_path)
                async for entry in lister:
                    info = self._info_from_metadata(prefix + entry.path, entry.metadata)
                    # Some OpenDAL backends include the listed directory itself.  fsspec's
                    # ``ls`` contract only returns its children.
                    is_listed_directory = (
                        info["type"] == "directory"
                        and info["name"].rstrip("/") == cache_path
                    )
                    if not is_listed_directory:
                        out.append(info)
            except (NotFound, NotADirectory):
                if operator_path.endswith("/"):
                    raise

            if not out and operator_path:
                out = await self._stat_empty_ls(
                    handle.async_op, operator_path, directory_path, prefix
                )
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

        self._cache_listing(cache_path, out, generation)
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
        handle, operator_path = self._resolve_operator(path)
        prefix = self._path_prefix(path)
        logger.debug(f"Getting info for: {path}")

        canonical_path = (prefix + operator_path).rstrip("/")
        refresh = bool(kwargs.pop("refresh", False))
        if not refresh:
            cached = self._ls_from_cache(canonical_path)
            if cached is not None:
                exact = [info for info in cached if info["name"] == canonical_path]
                if exact and (
                    not operator_path.endswith("/") or exact[0]["type"] == "directory"
                ):
                    return exact[0]
                if not exact:
                    return {"name": canonical_path, "size": 0, "type": "directory"}

        try:
            try:
                info = await handle.async_op.stat(operator_path)
            except NotFound as err:
                missing = err
            else:
                return self._info_from_metadata(prefix + operator_path, info)

            directory_path = self._directory_path(operator_path)
            if operator_path and not operator_path.endswith("/"):
                with suppress(NotFound):
                    info = await handle.async_op.stat(directory_path)
                    return self._info_from_metadata(prefix + operator_path, info)

            with suppress(NotFound):
                lister = await handle.async_op.list(directory_path, limit=1)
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

        handle, operator_path = self._resolve_operator(path)
        if not handle.async_op.capability().create_dir:
            return

        try:
            await handle.async_op.create_dir(self._directory_path(operator_path))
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
        handle, operator_path = self._resolve_operator(path)
        try:
            await handle.async_op.delete(self._directory_path(operator_path))
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        self.invalidate_cache(path)

    rmdir = sync_wrapper(_rmdir)

    async def _rm_file(self, path: str, **kwargs) -> None:
        """Remove file"""
        dir_hint = trailing_sep(stringify_path(path))
        try:
            info = await self._info(path, refresh=True)
        except FileNotFoundError:
            if dir_hint:
                raise
            info = None

        if dir_hint and info is not None and info["type"] != "directory":
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", path)

        handle, operator_path = self._resolve_operator(path)
        operator_path = operator_path.rstrip("/")
        operator_path = (
            self._directory_path(operator_path)
            if dir_hint or (info is not None and info["type"] == "directory")
            else operator_path
        )
        try:
            await handle.async_op.delete(operator_path)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        self.invalidate_cache(path)

    async def _rm_target(self, path: str, *, ignore_missing: bool = False) -> None:
        try:
            await self._rm_file(path)
        except FileNotFoundError:
            if not ignore_missing:
                raise

    async def _expand_rm_item(
        self, item: Any, *, recursive: bool, maxdepth: int | None
    ) -> list[tuple[str, bool]]:
        raw = stringify_path(item)
        if not trailing_sep(raw):
            expanded = await self._expand_path(
                item, recursive=recursive, maxdepth=maxdepth
            )
            return [(exp, False) for exp in expanded]
        if not recursive:
            return [(raw, False)]
        root_info = await self._info(raw, refresh=True)
        if root_info["type"] != "directory":
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", raw)
        found = await self._find(raw, maxdepth=maxdepth, withdirs=True, detail=False)
        root_stripped = self._strip_protocol(raw).rstrip("/")
        entries: list[tuple[str, bool]] = []
        for found_path in found:
            is_root = found_path.rstrip("/") == root_stripped
            entry = self._directory_path(found_path) if is_root else found_path
            entries.append((entry, is_root))
        return entries

    async def _rm(
        self,
        path,
        recursive: bool = False,
        batch_size: int | None = None,
        **kwargs,
    ):
        """Remove files or directories, validating scope before expansion."""
        maxdepth = kwargs.pop("maxdepth", None)
        raw_paths = [path] if isinstance(path, str) else list(path)
        for item in raw_paths:
            self._resolve_operator(item)

        targets: list[tuple[str, bool]] = []
        seen: set[tuple[str, bool]] = set()
        for item in raw_paths:
            for entry, ignore_missing in await self._expand_rm_item(
                item, recursive=recursive, maxdepth=maxdepth
            ):
                key = (entry, trailing_sep(entry))
                if key not in seen:
                    seen.add(key)
                    targets.append((entry, ignore_missing))

        by_depth: dict[int, list[tuple[str, bool]]] = {}
        for target, ignore_missing in targets:
            depth = target.rstrip("/").count("/")
            by_depth.setdefault(depth, []).append((target, ignore_missing))

        effective_batch = self.batch_size if batch_size is None else batch_size
        for depth in sorted(by_depth, reverse=True):
            await _run_coros_in_chunks(
                [
                    self._rm_target(target, ignore_missing=ignore_missing)
                    for target, ignore_missing in by_depth[depth]
                ],
                batch_size=effective_batch,
            )

    async def _stream_copy(
        self,
        source: _Operator,
        source_path: str,
        path1: str,
        target: _Operator,
        target_path: str,
        path2: str,
    ) -> None:
        active_path = path1
        try:
            read_opts = self._read_options()
            write_opts = self._write_options(target.async_op)
            if not _can_multi_write(target.async_op):
                data = await source.async_op.read(source_path, **read_opts)
                active_path = path2
                await target.async_op.write(target_path, data, **write_opts)
                return

            reader = await source.async_op.open(source_path, "rb", **read_opts)
            try:
                active_path = path2
                writer = await target.async_op.open(target_path, "wb", **write_opts)
                while True:
                    active_path = path1
                    chunk = await reader.read(self.blocksize)
                    if not chunk:
                        break
                    active_path = path2
                    await writer.write(chunk)
                active_path = path2
                await writer.close()
            finally:
                active_path = path1
                await reader.close()
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, active_path) from err

    async def _cp_file(self, path1: str, path2: str, **kwargs) -> None:
        """Copy file from path1 to path2."""
        source_info = await self._info(path1)
        source, source_path = self._resolve_operator(path1)
        target, target_path = self._resolve_operator(path2)
        # fsspec includes directories in recursive copies.
        if source_info["type"] == "directory":
            if target.async_op.capability().create_dir:
                try:
                    await target.async_op.create_dir(self._directory_path(target_path))
                except _OPENDAL_ERRORS as err:
                    raise _to_os_error(err, path2) from err
                self.invalidate_cache(path2)
            return
        if source is target and source.async_op.capability().copy:
            try:
                await source.async_op.copy(source_path, target_path)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path1) from err
        else:
            await self._stream_copy(
                source, source_path, path1, target, target_path, path2
            )
        self.invalidate_cache(path2)

    @staticmethod
    async def _read(operator: AsyncOperator, path: str, operator_path: str, **kwargs):
        try:
            return await operator.read(operator_path, **kwargs)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

    async def _cat_file_clamped(
        self,
        operator: AsyncOperator,
        path: str,
        operator_path: str,
        start: int | None,
        end: int | None,
        size: int | None = None,
        read_opts: Mapping[str, Any] | None = None,
    ) -> bytes:
        if size is None:
            try:
                info = await operator.stat(operator_path)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path) from err
            size = info.content_length

        lo = (
            0
            if start is None
            else (max(0, size + start) if start < 0 else min(size, start))
        )
        hi = (
            size if end is None else (max(0, size + end) if end < 0 else min(size, end))
        )
        if not (length := _range_length(lo, hi)):
            return b""
        base_opts = {
            k: v for k, v in (read_opts or {}).items() if k not in ("offset", "size")
        }
        if lo == 0 and length == size:
            return await self._read(operator, path, operator_path, **base_opts)
        return await self._read(
            operator, path, operator_path, **base_opts, offset=lo, size=length
        )

    async def _cat_file(
        self,
        path: str,
        start: int | None = None,
        end: int | None = None,
        *,
        read_options: ReadKwargs | None = None,
        **kwargs,
    ):
        """Get file content as bytes (async implementation)."""
        read_opts = self._read_options(read_options)
        handle, operator_path = self._resolve_operator(path)
        operator = handle.async_op
        if start is None and end is None:
            return await self._read(operator, path, operator_path, **read_opts)

        if (start is not None and start < 0) or (end is not None and end < 0):
            return await self._cat_file_clamped(
                operator, path, operator_path, start, end, read_opts=read_opts
            )

        offset = 0 if start is None else start
        if end is not None and not _range_length(offset, end):
            return b""

        try:
            if end is not None:
                return await operator.read(
                    operator_path,
                    **self._read_options(
                        read_options, offset=offset, size=end - offset
                    ),
                )
            if offset > 0:
                return await operator.read(
                    operator_path, **self._read_options(read_options, offset=offset)
                )
            return await operator.read(operator_path, **read_opts)
        except (RangeNotSatisfied, Unexpected) as err:
            # OpenDAL rejects ranges past EOF with RangeNotSatisfied (or
            # Unexpected for short HTTP 206 bodies). Clamp only when the
            # requested range actually exceeds the object size.
            try:
                info = await operator.stat(operator_path)
            except _OPENDAL_ERRORS as stat_err:
                raise _to_os_error(stat_err, path) from stat_err
            size = info.content_length
            if offset >= size or (end is not None and end > size):
                return await self._cat_file_clamped(
                    operator,
                    path,
                    operator_path,
                    start,
                    end,
                    size=size,
                    read_opts=read_opts,
                )
            raise _to_os_error(err, path) from err
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

    def _cache_recursive_listing(
        self,
        root: str,
        entries: list[dict[str, Any]],
        generation: int,
    ) -> dict[str, dict[str, Any]]:
        """Populate dircache for a recursive listing and return directory infos."""
        dirs: dict[str, dict[str, Any]] = {}
        children: dict[str, dict[str, dict[str, Any]]] = {root: {}}

        for info in entries:
            name = info["name"]
            if info["type"] == "directory":
                dirs[name] = info
                children.setdefault(name, {})

            child_info = info
            child_name = name
            while child_name != root:
                if root and not child_name.startswith(root + "/"):
                    break
                parent = self._parent(child_name)
                if parent == child_name:
                    break
                children.setdefault(parent, {})[child_name] = child_info
                if parent == root:
                    break
                parent_info = dirs.setdefault(
                    parent, {"name": parent, "size": 0, "type": "directory"}
                )
                child_name = parent
                child_info = parent_info

        for directory, mapping in children.items():
            self._cache_listing(
                directory,
                sorted(mapping.values(), key=lambda item: item["name"]),
                generation,
            )
        return dirs

    async def _list_recursive(
        self,
        handle: _Operator,
        path: str,
        operator_path: str,
        prefix: str,
        root: str,
    ) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        directory_path = self._directory_path(operator_path)
        entries: list[dict[str, Any]] = []
        root_info: dict[str, Any] | None = None
        try:
            try:
                lister = await handle.async_op.list(directory_path, recursive=True)
                async for entry in lister:
                    info = self._info_from_metadata(prefix + entry.path, entry.metadata)
                    if info["type"] == "directory" and info["name"] == root:
                        root_info = info
                    else:
                        entries.append(info)
            except (NotFound, NotADirectory):
                if operator_path.endswith("/"):
                    raise
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        return entries, root_info

    @staticmethod
    def _filter_find_prefix(
        path_prefix: str, operator_path: str, prefix: str, result: Any
    ) -> Any:
        if not prefix:
            return result
        base = path_prefix + operator_path
        if base and not base.endswith("/"):
            base += "/"
        target = base + prefix
        if isinstance(result, dict):
            return {k: v for k, v in result.items() if k.startswith(target)}
        return [name for name in result if name.startswith(target)]

    async def _find(
        self,
        path,
        maxdepth=None,
        withdirs=False,
        detail=False,
        prefix: str = "",
        **kwargs,
    ):
        handle, operator_path = self._resolve_operator(path)
        path_prefix = self._path_prefix(path)
        if maxdepth is not None or not handle.async_op.capability().list_with_recursive:
            found = await super()._find(
                path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs
            )
            return self._filter_find_prefix(path_prefix, operator_path, prefix, found)

        root = (path_prefix + operator_path).rstrip("/")
        generation = self._cache_generation
        entries, root_info = await self._list_recursive(
            handle, path, operator_path, path_prefix, root
        )

        if not entries and root_info is None:
            if operator_path:
                try:
                    info = await self._info(root)
                except FileNotFoundError:
                    return {} if detail else []
                if info["type"] != "directory":
                    result = {info["name"]: info} if detail else [info["name"]]
                    return self._filter_find_prefix(
                        path_prefix, operator_path, prefix, result
                    )
                root_info = info
            self._cache_listing(root, [], generation)
            if withdirs and root and not prefix:
                out = {
                    root: root_info or {"name": root, "size": 0, "type": "directory"}
                }
                return out if detail else [root]
            return {} if detail else []

        dirs = self._cache_recursive_listing(root, entries, generation)
        out: dict[str, dict[str, Any]] = {}
        if withdirs:
            if root:
                out[root] = root_info or {
                    "name": root,
                    "size": 0,
                    "type": "directory",
                }
            out.update(dirs)
        for info in entries:
            if withdirs or info["type"] != "directory":
                out[info["name"]] = info

        names = sorted(out)
        result = {name: out[name] for name in names} if detail else names
        return self._filter_find_prefix(path_prefix, operator_path, prefix, result)

    async def _get_file(
        self,
        rpath,
        lpath,
        callback=DEFAULT_CALLBACK,
        block_size: int | None = None,
        *,
        read_options: ReadKwargs | None = None,
        **kwargs,
    ) -> None:
        """Download a remote file to a local path."""
        read_opts = self._read_options(read_options)
        _validate_block_size(block_size)
        block_size = self.blocksize if block_size is None else block_size
        handle, operator_path = self._resolve_operator(rpath)
        lpath = os.fspath(lpath)
        if os.path.isdir(lpath):
            return

        info = await self._info(rpath)
        if info["type"] == "directory":
            os.makedirs(lpath, exist_ok=True)
            return
        callback.set_size(info["size"])
        try:
            reader = await handle.async_op.open(operator_path, "rb", **read_opts)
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
        *,
        write_options: WriteKwargs | None = None,
        **kwargs,
    ) -> None:
        """Upload a local file to a remote path."""
        _validate_block_size(block_size)
        block_size = self.blocksize if block_size is None else block_size
        callback = kwargs.pop("callback", DEFAULT_CALLBACK)
        handle, operator_path = self._resolve_operator(rpath)
        exclusive = mode == "create"
        write_opts = self._write_options(
            handle.async_op, write_options, exclusive=exclusive
        )
        lpath = os.fspath(lpath)
        if os.path.isdir(lpath):
            return

        if_not_exists = _if_not_exists(handle.async_op, exclusive)
        if exclusive and not if_not_exists and await self._exists(rpath, refresh=True):
            raise FileExistsError(rpath)

        callback.set_size(os.path.getsize(lpath))
        try:
            if not _can_multi_write(handle.async_op):
                with open(lpath, "rb") as source:
                    data = source.read()
                await handle.async_op.write(operator_path, data, **write_opts)
                callback.relative_update(len(data))
            else:
                writer = await handle.async_op.open(operator_path, "wb", **write_opts)
                with open(lpath, "rb") as source:
                    while chunk := source.read(block_size):
                        await writer.write(chunk)
                        callback.relative_update(len(chunk))
                await writer.close()
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, rpath, exclusive=exclusive) from err
        self.invalidate_cache(rpath)

    async def _pipe_file(
        self,
        path: str,
        value: bytes,
        mode: str = "overwrite",
        *,
        write_options: WriteKwargs | None = None,
        **kwargs,
    ) -> None:
        """Write bytes into file (async implementation)."""
        exclusive = mode == "create"
        handle, operator_path = self._resolve_operator(path)
        write_opts = self._write_options(
            handle.async_op, write_options, exclusive=exclusive
        )
        if_not_exists = _if_not_exists(handle.async_op, exclusive)
        if exclusive and not if_not_exists and await self._exists(path):
            raise FileExistsError(path)
        try:
            await handle.async_op.write(operator_path, value, **write_opts)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path, exclusive=exclusive) from err
        self.invalidate_cache(path)

    def _validate_open_options(
        self,
        mode: str,
        read_options: ReadKwargs | None,
        write_options: WriteKwargs | None,
    ) -> None:
        if "r" in mode:
            if write_options is not None:
                raise ValueError(
                    "write_options can only be used in write, append, or create modes"
                )
            if read_options is not None and not isinstance(read_options, Mapping):
                raise TypeError(
                    "read_options must be a mapping of OpenDAL read options"
                )
        else:
            if read_options is not None:
                raise ValueError("read_options can only be used in read modes")
            if write_options is not None and not isinstance(write_options, Mapping):
                raise TypeError(
                    "write_options must be a mapping of OpenDAL write options"
                )

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_options=None,
        *,
        read_options: ReadKwargs | None = None,
        write_options: WriteKwargs | None = None,
        **kwargs: Any,
    ) -> OpendalBufferedFile:
        """Open a file for reading or writing"""
        self._validate_open_options(mode, read_options, write_options)
        handle, operator_path = self._resolve_operator(path)
        path = self._strip_protocol(path)
        # Match Python/fsspec's eager exclusive-create contract.  Backends with
        # conditional writes still enforce atomicity when the upload commits.
        if mode == "xb":
            try:
                if handle.sync_op.exists(operator_path):
                    raise FileExistsError(path)
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path) from err
        return OpendalBufferedFile(
            self,
            path,
            mode,
            self._default_block_size if block_size is None else block_size,
            autocommit,
            cache_options=cache_options,
            handle=handle,
            operator_path=operator_path,
            read_options=read_options,
            write_options=write_options,
            **kwargs,
        )

    async def open_async(
        self,
        path: str,
        mode: str = "rb",
        *,
        read_options: ReadKwargs | None = None,
        write_options: WriteKwargs | None = None,
        **kwargs: Any,
    ) -> OpendalAsyncBufferedFile:
        """Open a binary file asynchronously without compression."""
        if "b" not in mode or kwargs.get("compression"):
            raise ValueError("open_async requires a binary mode without compression")
        if kwargs.get("autocommit") is False:
            raise ValueError("open_async does not support autocommit=False")
        self._validate_open_options(mode, read_options, write_options)

        handle, operator_path = self._resolve_operator(path)
        path = self._strip_protocol(path)

        try:
            if mode == "xb" and await handle.async_op.exists(operator_path):
                raise FileExistsError(path)

            size = None
            if mode == "rb":
                info = await handle.async_op.stat(operator_path)
                size = info.content_length

            if kwargs.get("block_size") is None:
                kwargs["block_size"] = self._default_block_size
            file = OpendalAsyncBufferedFile(
                self,
                path,
                mode,
                size=size,
                handle=handle,
                operator_path=operator_path,
                read_options=read_options,
                write_options=write_options,
                **kwargs,
            )

            if mode == "ab":
                try:
                    info = await handle.async_op.stat(operator_path)
                    file.loc = info.content_length
                except NotFound:
                    file.loc = 0
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err

        return file

    async def _modified(self, path: str, refresh: bool = False):
        """Get modified time (async version)"""
        info = await self._info(path, refresh=refresh)
        if "mtime" in info:
            return info["mtime"]
        handle, operator_path = self._resolve_operator(path)
        try:
            metadata = await handle.async_op.stat(operator_path)
        except _OPENDAL_ERRORS as err:
            raise _to_os_error(err, path) from err
        return metadata.last_modified

    modified = sync_wrapper(_modified)

    def checksum(self, path: str, refresh: bool = False) -> int:
        """Return an fsspec checksum token for the current file version."""
        info = self.info(path, refresh=refresh)
        etag = info.get("etag")
        if etag is not None:
            # OpenDAL preserves backend ETags as opaque strings.  Tokenization
            # only adapts that value to fsspec's integer checksum interface.
            return int(tokenize(etag), 16)

        # Match AbstractFileSystem.checksum for backends without ETags.  This
        # remains a metadata-only token and lets fsspec consumers use services
        # such as memory and fs.
        return int(tokenize(info), 16)

    async def _mv_file(self, path1: str, path2: str) -> None:
        source, src = self._resolve_operator(path1)
        target, dst = self._resolve_operator(path2)
        if source is target and src.rstrip("/") == dst.rstrip("/"):
            return
        if source is target and source.async_op.capability().rename:
            try:
                await source.async_op.rename(src, dst)
            except Unsupported:
                pass
            except _OPENDAL_ERRORS as err:
                raise _to_os_error(err, path1) from err
            else:
                self.invalidate_cache(path1)
                self.invalidate_cache(path2)
                return
        await self._cp_file(path1, path2)
        await self._rm_file(path1)

    def _validate_mv_pair(self, path1: str, path2: str) -> bool:
        """Validate a source/destination pair; return True when it is a no-op."""
        source, src = self._resolve_operator(path1)
        target, dst = self._resolve_operator(path2)
        src_clean = src.rstrip("/")
        dst_clean = dst.rstrip("/")
        if source is target and src_clean == dst_clean:
            return True
        if source is target and src_clean and dst_clean.startswith(src_clean + "/"):
            raise ValueError(f"Cannot move {path1!r} into its own descendant {path2!r}")
        return False

    def mv(
        self,
        path1,
        path2,
        recursive: bool = False,
        maxdepth: int | None = None,
        **kwargs,
    ):
        if recursive and maxdepth is not None:
            raise ValueError("mv does not support maxdepth with recursive=True")

        if (
            isinstance(path1, list)
            and isinstance(path2, list)
            and len(path1) == len(path2)
        ):
            filtered = [
                (p1, p2)
                for p1, p2 in zip(path1, path2, strict=True)
                if not (
                    isinstance(p1, str)
                    and isinstance(p2, str)
                    and not has_magic(p1)
                    and self._validate_mv_pair(p1, p2)
                )
            ]
            if not filtered:
                return None
            path1, path2 = [p1 for p1, _ in filtered], [p2 for _, p2 in filtered]

        if isinstance(path1, str) and isinstance(path2, str) and not has_magic(path1):
            if self._validate_mv_pair(path1, path2):
                return None
            source, src = self._resolve_operator(path1)
            target, dst = self._resolve_operator(path2)
            if (
                not recursive
                and maxdepth is None
                and source is target
                and source.sync_op.capability().rename
            ):
                if trailing_sep(path2) or self.isdir(path2):
                    dst = posixpath.join(dst, posixpath.basename(src.rstrip("/")))
                try:
                    source.sync_op.rename(src, dst)
                except Unsupported:
                    pass
                except _OPENDAL_ERRORS as err:
                    raise _to_os_error(err, path1) from err
                else:
                    self.invalidate_cache(path1)
                    self.invalidate_cache(path2)
                    return None
        return super().mv(
            path1, path2, recursive=recursive, maxdepth=maxdepth, **kwargs
        )

    def invalidate_cache(self, path: str | None = None):
        self._cache_generation += 1
        if path is None:
            self.dircache.clear()
            super().invalidate_cache(path)
            return

        stripped = (self._path_prefix(path) + self._to_operator_path(path)).rstrip("/")
        current = stripped
        while True:
            self.dircache.pop(current, None)
            if not current:
                break
            current = posixpath.dirname(current).rstrip("/")
        prefix = stripped + "/"
        for key in list(self.dircache):
            if not stripped or key.startswith(prefix):
                self.dircache.pop(key, None)
        super().invalidate_cache(stripped)


def from_uri(uri: str, **kwargs: Any) -> OpendalFileSystem:
    """Create an ``OpendalFileSystem`` from a trusted OpenDAL operator URI.

    Accepts fsspec/I/O options (such as ``block_size``, ``read_options``,
    ``write_options``, or ``asynchronous``) and URI query overrides in
    ``**kwargs``; ``context`` and ``layers`` must be configured in the URI.
    """
    return OpendalFileSystem.from_uri(uri, **kwargs)
