from __future__ import annotations

from threading import Lock
from typing import Any, ClassVar

from fsspec.utils import stringify_path

from .._fs import _URI_SCHEME_RE, OpendalFileSystem, _build_operator, _Operator
from ..errors import BucketScopeError, UnsupportedOperationError


class _AuthorityPath(str):
    """Keep the explicit authority when fsspec strips the URL before opening it."""

    authority: str

    def __new__(cls, path: str, authority: str = ""):
        value = super().__new__(cls, path)
        value.authority = authority
        return value


class ServiceFileSystem(OpendalFileSystem):
    """A filesystem configured for one OpenDAL service."""

    service: ClassVar[str]
    protocol: ClassVar[str | tuple[str, ...]]
    authority_option: ClassVar[str | None] = None
    option_aliases: ClassVar[tuple[tuple[str, str], ...]] = ()
    anon_option: ClassVar[tuple[str, str] | None] = None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        options = self.prepare_options(kwargs)
        super().__init__(self.service, *args, **options)

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        """Prepare filesystem options before constructing OpenDAL operators."""
        prepared = dict(options)
        _rename_option(prepared, "default_block_size", "block_size")
        for alias, name in cls.option_aliases:
            _rename_option(prepared, alias, name)
        if cls.anon_option is not None and prepared.pop("anon", False):
            name, value = cls.anon_option
            _set_option(prepared, name, value, "anon")
        return prepared

    @classmethod
    def _accepted_schemes(cls) -> set[str]:
        schemes = {cls.service, f"opendal+{cls.service}"}
        for base in cls.__mro__:
            if base is ServiceFileSystem:
                break
            proto = getattr(base, "protocol", None)
            if isinstance(proto, str):
                schemes.add(proto)
            elif isinstance(proto, tuple):
                schemes.update(proto)
        return schemes

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        option = self.authority_option
        self._pinned_authority = kwargs.get(option) if option is not None else None
        self._operator_args = args
        self._operator_kwargs = kwargs
        self._operators: dict[str, _Operator] | None = None
        self._operators_lock = Lock()
        if option is None or option in kwargs:
            super()._init_operator(*args, **kwargs)
        else:
            self._operators = {}

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, _AuthorityPath):
            return path
        if isinstance(path, list):
            return super()._strip_protocol(path)

        path = stringify_path(path)
        if cls.authority_option is None:
            stripped = super()._strip_protocol(path).lstrip("/")
            return f"/{stripped}" if stripped else ""

        if prefix := _URI_SCHEME_RE.match(path):
            scheme = prefix.group(1).lower()
            if scheme not in cls._accepted_schemes():
                raise BucketScopeError(
                    f"URL scheme {scheme!r} does not match {cls.__name__}"
                )
            stripped = path[prefix.end() :]
            authority = stripped.partition("/")[0]
            return _AuthorityPath(stripped.strip("/"), authority)
        return super()._strip_protocol(path).lstrip("/")

    @classmethod
    def _parent(cls, path):
        path = cls._strip_protocol(path)
        parent = super()._parent(path)
        if parent and isinstance(path, _AuthorityPath):
            # fsspec creates URL parents before it opens files for writing.
            return _AuthorityPath(parent, path.authority)
        return parent

    def _split_authority(self, path: str) -> tuple[str, str]:
        stripped = self._strip_protocol(path)
        authority, _, key = stripped.partition("/")
        pinned = self._pinned_authority
        if pinned is not None:
            explicit = getattr(stripped, "authority", "")
            if explicit and explicit != pinned:
                raise BucketScopeError(
                    f"URL authority {explicit!r} is outside the configured {pinned!r} scope"
                )
            if authority != pinned:
                key = stripped
            authority = pinned

        if key and stringify_path(path).endswith("/"):
            key += "/"
        return authority, key

    def _to_operator_path(self, path: str) -> str:
        if self.authority_option is None:
            return super()._to_operator_path(path)
        return self._split_authority(path)[1]

    def _path_prefix(self, path: str) -> str:
        if self.authority_option is None:
            return "/"
        authority, _ = self._split_authority(path)
        return f"{authority}/" if authority else ""

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        if self._operators is None or self.authority_option is None:
            return super()._resolve_operator(path)
        authority, key = self._split_authority(path)
        if not authority:
            protocol = (
                self.protocol if isinstance(self.protocol, str) else self.protocol[0]
            )
            raise UnsupportedOperationError(
                "OpenDAL operators are bucket-scoped; specify a bucket path "
                f"such as `{protocol}://bucket/`"
            )
        with self._operators_lock:
            handle = self._operators.get(authority)
            if handle is None:
                handle = _build_operator(
                    self.service,
                    context=self._operator_context,
                    layers=self._operator_layers,
                    **self._operator_kwargs,
                    **{self.authority_option: authority},
                )
                self._operators[authority] = handle
        return handle, key

    async def _glob(self, path, maxdepth=None, **kwargs):
        if self._pinned_authority is not None:
            # fsspec splits glob patterns into directory prefixes and matching
            # keys. Resolve the scope before those operations lose the URL.
            authority, key = self._split_authority(path)
            path = f"{authority}/{key}"
        return await super()._glob(path, maxdepth=maxdepth, **kwargs)

    def unstrip_protocol(self, name: str) -> str:
        if self.authority_option is None:
            return super(OpendalFileSystem, self).unstrip_protocol(
                self._strip_protocol(name)
            )
        authority, key = self._split_authority(name)
        path = f"{authority}/{key}" if key else authority
        return super(OpendalFileSystem, self).unstrip_protocol(path)


def _rename_option(options: dict[str, Any], alias: str, name: str) -> None:
    if alias not in options:
        return
    value = options.pop(alias)
    if name in options and options[name] != value:
        raise ValueError(f"Conflicting values for {alias!r} and {name!r}")
    options[name] = value


def _set_option(options: dict[str, Any], name: str, value: Any, alias: str) -> None:
    if name in options and options[name] != value:
        raise ValueError(f"Conflicting values for {alias!r} and {name!r}")
    options[name] = value
