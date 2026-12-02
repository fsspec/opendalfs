from __future__ import annotations

import os
import re
from threading import Lock
from typing import Any

from fsspec.utils import stringify_path

from .._fs import _build_operator, _Operator
from ..errors import BucketScopeError, UnsupportedOperationError
from .base import ServiceFileSystem, _rename_option

_NAMESPACES = ("ipfs", "ipns")
_URL_PATTERN = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*)://(.*)")
_ROOT_PATTERN = re.compile(r"/?(ipfs|ipns)/(.+)")


class _IPFSPath(str):
    """Keep the ipfs:// or ipns:// namespace that fsspec strips from a URL."""

    namespace: str | None

    def __new__(cls, path: str, namespace: str | None = None):
        value = super().__new__(cls, path)
        value.namespace = namespace
        return value


def _parse_root(root: str) -> tuple[str, str]:
    """Split an OpenDAL ipfs root into its namespace and content address."""
    match = _ROOT_PATTERN.fullmatch(stringify_path(root).strip())
    if match is None:
        raise ValueError(f"IPFS root must start with /ipfs/ or /ipns/, got {root!r}")
    namespace, address = match.group(1), match.group(2).strip("/")
    if not address:
        raise ValueError(f"IPFS root {root!r} has no CID or IPNS name")
    return namespace, address


class IPFSFileSystem(ServiceFileSystem):
    """IPFS and IPNS content read through an IPFS HTTP gateway.

    OpenDAL's ipfs service requires a ``root`` of ``/ipfs/<cid>`` or
    ``/ipns/<name>``, so a URL authority is that CID or IPNS name. An
    ``ipns://`` URL selects the IPNS namespace; other forms use ``ipfs``.
    Filesystems are read-only because the service supports stat, read, and
    list only.
    """

    service = "ipfs"
    protocol = ("ipfs", "ipns")

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        for alias, name in (
            ("gateway_addr", "endpoint"),
            ("default_block_size", "block_size"),
        ):
            _rename_option(prepared, alias, name)

        if not prepared.get("endpoint"):
            if gateway := os.environ.get("IPFS_GATEWAY"):
                prepared["endpoint"] = gateway
            else:
                raise ValueError(
                    "IPFS adapters need a gateway: pass endpoint= or gateway_addr=, "
                    "or set IPFS_GATEWAY"
                )
        return prepared

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, _IPFSPath):
            return path
        if isinstance(path, list):
            return super()._strip_protocol(path)

        raw = stringify_path(path)
        namespace = None
        if match := _URL_PATTERN.fullmatch(raw):
            candidate = match.group(1).lower()
            namespace = candidate if candidate in _NAMESPACES else None
            raw = match.group(2)
        return _IPFSPath(raw.strip("/"), namespace)

    @classmethod
    def _parent(cls, path):
        stripped = cls._strip_protocol(path)
        parent = super()._parent(stripped)
        if parent and isinstance(stripped, _IPFSPath):
            return _IPFSPath(parent, stripped.namespace)
        return parent

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        self._operator_args = args
        self._operator_kwargs = kwargs
        self._operators_lock = Lock()
        root = kwargs.pop("root", None)
        self._pinned_scope = _parse_root(root) if root else None
        if self._pinned_scope is None:
            self._operators: dict[tuple[str, str], _Operator] | None = {}
        else:
            namespace, address = self._pinned_scope
            self._operators = None
            self._handle = _build_operator(
                self.service,
                *args,
                retries=self.retries,
                root=f"/{namespace}/{address}",
                **kwargs,
            )

    @property
    def _default_namespace(self) -> str:
        protocol = self.protocol
        if isinstance(protocol, str) and protocol in _NAMESPACES:
            return protocol
        return _NAMESPACES[0]

    def _split_scope(self, path: str) -> tuple[str, str, str]:
        """Split a path into its namespace, content address, and key."""
        stripped = self._strip_protocol(path)
        body = stripped.rstrip("/")
        if (pinned := self._pinned_scope) is None:
            namespace = stripped.namespace or self._default_namespace
            address = body.partition("/")[0]
            if not address:
                raise UnsupportedOperationError(
                    "IPFS operators are content-addressed; specify a CID path "
                    f"such as `{self.protocol[0]}://bafy.../file`"
                )
            key = body.partition("/")[2]
        else:
            namespace, address = pinned
            if stripped.namespace not in (None, namespace):
                raise BucketScopeError(
                    f"{stripped.namespace}:// paths are outside the configured "
                    f"/{namespace}/{address} scope"
                )
            if body == address:
                key = ""
            elif body.startswith(f"{address}/"):
                key = body[len(address) + 1 :]
            elif stripped.namespace is not None:
                raise BucketScopeError(
                    f"{body!r} is outside the configured /{namespace}/{address} scope"
                )
            else:
                key = body
        if key and stringify_path(path).endswith("/"):
            key += "/"
        return namespace, address, key

    def _to_operator_path(self, path: str) -> str:
        return self._split_scope(path)[2]

    def _path_prefix(self, path: str) -> str:
        return f"{self._split_scope(path)[1]}/"

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        namespace, address, key = self._split_scope(path)
        if self._operators is None:
            return self._handle, key
        scope = (namespace, address)
        with self._operators_lock:
            handle = self._operators.get(scope)
            if handle is None:
                handle = _build_operator(
                    self.service,
                    *self._operator_args,
                    retries=self.retries,
                    root=f"/{namespace}/{address}",
                    **self._operator_kwargs,
                )
                self._operators[scope] = handle
        return handle, key

    async def _glob(self, path, maxdepth=None, **kwargs):
        if self._pinned_scope is not None:
            # fsspec splits glob patterns before opening them, which drops the
            # configured scope. Resolve the scope while the original path lasts.
            _namespace, address, key = self._split_scope(path)
            path = f"{address}/{key}" if key else address
        return await super(ServiceFileSystem, self)._glob(
            path, maxdepth=maxdepth, **kwargs
        )

    def unstrip_protocol(self, name: str) -> str:
        namespace, address, key = self._split_scope(name)
        path = f"{address}/{key}" if key else address
        if namespace != self._default_namespace or isinstance(self.protocol, tuple):
            protocol = namespace
        else:
            protocol = self.protocol
        return f"{protocol}://{path}"


class OpendalIPFSFileSystem(IPFSFileSystem):
    protocol = "opendal+ipfs"
