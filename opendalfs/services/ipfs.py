from __future__ import annotations

import os
from threading import Lock
from typing import Any

from fsspec.utils import stringify_path

from .._fs import _build_operator, _Operator
from ..errors import BucketScopeError, UnsupportedOperationError
from .base import ServiceFileSystem, _rename_option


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
        if isinstance(path, list):
            return [cls._strip_protocol(item) for item in path]
        raw = stringify_path(path)
        scheme, separator, tail = raw.partition("://")
        protocols = (cls.protocol,) if isinstance(cls.protocol, str) else cls.protocol
        if separator and scheme in {"ipfs", "opendal+ipfs", "ipns", *protocols}:
            namespace = "ipns" if scheme == "ipns" else "ipfs"
            return f"/{namespace}/{tail.lstrip('/')}".rstrip("/")
        return raw.rstrip("/")

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        root = kwargs.pop("root", None)
        self._root = stringify_path(root).rstrip("/") if root is not None else ""
        if root is not None and not (
            self._root.startswith(("/ipfs/", "/ipns/")) and self._root.split("/")[2]
        ):
            raise ValueError(
                "IPFS root must start with /ipfs/ or /ipns/ and include a content address"
            )
        self._operator_args = args
        self._operator_kwargs = kwargs
        self._operators_lock = Lock()
        self._operators: dict[str, _Operator] = {}

    def _scope(self, path: str) -> tuple[str, str]:
        stripped = self._strip_protocol(path)
        # Keep the namespace in the string itself: fsspec reuses listing results
        # as plain strings during traversal and glob expansion.
        explicit = stripped in ("/ipfs", "/ipns") or stripped.startswith((
            "/ipfs/",
            "/ipns/",
        ))
        body = stripped.lstrip("/")
        if self._root:
            root = self._root
            if explicit:
                if stripped != root and not stripped.startswith(root + "/"):
                    raise BucketScopeError(
                        f"{stripped!r} is outside the configured {root!r} scope"
                    )
                key = stripped[len(root) :].lstrip("/")
            else:
                key = body
        else:
            namespace = "ipfs"
            if explicit:
                namespace, _, body = body.partition("/")
            address, _, key = body.partition("/")
            if not address or stripped in ("/ipfs", "/ipns"):
                raise UnsupportedOperationError(
                    "IPFS operators are content-addressed; specify a CID or IPNS name"
                )
            root = f"/{namespace}/{address}"
        if key and stringify_path(path).endswith("/"):
            key += "/"
        return root, key

    def _to_operator_path(self, path: str) -> str:
        return self._scope(path)[1]

    def _path_prefix(self, path: str) -> str:
        return self._scope(path)[0] + "/"

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        root, key = self._scope(path)
        with self._operators_lock:
            if root not in self._operators:
                self._operators[root] = _build_operator(
                    self.service,
                    *self._operator_args,
                    retries=self.retries,
                    root=root,
                    **self._operator_kwargs,
                )
            return self._operators[root], key

    async def _glob(self, path, maxdepth=None, **kwargs):
        root, key = self._scope(path)
        return await super(ServiceFileSystem, self)._glob(
            f"{root}/{key}" if key else root, maxdepth=maxdepth, **kwargs
        )

    def unstrip_protocol(self, name: str) -> str:
        root, key = self._scope(name)
        namespace, _, address = root.lstrip("/").partition("/")
        protocol = (
            self.protocol
            if namespace == "ipfs" and isinstance(self.protocol, str)
            else namespace
        )
        return f"{protocol}://{address}/{key}" if key else f"{protocol}://{address}"


class OpendalIPFSFileSystem(IPFSFileSystem):
    protocol = "opendal+ipfs"
