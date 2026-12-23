from __future__ import annotations

import re
from threading import Lock
from typing import Any
from urllib.parse import urlsplit

from fsspec.utils import stringify_path

from .._fs import _build_operator, _Operator
from ..errors import BucketScopeError, UnsupportedOperationError
from .base import ServiceFileSystem, _rename_option

_SCHEME_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*)://")


class HTTPFileSystem(ServiceFileSystem):
    """Read-only HTTP and HTTPS filesystem backed by OpenDAL's ``http`` service."""

    service = "http"
    protocol = ("http", "https")

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        for alias in ("base_url", "endpoint_url"):
            _rename_option(prepared, alias, "endpoint")
        return prepared

    @classmethod
    def _accepted_schemes(cls) -> set[str]:
        return super()._accepted_schemes() | {"http", "https", "opendal+https"}

    @classmethod
    def _parse_url(cls, path: str) -> tuple[str | None, str | None, str]:
        raw = stringify_path(path)
        match = _SCHEME_RE.match(raw)
        if not match:
            return None, None, raw.lstrip("/")

        scheme = match.group(1).lower()
        if scheme not in cls._accepted_schemes():
            raise BucketScopeError(
                f"URL scheme {scheme!r} does not match {cls.__name__}"
            )
        wire_scheme = "https" if scheme in {"https", "opendal+https"} else "http"
        parsed = urlsplit(f"{wire_scheme}://{raw[match.end() :]}")
        if not parsed.netloc:
            raise BucketScopeError(f"Missing host in HTTP URL {raw!r}")
        origin = f"{wire_scheme}://{parsed.netloc}"
        key = parsed.path.lstrip("/")
        if parsed.query:
            key = f"{key}?{parsed.query}"
        return scheme, origin, key

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, list):
            return [cls._strip_protocol(item) for item in path]
        raw = stringify_path(path)
        if _SCHEME_RE.match(raw):
            cls._parse_url(raw)
            return raw
        return raw.lstrip("/")

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        endpoint = kwargs.get("endpoint")
        if endpoint is not None:
            parsed = urlsplit(str(endpoint))
            if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
                raise ValueError(
                    f"HTTP endpoint must include http:// or https:// and host: {endpoint!r}"
                )
            self._pinned_endpoint: str | None = str(endpoint).rstrip("/")
            self._pinned_origin: str | None = (
                f"{parsed.scheme.lower()}://{parsed.netloc}"
            )
            self._pinned_netloc: str = parsed.netloc
            self._pinned_base_path: str = parsed.path.strip("/")
            super()._init_operator(*args, **kwargs)
            return

        self._pinned_endpoint = None
        self._pinned_origin = None
        self._pinned_netloc = ""
        self._pinned_base_path = ""
        self._operator_args = args
        self._operator_kwargs = kwargs
        self._operators_lock = Lock()
        self._operators: dict[str, _Operator] = {}

    def _operator_for_origin(self, origin: str) -> _Operator:
        with self._operators_lock:
            operator = self._operators.get(origin)
            if operator is None:
                operator = _build_operator(
                    self.scheme,
                    context=self._operator_context,
                    layers=self._operator_layers,
                    endpoint=origin,
                    **self._operator_kwargs,
                )
                self._operators[origin] = operator
            return operator

    def _resolve_pinned_key(
        self, raw: str, scheme: str | None, origin: str | None, key: str
    ) -> str:
        if origin is not None:
            if scheme in {"http", "https"} and origin != self._pinned_origin:
                raise BucketScopeError(
                    f"URL origin {origin!r} is outside configured endpoint "
                    f"{self._pinned_endpoint!r}"
                )
            if urlsplit(origin).netloc != self._pinned_netloc:
                raise BucketScopeError(
                    f"URL host in {raw!r} is outside configured endpoint "
                    f"{self._pinned_endpoint!r}"
                )
            if self._pinned_base_path:
                if key == self._pinned_base_path:
                    return ""
                prefix = f"{self._pinned_base_path}/"
                if not key.startswith(prefix):
                    raise BucketScopeError(
                        f"URL path {raw!r} is outside configured endpoint "
                        f"{self._pinned_endpoint!r}"
                    )
                return key[len(prefix) :]
        return key

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        raw = stringify_path(path)
        scheme, origin, key = self._parse_url(raw)
        if self._pinned_endpoint is not None:
            return self._handle, self._resolve_pinned_key(raw, scheme, origin, key)
        if origin is None:
            raise UnsupportedOperationError(
                f"{type(self).__name__} without an endpoint requires a full URL "
                "such as `https://example.com/file`"
            )
        return self._operator_for_origin(origin), key

    def _path_prefix(self, path: str) -> str:
        if self._pinned_endpoint is not None:
            return ""
        _, origin, _ = self._parse_url(stringify_path(path))
        return f"{origin}/" if origin else ""

    def unstrip_protocol(self, name: str) -> str:
        raw = stringify_path(name)
        if _SCHEME_RE.match(raw):
            self._parse_url(raw)
            return raw
        if self._pinned_endpoint is not None:
            key = raw.lstrip("/")
            return f"{self._pinned_endpoint}/{key}" if key else self._pinned_endpoint
        raise UnsupportedOperationError(
            f"{type(self).__name__} without an endpoint requires a full URL "
            "such as `https://example.com/file`"
        )


class OpendalHTTPFileSystem(HTTPFileSystem):
    protocol = "opendal+http"


class OpendalHTTPSFileSystem(HTTPFileSystem):
    protocol = "opendal+https"
