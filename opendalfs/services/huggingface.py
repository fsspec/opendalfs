from __future__ import annotations

import re
from threading import Lock
from typing import Any
from urllib.parse import quote, unquote

from fsspec.utils import stringify_path

from .._fs import OpendalFileSystem, _build_operator, _Operator
from ..errors import BucketScopeError, UnsupportedOperationError
from .base import ServiceFileSystem, _rename_option

_REPO_PREFIXES = {
    "models": "model",
    "datasets": "dataset",
    "spaces": "space",
}
_TYPE_PREFIXES = {
    "dataset": "datasets",
    "space": "spaces",
}


class _HFPath(str):
    """Mark paths that originally came from an explicit hf:// URL."""

    explicit: bool

    def __new__(cls, path: str, *, explicit: bool = False):
        value = super().__new__(cls, path)
        value.explicit = explicit
        return value


def _parse_repo_path(
    stripped: str,
) -> tuple[str, str, str | None, str, str] | None:
    """Parse ``[datasets|spaces|models/]owner/repo[@rev][/key]``."""
    parts = [part for part in stripped.strip("/").split("/") if part]
    if not parts:
        return None

    prefix_part: str | None = None
    if parts[0] in _REPO_PREFIXES:
        repo_type = _REPO_PREFIXES[parts[0]]
        prefix_part = parts[0]
        rest = parts[1:]
    else:
        repo_type = "model"
        rest = parts

    if len(rest) < 2:
        return None

    owner = rest[0]
    repo_part, sep, raw_revision = rest[1].partition("@")
    if not repo_part:
        return None

    repo_id = f"{owner}/{repo_part}"
    if sep and raw_revision == "refs" and len(rest) >= 4:
        revision = unquote(f"refs/{rest[2]}/{rest[3]}")
        scope_tail = f"{owner}/{rest[1]}/{rest[2]}/{rest[3]}"
        key = "/".join(rest[4:])
    else:
        revision = unquote(raw_revision) if sep else ""
        scope_tail = f"{owner}/{rest[1]}"
        key = "/".join(rest[2:])

    scope_prefix = f"{prefix_part}/{scope_tail}" if prefix_part else scope_tail
    return repo_type, repo_id, revision or None, key, scope_prefix


class HuggingFaceFileSystem(ServiceFileSystem):
    """Hugging Face Hub repositories (models, datasets, and spaces)."""

    service = "huggingface"
    protocol = "hf"
    authority_option = "repo_id"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "endpoint_url", "endpoint")
        if prepared.pop("anon", False) or prepared.get("token") is False:
            prepared.pop("token", None)
        if prepared.get("token") is True:
            prepared.pop("token")
        return prepared

    def _init_operator(self, *args: Any, **kwargs: Any) -> None:
        self._operator_args = args
        self._operator_kwargs = kwargs
        self._operators_lock = Lock()
        self._repo_operators: dict[tuple[str, str, str | None], _Operator] | None = None

        repo_id = kwargs.get("repo_id")
        if repo_id is not None:
            repo_type = kwargs.get("repo_type", "model")
            revision = kwargs.get("revision")
            self._pinned_repo: tuple[str, str, str | None] | None = (
                repo_type,
                repo_id,
                revision,
            )
            op_kwargs = {"repo_type": repo_type, **kwargs}
            self._handle = _build_operator(
                self.service,
                context=self._operator_context,
                layers=self._operator_layers,
                **op_kwargs,
            )
        else:
            self._pinned_repo = None
            self._repo_operators = {}

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, _HFPath):
            return path
        if isinstance(path, list):
            return super(ServiceFileSystem, cls)._strip_protocol(path)

        raw = stringify_path(path)
        if prefix := re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", raw):
            scheme = prefix.group(1).lower()
            if scheme not in cls._accepted_schemes():
                raise BucketScopeError(
                    f"URL scheme {scheme!r} does not match {cls.__name__}"
                )
            return _HFPath(raw[prefix.end() :].strip("/"), explicit=True)
        return super(ServiceFileSystem, cls)._strip_protocol(raw).lstrip("/")

    @classmethod
    def _parent(cls, path):
        stripped = cls._strip_protocol(path)
        parent = super(ServiceFileSystem, cls)._parent(stripped)
        if parent and isinstance(stripped, _HFPath):
            return _HFPath(parent, explicit=stripped.explicit)
        return parent

    @staticmethod
    def _default_pinned_prefix(pinned: tuple[str, str, str | None]) -> str:
        repo_type, repo_id, revision = pinned
        encoded_rev = quote(revision, safe="") if revision else None
        repo_part = f"{repo_id}@{encoded_rev}" if encoded_rev else repo_id
        if type_prefix := _TYPE_PREFIXES.get(repo_type):
            return f"{type_prefix}/{repo_part}"
        return repo_part

    def _split_repo(self, path: str) -> tuple[str, str, str | None, str, str]:
        raw = stringify_path(path)
        stripped = self._strip_protocol(raw)
        explicit = getattr(stripped, "explicit", False)
        parsed = _parse_repo_path(stripped)

        if self._pinned_repo is not None:
            pinned_type, pinned_id, pinned_rev = self._pinned_repo
            if parsed is not None:
                repo_type, repo_id, revision, key, scope_prefix = parsed
                if (repo_type, repo_id) == (pinned_type, pinned_id) and (
                    revision is None or revision == pinned_rev
                ):
                    if key and raw.endswith("/"):
                        key += "/"
                    return pinned_type, pinned_id, pinned_rev, key, scope_prefix
                if explicit:
                    raise BucketScopeError(
                        f"URL repository {repo_type}/{repo_id!r} is outside the "
                        f"configured {pinned_type}/{pinned_id!r} scope"
                    )
            elif explicit:
                raise BucketScopeError(
                    f"Incomplete repository URL {raw!r} for configured "
                    f"{pinned_type}/{pinned_id!r} scope"
                )
            key = stripped
            if key and raw.endswith("/"):
                key += "/"
            return (
                pinned_type,
                pinned_id,
                pinned_rev,
                key,
                self._default_pinned_prefix(self._pinned_repo),
            )

        if parsed is None:
            protocol = (
                self.protocol if isinstance(self.protocol, str) else self.protocol[0]
            )
            raise UnsupportedOperationError(
                "Hugging Face operators are repository-scoped; specify a repository "
                f"path such as `{protocol}://owner/repo/file` or "
                f"`{protocol}://datasets/owner/repo/file`"
            )
        repo_type, repo_id, revision, key, scope_prefix = parsed
        if key and raw.endswith("/"):
            key += "/"
        return repo_type, repo_id, revision, key, scope_prefix

    def _to_operator_path(self, path: str) -> str:
        return self._split_repo(path)[3]

    def _path_prefix(self, path: str) -> str:
        return f"{self._split_repo(path)[4]}/"

    def _resolve_operator(self, path: str) -> tuple[_Operator, str]:
        repo_type, repo_id, revision, key, _ = self._split_repo(path)
        if self._repo_operators is None:
            return self._handle, key
        cache_key = (repo_type, repo_id, revision)
        with self._operators_lock:
            handle = self._repo_operators.get(cache_key)
            if handle is None:
                op_kwargs = {
                    **self._operator_kwargs,
                    "repo_type": repo_type,
                    "repo_id": repo_id,
                }
                if revision is not None:
                    op_kwargs["revision"] = revision
                handle = _build_operator(
                    self.service,
                    context=self._operator_context,
                    layers=self._operator_layers,
                    **op_kwargs,
                )
                self._repo_operators[cache_key] = handle
        return handle, key

    async def _glob(self, path, maxdepth=None, **kwargs):
        if self._pinned_repo is not None:
            _, _, _, key, scope_prefix = self._split_repo(path)
            path = f"{scope_prefix}/{key}" if key else scope_prefix
        return await super(ServiceFileSystem, self)._glob(
            path, maxdepth=maxdepth, **kwargs
        )

    def unstrip_protocol(self, name: str) -> str:
        _, _, _, key, scope_prefix = self._split_repo(name)
        full = f"{scope_prefix}/{key}" if key else scope_prefix
        return super(OpendalFileSystem, self).unstrip_protocol(full)


class OpendalHuggingFaceFileSystem(HuggingFaceFileSystem):
    protocol = "opendal+huggingface"
