from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock
from typing import Any

from opendal import AsyncOperator, Operator
from opendal.layers import RetryLayer

from .errors import _OPENDAL_ERRORS, _to_os_error


@dataclass(frozen=True)
class OperatorHandle:
    async_op: AsyncOperator
    sync_op: Operator


def build_operator(
    scheme: str, *args: Any, retries: int = 5, **kwargs: str
) -> OperatorHandle:
    try:
        async_op = AsyncOperator(scheme, *args, **kwargs)
        if retries > 0:
            async_op = async_op.layer(RetryLayer(max_times=retries))
        return OperatorHandle(async_op, async_op.to_operator())
    except _OPENDAL_ERRORS as err:
        raise _to_os_error(err) from err


class OperatorPool:
    """Build and cache an operator handle on first use of each scope."""

    def __init__(self, build: Callable[[str], OperatorHandle]) -> None:
        self._build = build
        self._handles: dict[str, OperatorHandle] = {}
        self._lock = Lock()

    def get(self, scope: str) -> OperatorHandle:
        with self._lock:
            if scope not in self._handles:
                self._handles[scope] = self._build(scope)
            return self._handles[scope]
