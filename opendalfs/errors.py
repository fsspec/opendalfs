"""Exceptions raised by the OpenDAL filesystem adapter."""

from __future__ import annotations

import errno
from collections.abc import Iterator
from contextlib import contextmanager

from opendal import exceptions

__all__ = [
    "BucketScopeError",
    "OpendalFSError",
    "ServiceNotFoundError",
    "UnsupportedOperationError",
]


class OpendalFSError(Exception):
    """Base class for adapter-specific filesystem errors."""


class ServiceNotFoundError(OpendalFSError, LookupError):
    """No OpenDAL service or protocol matches the requested name."""


class UnsupportedOperationError(OpendalFSError, OSError, NotImplementedError):
    """The backend does not support the requested operation."""


class BucketScopeError(OpendalFSError, ValueError):
    """The requested path falls outside the configured bucket scope."""


_ERROR_NUMBERS: dict[type[Exception], int] = {
    exceptions.NotFound: errno.ENOENT,
    exceptions.PermissionDenied: errno.EACCES,
    exceptions.AlreadyExists: errno.EEXIST,
    exceptions.IsADirectory: errno.EISDIR,
    exceptions.NotADirectory: errno.ENOTDIR,
    exceptions.IsSameFile: errno.EINVAL,
    exceptions.ConditionNotMatch: errno.EINVAL,
    exceptions.RangeNotSatisfied: errno.EINVAL,
    exceptions.RateLimited: errno.EBUSY,
    exceptions.Conflict: errno.EBUSY,
    exceptions.ChecksumMismatch: errno.EIO,
    exceptions.Unexpected: errno.EIO,
    exceptions.Error: errno.EIO,
}

_OPENDAL_ERRORS: tuple[type[Exception], ...] = (
    exceptions.Unsupported,
    exceptions.ConfigInvalid,
    *_ERROR_NUMBERS,
)


def _translate_error(
    err: Exception, path: str | None = None, *, exclusive: bool = False
) -> Exception:
    if isinstance(err, exceptions.Unsupported):
        return UnsupportedOperationError(errno.ENOTSUP, str(err), path)
    if isinstance(err, exceptions.ConfigInvalid):
        return ValueError(str(err))
    if exclusive and isinstance(err, exceptions.ConditionNotMatch):
        return FileExistsError(errno.EEXIST, str(err), path)
    number = _ERROR_NUMBERS.get(type(err))
    if number is None:
        for error_type, mapped in _ERROR_NUMBERS.items():
            if isinstance(err, error_type):
                number = mapped
                break
    if number is not None:
        return OSError(number, str(err), path)
    return err


@contextmanager
def _translate_errors(
    path: str | None = None, *, exclusive: bool = False
) -> Iterator[None]:
    """Translate OpenDAL exceptions to standard Python / fsspec errors."""
    try:
        yield
    except _OPENDAL_ERRORS as err:
        raise _translate_error(err, path, exclusive=exclusive) from err
