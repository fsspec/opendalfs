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
    "translate_error",
]


class OpendalFSError(OSError):
    """Base class for adapter-specific filesystem errors."""


class ServiceNotFoundError(OpendalFSError, LookupError):
    """No OpenDAL service or protocol matches the requested name."""


class UnsupportedOperationError(OpendalFSError, NotImplementedError):
    """The backend does not support the requested operation."""


class BucketScopeError(OpendalFSError, ValueError):
    """The requested path falls outside the configured bucket scope."""


_ERROR_NUMBERS = {
    exceptions.NotFound: errno.ENOENT,
    exceptions.PermissionDenied: errno.EACCES,
    exceptions.AlreadyExists: errno.EEXIST,
    exceptions.IsADirectory: errno.EISDIR,
    exceptions.NotADirectory: errno.ENOTDIR,
    exceptions.ConditionNotMatch: errno.EINVAL,
    exceptions.RangeNotSatisfied: errno.EINVAL,
    exceptions.RateLimited: errno.EBUSY,
}


@contextmanager
def translate_error(
    path: str | None = None, *, exclusive: bool = False
) -> Iterator[None]:
    """Translate OpenDAL errors raised while operating on a path."""
    try:
        yield
    except exceptions.Unsupported as err:
        raise UnsupportedOperationError(errno.ENOTSUP, str(err), path) from err
    except exceptions.ConfigInvalid as err:
        raise ValueError(str(err)) from err
    except tuple(_ERROR_NUMBERS) as err:
        if exclusive and isinstance(err, exceptions.ConditionNotMatch):
            raise FileExistsError(errno.EEXIST, str(err), path) from err
        for error_type, number in _ERROR_NUMBERS.items():
            if isinstance(err, error_type):
                raise OSError(number, str(err), path) from err
