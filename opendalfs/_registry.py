from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from threading import Lock
from types import TracebackType
from typing import Any, Self, cast, overload

from fsspec.registry import (
    _registry,
    get_filesystem_class,
    known_implementations,
    register_implementation,
)

from .errors import ServiceNotFoundError
from .services import (
    AlluxioFileSystem,
    AzBlobFileSystem,
    COSFileSystem,
    DropboxFileSystem,
    GCSFileSystem,
    GDriveFileSystem,
    HTTPFileSystem,
    HuggingFaceFileSystem,
    IPFSFileSystem,
    LocalFileSystem,
    MemoryFileSystem,
    OBSFileSystem,
    OSSFileSystem,
    S3FileSystem,
    ServiceFileSystem,
    SwiftFileSystem,
    TOSFileSystem,
    WebDAVFileSystem,
)
from .services.alluxio import OpendalAlluxioFileSystem
from .services.azblob import OpendalAzBlobFileSystem
from .services.cos import OpendalCOSFileSystem
from .services.dropbox import OpendalDropboxFileSystem
from .services.fs import OpendalLocalFileSystem
from .services.gcs import OpendalGCSFileSystem
from .services.gdrive import OpendalGDriveFileSystem
from .services.http import OpendalHTTPFileSystem, OpendalHTTPSFileSystem
from .services.huggingface import OpendalHuggingFaceFileSystem
from .services.ipfs import OpendalIPFSFileSystem
from .services.memory import OpendalMemoryFileSystem
from .services.obs import OpendalOBSFileSystem
from .services.oss import OpendalOSSFileSystem
from .services.s3 import OpendalS3FileSystem
from .services.swift import OpendalSwiftFileSystem
from .services.tos import OpendalTOSFileSystem
from .services.webdav import OpendalWebDAVFileSystem


@dataclass(frozen=True)
class _ServiceEntry:
    service: str
    protocol: str
    native_protocols: tuple[str, ...]
    adapter: type[ServiceFileSystem]
    native_adapter: type[ServiceFileSystem] | None
    default_override: bool = True
    extra_protocols: tuple[tuple[str, type[ServiceFileSystem]], ...] = ()


_BUILTIN_SERVICES = (
    _ServiceEntry(
        AlluxioFileSystem.service,
        OpendalAlluxioFileSystem.protocol,
        (AlluxioFileSystem.protocol,),
        OpendalAlluxioFileSystem,
        AlluxioFileSystem,
    ),
    _ServiceEntry(
        S3FileSystem.service,
        OpendalS3FileSystem.protocol,
        S3FileSystem.protocol,
        OpendalS3FileSystem,
        S3FileSystem,
    ),
    _ServiceEntry(
        GDriveFileSystem.service,
        OpendalGDriveFileSystem.protocol,
        (GDriveFileSystem.protocol,),
        OpendalGDriveFileSystem,
        GDriveFileSystem,
    ),
    _ServiceEntry(
        GCSFileSystem.service,
        OpendalGCSFileSystem.protocol,
        GCSFileSystem.protocol,
        OpendalGCSFileSystem,
        GCSFileSystem,
    ),
    _ServiceEntry(
        AzBlobFileSystem.service,
        OpendalAzBlobFileSystem.protocol,
        AzBlobFileSystem.protocol,
        OpendalAzBlobFileSystem,
        AzBlobFileSystem,
    ),
    _ServiceEntry(
        OSSFileSystem.service,
        OpendalOSSFileSystem.protocol,
        (OSSFileSystem.protocol,),
        OpendalOSSFileSystem,
        OSSFileSystem,
    ),
    _ServiceEntry(
        WebDAVFileSystem.service,
        OpendalWebDAVFileSystem.protocol,
        (WebDAVFileSystem.protocol,),
        OpendalWebDAVFileSystem,
        WebDAVFileSystem,
    ),
    _ServiceEntry(
        COSFileSystem.service,
        OpendalCOSFileSystem.protocol,
        (COSFileSystem.protocol,),
        OpendalCOSFileSystem,
        COSFileSystem,
    ),
    _ServiceEntry(
        OBSFileSystem.service,
        OpendalOBSFileSystem.protocol,
        (OBSFileSystem.protocol,),
        OpendalOBSFileSystem,
        OBSFileSystem,
    ),
    _ServiceEntry(
        TOSFileSystem.service,
        OpendalTOSFileSystem.protocol,
        TOSFileSystem.protocol,
        OpendalTOSFileSystem,
        TOSFileSystem,
    ),
    _ServiceEntry(
        DropboxFileSystem.service,
        OpendalDropboxFileSystem.protocol,
        (DropboxFileSystem.protocol,),
        OpendalDropboxFileSystem,
        DropboxFileSystem,
    ),
    _ServiceEntry(
        SwiftFileSystem.service,
        OpendalSwiftFileSystem.protocol,
        (SwiftFileSystem.protocol,),
        OpendalSwiftFileSystem,
        SwiftFileSystem,
    ),
    _ServiceEntry(
        HuggingFaceFileSystem.service,
        OpendalHuggingFaceFileSystem.protocol,
        (HuggingFaceFileSystem.protocol,),
        OpendalHuggingFaceFileSystem,
        HuggingFaceFileSystem,
    ),
    _ServiceEntry(
        IPFSFileSystem.service,
        OpendalIPFSFileSystem.protocol,
        IPFSFileSystem.protocol,
        OpendalIPFSFileSystem,
        IPFSFileSystem,
    ),
    _ServiceEntry(
        HTTPFileSystem.service,
        OpendalHTTPFileSystem.protocol,
        HTTPFileSystem.protocol,
        OpendalHTTPFileSystem,
        HTTPFileSystem,
        extra_protocols=((OpendalHTTPSFileSystem.protocol, OpendalHTTPSFileSystem),),
    ),
    _ServiceEntry(
        LocalFileSystem.service,
        OpendalLocalFileSystem.protocol,
        (LocalFileSystem.protocol,),
        OpendalLocalFileSystem,
        LocalFileSystem,
        default_override=False,
    ),
    _ServiceEntry(
        MemoryFileSystem.service,
        OpendalMemoryFileSystem.protocol,
        (MemoryFileSystem.protocol,),
        OpendalMemoryFileSystem,
        MemoryFileSystem,
        default_override=False,
    ),
)
_BUILTIN_EXTRA_ADAPTERS = {
    protocol: adapter
    for entry in _BUILTIN_SERVICES
    for protocol, adapter in entry.extra_protocols
}
_BUILTIN_BY_NAME = {
    name: entry
    for entry in _BUILTIN_SERVICES
    for name in (
        entry.service,
        entry.protocol,
        *(protocol for protocol, _ in entry.extra_protocols),
        *entry.native_protocols,
    )
}
_REGISTERED: dict[str, type[ServiceFileSystem]] = {}

# Backends whose URI authority corresponds to a single OpenDAL option.
_AUTHORITY_OPTIONS = {
    "aliyun-drive": "drive_type",
    "b2": "bucket",
    "upyun": "bucket",
}


def all_services() -> tuple[str, ...]:
    """Return sorted built-in and registered service protocol names."""
    names = {entry.service for entry in _BUILTIN_SERVICES}
    names.update(_REGISTERED)
    return tuple(sorted(names))


def get_service(name: str) -> type[ServiceFileSystem]:
    """Look up a built-in or registered service adapter by service name or protocol."""
    if name in _REGISTERED:
        return _REGISTERED[name]
    if extra := _BUILTIN_EXTRA_ADAPTERS.get(name):
        return extra
    if entry := _BUILTIN_BY_NAME.get(name):
        if name == entry.protocol:
            return entry.adapter
        if entry.native_adapter is not None:
            return entry.native_adapter
        return entry.adapter
    for adapter in reversed(_REGISTERED.values()):
        if adapter.service == name:
            return adapter
    raise ServiceNotFoundError(f"Unknown OpenDAL service or protocol: {name!r}")


def _reconstruct_dynamic_service(
    service: str, protocol: str, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> ServiceFileSystem:
    return _register(service, protocol=protocol)(*args, **kwargs)


def _reconstruct_protocol_alias(
    adapter: type[ServiceFileSystem],
    protocol: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> ServiceFileSystem:
    return _register(adapter, protocol=protocol)(*args, **kwargs)


def _reduce_dynamic_service(self: ServiceFileSystem):
    protocol = self.protocol if isinstance(self.protocol, str) else self.protocol[0]
    return (
        _reconstruct_dynamic_service,
        (self.service, protocol, self.storage_args, self.storage_options),
    )


@cache
def _backend_adapter(service: str) -> type[ServiceFileSystem]:
    return type(
        f"Opendal_{service.replace('-', '_')}_FileSystem",
        (ServiceFileSystem,),
        {
            "service": service,
            "protocol": f"opendal+{service}",
            "authority_option": _AUTHORITY_OPTIONS.get(service),
            "__reduce__": _reduce_dynamic_service,
        },
    )


@cache
def _protocol_adapter(
    adapter: type[ServiceFileSystem], protocol: str
) -> type[ServiceFileSystem]:
    def _reduce_alias(self: ServiceFileSystem):
        return (
            _reconstruct_protocol_alias,
            (adapter, protocol, self.storage_args, self.storage_options),
        )

    return type(
        adapter.__name__,
        (adapter,),
        {"protocol": protocol, "__reduce__": _reduce_alias},
    )


def _register(
    service: str | type[ServiceFileSystem],
    *,
    protocol: str | None = None,
    clobber: bool = False,
) -> type[ServiceFileSystem]:
    if isinstance(service, str):
        builtin = _BUILTIN_BY_NAME.get(service)
        adapter = builtin.adapter if builtin else _backend_adapter(service)
    else:
        if not isinstance(service, type) or not issubclass(service, ServiceFileSystem):
            raise TypeError("Expected a ServiceFileSystem subclass")
        adapter = service

    declared = adapter.protocol
    primary = declared if isinstance(declared, str) else declared[0]
    name = primary if protocol is None else protocol
    if name != primary:
        adapter = _protocol_adapter(adapter, name)

    with _OVERRIDE_LOCK:
        if name in _OVERRIDE_STACKS:
            raise ValueError(
                f"Protocol {name!r} has an active override; restore it before registering"
            )
        if not clobber and name not in _registry and name in known_implementations:
            try:
                get_filesystem_class(name)
            except ImportError as err:
                raise ValueError(
                    f"An implementation for {name!r} is already registered"
                ) from err
        register_implementation(name, adapter, clobber=clobber)
        entry = _BUILTIN_BY_NAME.get(name)
        if entry is not None and entry.adapter is adapter:
            _REGISTERED.pop(name, None)
        else:
            _REGISTERED[name] = adapter
    return adapter


@overload
def register_service[S: ServiceFileSystem](
    service: type[S],
    *,
    protocol: str | None = None,
    clobber: bool = False,
) -> type[S]: ...


@overload
def register_service(
    service: str,
    *,
    protocol: str | None = None,
    clobber: bool = False,
) -> type[ServiceFileSystem]: ...


@overload
def register_service[S: ServiceFileSystem](
    service: None = None,
    *,
    protocol: str | None = None,
    clobber: bool = False,
) -> Callable[[type[S]], type[S]]: ...


def register_service[S: ServiceFileSystem](
    service: str | type[S] | None = None,
    *,
    protocol: str | None = None,
    clobber: bool = False,
) -> type[ServiceFileSystem] | Callable[[type[S]], type[S]]:
    """Register an OpenDAL backend name or a ServiceFileSystem subclass with fsspec."""
    if service is None:

        def decorator(cls: type[S]) -> type[S]:
            return cast(type[S], _register(cls, protocol=protocol, clobber=clobber))

        return decorator
    return _register(service, protocol=protocol, clobber=clobber)


_OVERRIDE_LOCK = Lock()
_OVERRIDE_BASELINES: dict[str, Any] = {}
_OVERRIDE_STACKS: dict[str, list[tuple[ProtocolOverride, type[ServiceFileSystem]]]] = {}


class ProtocolOverride:
    """Restore fsspec's loaded implementations after a protocol override."""

    def __init__(self, implementations: dict[str, type[ServiceFileSystem]]) -> None:
        self._names = list(implementations)
        self._restored = False
        with _OVERRIDE_LOCK:
            for name, adapter in implementations.items():
                stack = _OVERRIDE_STACKS.get(name)
                if stack is None:
                    _OVERRIDE_BASELINES[name] = _registry.get(name)
                    stack = []
                    _OVERRIDE_STACKS[name] = stack
                stack.append((self, adapter))
                register_implementation(name, adapter, clobber=True)

    def restore(self) -> None:
        """Restore the implementations that were active before this override."""
        with _OVERRIDE_LOCK:
            if self._restored:
                return
            self._restored = True
            for name in self._names:
                stack = _OVERRIDE_STACKS.get(name)
                if stack is None:
                    continue
                remaining = [entry for entry in stack if entry[0] is not self]
                if remaining:
                    _OVERRIDE_STACKS[name] = remaining
                    _registry[name] = remaining[-1][1]
                else:
                    _OVERRIDE_STACKS.pop(name, None)
                    baseline = _OVERRIDE_BASELINES.pop(name, None)
                    if baseline is None:
                        _registry.pop(name, None)
                    else:
                        _registry[name] = baseline
            self._names.clear()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.restore()


def override_protocols(*protocols: str) -> ProtocolOverride:
    """Opt in to using OpenDAL for one or more built-in native protocols."""
    implementations = {}
    selected = protocols or tuple(
        entry.service for entry in _BUILTIN_SERVICES if entry.default_override
    )
    for name in selected:
        entry = _BUILTIN_BY_NAME.get(name)
        if entry is None or entry.native_adapter is None:
            raise ServiceNotFoundError(f"No native adapter for {name!r}")
        aliases = (
            (name,)
            if name != entry.service and name in entry.native_protocols
            else entry.native_protocols
        )
        implementations.update(dict.fromkeys(aliases, entry.native_adapter))
    return ProtocolOverride(implementations)
