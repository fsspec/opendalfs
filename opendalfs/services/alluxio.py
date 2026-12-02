from typing import Any

from .base import ServiceFileSystem, _rename_option


class AlluxioFileSystem(ServiceFileSystem):
    """Paths in an Alluxio namespace served by a REST proxy."""

    service = "alluxio"
    protocol = "alluxio"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        _rename_option(prepared, "default_block_size", "block_size")
        for option in (
            "worker_hosts",
            "worker_http_port",
            "ufs",
            "ufs_config",
            "yaml_path",
        ):
            if prepared.pop(option, None) is not None:
                raise ValueError(
                    f"{option!r} is not supported; pass the Alluxio REST proxy endpoint"
                )
        return prepared


class OpendalAlluxioFileSystem(AlluxioFileSystem):
    protocol = "opendal+alluxio"
