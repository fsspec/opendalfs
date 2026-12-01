from typing import Any

from .base import ServiceFileSystem, _rename_option


class S3FileSystem(ServiceFileSystem):
    """Amazon S3 and S3-compatible object storage."""

    service = "s3"
    protocol = ("s3", "s3a")
    authority_option = "bucket"

    @classmethod
    def prepare_options(cls, options: dict[str, Any]) -> dict[str, Any]:
        prepared = super().prepare_options(options)
        for alias, name in (
            ("key", "access_key_id"),
            ("secret", "secret_access_key"),
            ("token", "session_token"),
            ("endpoint_url", "endpoint"),
            ("default_block_size", "block_size"),
        ):
            _rename_option(prepared, alias, name)

        client_kwargs = prepared.pop("client_kwargs", None) or {}
        for alias, name in (("endpoint_url", "endpoint"), ("region_name", "region")):
            if alias in client_kwargs:
                value = client_kwargs[alias]
                if name in prepared and prepared[name] != value:
                    raise ValueError(
                        f"Conflicting values for client_kwargs[{alias!r}] and {name!r}"
                    )
                prepared[name] = value
        unsupported = client_kwargs.keys() - {"endpoint_url", "region_name"}
        if unsupported:
            raise ValueError(
                f"Unsupported client_kwargs keys: {', '.join(sorted(unsupported))}"
            )

        if prepared.pop("anon", False):
            for name in (
                "allow_anonymous",
                "disable_config_load",
                "disable_ec2_metadata",
            ):
                prepared.setdefault(name, "true")
        if prepared.pop("requester_pays", False):
            prepared.setdefault("enable_request_payer", "true")
        return prepared


class _OpendalS3FileSystem(S3FileSystem):
    protocol = "opendal+s3"
