from collections.abc import Mapping
from typing import Any

from .base import ServiceFileSystem, _rename_option, _set_option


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

        raw_client_kwargs = prepared.pop("client_kwargs", None)
        if raw_client_kwargs is None:
            client_kwargs: Mapping[str, Any] = {}
        elif isinstance(raw_client_kwargs, Mapping) and all(
            isinstance(key, str) for key in raw_client_kwargs
        ):
            client_kwargs = raw_client_kwargs
        else:
            raise ValueError("client_kwargs must be a mapping with string keys")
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
            _set_option(prepared, "skip_signature", "true", "anon")
        if prepared.pop("requester_pays", False):
            _set_option(prepared, "enable_request_payer", "true", "requester_pays")
        return prepared


class OpendalS3FileSystem(S3FileSystem):
    protocol = "opendal+s3"
