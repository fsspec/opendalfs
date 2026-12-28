---
myst:
  html_meta:
    description: >-
      Configuration options for opendalfs: OpenDAL context, layers, read/write
      options, block size, native service options, and option aliases.
---

# Configuration reference

`opendalfs` accepts three groups of options: OpenDAL operator and I/O options,
standard {class}`fsspec.asyn.AsyncFileSystem` adapter options, and native
[OpenDAL service options](https://opendal.apache.org/services/).

## OpenDAL operator and I/O options

| Option | Default | Description |
| --- | --- | --- |
| `scheme` | required for `OpendalFileSystem` / `opendal://` | OpenDAL service name (for example `"s3"` or `"memory"`) or trusted OpenDAL operator URI. Built-in adapters supply this automatically. |
| `context` | `None` | Per-operator OpenDAL `ContextConfig` (for example HTTP proxy and timeouts). |
| `layers` | `None` | Ordered sequence of OpenDAL `LayerConfig` mappings (innermost to outermost). `None` applies a default retry layer (`max_times=5`) for non-URI construction; pass `()` to disable it or a sequence to replace it. |
| `read_options` | `None` | Default OpenDAL `ReadKwargs` mapping (`chunk`, `concurrent`, `prefetch`, `gap`, etc.) applied to read operations; overridable per call via `read_options=`. |
| `write_options` | `None` | Default OpenDAL `WriteKwargs` mapping (`concurrent`, `chunk`, `content_type`, `cache_control`, etc.). `None` applies `{"concurrent": 8}`; pass `{}` to disable default write options or a mapping to replace them. Overridable per call via `write_options=`. |

## fsspec adapter options

| Option | Default | Description |
| --- | --- | --- |
| `block_size` | fsspec default | Default Python buffer and transfer block size in bytes for `open()`, `open_async()`, `get_file()`, `put_file()`, and streamed copies. |
| `asynchronous` | `False` | Expose async filesystem methods directly instead of running them on fsspec's background loop. |
| `loop` | `None` | Explicit `asyncio` event loop for sync wrappers when `asynchronous=False`. |
| `batch_size` | `None` | Maximum number of concurrent fsspec batch operations (for example `rm`, `get`, `put`, `cat`). |
| `use_listings_cache` | `True` | Enable fsspec's `DirCache` for directory listings. |
| `listings_expiry_time` | `None` | Cache TTL in seconds for `DirCache` entries. |
| `max_paths` | `None` | Maximum number of cached directory paths in `DirCache`. |
| `skip_instance_cache` | `False` | Handled by fsspec's instance cache to construct an uncached filesystem instance. |

## Context, layers, and operator URIs

Pass structured `context` and `layers` configurations from `opendal.config`
(or equivalent plain mappings) to configure per-operator HTTP transport
settings and ordered middleware layers:

```python
from datetime import timedelta

from opendal.config import (
    ContextConfig,
    HttpContextConfig,
    RetryLayerConfig,
    TimeoutLayerConfig,
)

from opendalfs import OpendalFileSystem

fs = OpendalFileSystem(
    "memory",
    context=ContextConfig(
        http=HttpContextConfig(timeout=timedelta(seconds=30)),
    ),
    layers=[
        TimeoutLayerConfig(name="timeout", timeout=timedelta(seconds=10)),
        RetryLayerConfig(name="retry", max_times=3, jitter=True),
    ],
)
```

By default (`layers=None`), non-URI construction applies an OpenDAL retry layer
(`RetryLayerConfig(name="retry", max_times=5)`). Pass `layers=()` to disable
default layers, or pass an explicit sequence to replace them entirely.
`pickle` preserves `datetime.timedelta` values in `context` and `layers`; when
you need JSON serialization via fsspec's `to_dict()` / `to_json()`, pass string
durations (for example `"10s"`) or construct the filesystem from an OpenDAL URI.

To construct a filesystem directly from a trusted OpenDAL unified operator URI
(including `context.<name>.<field>`, `layers`, and `layer.<name>.<field>` query
parameters), pass the URI to `opendalfs.from_uri()`, `OpendalFileSystem.from_uri()`,
or `OpendalFileSystem(uri)` directly. The URI path sets the operator root, and
layers come solely from the URI query string (no implicit retry layer is added):

```python
from opendalfs import from_uri

fs = from_uri(
    "memory:///workspace?layers=timeout,retry&layer.timeout.timeout=10s&layer.retry.max_times=3"
)
```

Only pass trusted operator URIs to `from_uri()`; object URLs passed to
`fsspec.open()` do not parse query strings into OpenDAL operator configuration.

## Native OpenDAL options

Pass backend options such as `region`, `endpoint`, `root`, or `bucket` to the
constructor or via `storage_options`. When using `OpendalFileSystem` or
`opendal://` directly, include the backend's scope option:

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    endpoint="https://s3.amazonaws.com",
    region="us-east-1",
)
```

## Option aliases on built-in adapters

Built-in service adapters translate common fsspec keyword aliases to OpenDAL's
option names. Conflicting values for an alias and its OpenDAL equivalent raise
`ValueError`. The raw `opendal://` protocol passes options to OpenDAL without
translation.

| Adapter(s) | Alias | OpenDAL equivalent |
| --- | --- | --- |
| Endpoint-configurable adapters | `endpoint_url` | `endpoint` |
| All built-in adapters | `default_block_size` | `block_size` |
| Azure Blob | `blocksize` | `block_size` |
| S3, Azure Blob, OSS, OBS, TOS | `anon=True` | `skip_signature="true"` |
| S3 | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `session_token` |
| S3 | `client_kwargs` | `endpoint_url` → `endpoint`, `region_name` → `region` |
| S3 | `requester_pays=True` | `enable_request_payer="true"` |
| GCS | `token="anon"` | `skip_signature="true"` |
| OSS | `key`, `secret`, `token` | `access_key_id`, `access_key_secret`, `security_token` |
| WebDAV | `base_url`, `auth=(user, pw)` | `endpoint`, `username` + `password` |
| HTTP | `base_url`, `endpoint_url` | `endpoint` |
| COS | `key`, `secret`, `token` | `secret_id`, `secret_key`, `security_token` |
| OBS | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `security_token` |
| TOS | `key`, `secret`, `session_token` / `token` | `access_key_id`, `secret_access_key`, `security_token` |
| Dropbox | `token` | `access_token` |
| Hugging Face | `token=False` / `anon=True` | Anonymous public access |
| IPFS | `gateway_addr` | `endpoint` (falls back to `IPFS_GATEWAY`) |
