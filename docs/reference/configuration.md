---
myst:
  html_meta:
    description: >-
      Configuration reference for opendalfs: adapter retries and multipart write
      options, fsspec settings, OpenDAL native options, and translated service
      option aliases.
---

# Configuration reference

`OpendalFileSystem` and the built-in service adapters accept adapter settings,
fsspec settings, and OpenDAL service settings.

## Adapter settings

| Option | Default | Meaning |
| --- | --- | --- |
| `scheme` | required by `OpendalFileSystem` and `opendal://` | OpenDAL service name, such as `s3` or `memory`. Built-in service adapters supply this internally. |
| `retries` | `5` | Maximum attempts configured on the OpenDAL retry layer |
| `write_concurrent` | `8` | Concurrent part uploads for opened writers |
| `write_chunk` | backend default | Part size in bytes for opened writers |

`write_concurrent` and `write_chunk` can also be passed to `fs.open` for a
single writer.

## fsspec settings

| Option | Default | Meaning |
| --- | --- | --- |
| `asynchronous` | `False` | Use the async implementation directly |
| `loop` | fsspec default | Event loop used by sync wrappers |
| `batch_size` | fsspec default | Maximum concurrent batch operations |
| `use_listings_cache` | `True` | Cache directory listings |
| `listings_expiry_time` | no expiry | Expire cached listings after this many seconds |
| `max_paths` | unlimited | Maximum cached directory listings |
| `skip_instance_cache` | `False` | Bypass fsspec filesystem instance reuse |
| `block_size` | fsspec default | Default buffer block size in bytes for files opened with a service adapter's `fs.open` |

## OpenDAL service settings

Pass native OpenDAL options such as `region`, `endpoint`, and `root` to the
filesystem constructor or through a library's `storage_options`. The
[OpenDAL service directory](https://opendal.apache.org/services/) lists every
backend's native options and environment credential behavior.

When using `OpendalFileSystem` or `opendal://` directly, supply the backend's
required scope option (for example, `bucket=` for S3):

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    endpoint="https://s3.amazonaws.com",
    region="us-east-1",
)
```

For built-in adapters with bucket, container, repository, or CID routing, see
{doc}`protocols` for URL forms and service-specific notes.

## Translated service options

Built-in service adapters accept common aliases from their native fsspec
implementations (`s3fs`, `gcsfs`, `adlfs`, `ossfs`, `webdav4`, `tosfs`,
`dropboxdrivefs`, `swiftspec`, `huggingface_hub`, `ipfsspec`, etc.). These
translations apply to both `opendal+<service>://` protocols and native
overrides; the raw `opendal://` protocol passes options to OpenDAL unchanged.

### Common aliases

| Input | OpenDAL equivalent | Applies to |
| --- | --- | --- |
| `endpoint_url` | `endpoint` | All endpoint-configurable adapters (S3, GCS, Azure Blob, OSS, WebDAV, COS, OBS, Swift, TOS, Hugging Face) |
| `default_block_size` | `block_size` | All built-in adapters except GCS and Azure Blob (use `block_size` directly there) |
| `anon=True` | `skip_signature="true"` | S3, Azure Blob, OSS, OBS, TOS |

### Service-specific aliases

| Adapter | Input | Meaning or OpenDAL equivalent |
| --- | --- | --- |
| S3 | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `session_token` |
| S3 | `client_kwargs` | Accepts `endpoint_url` and `region_name` (`endpoint`, `region`); other keys raise `ValueError` |
| S3 | `requester_pays=True` | Defaults `enable_request_payer` to `"true"` |
| GCS | `token="anon"` | Defaults `skip_signature` to `"true"` |
| OSS | `key`, `secret`, `token` | `access_key_id`, `access_key_secret`, `security_token` |
| WebDAV | `base_url` | `endpoint` |
| WebDAV | `auth=(username, password)` | `username`, `password` |
| COS | `key`, `secret`, `token` | `secret_id`, `secret_key`, `security_token` |
| OBS | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `security_token` |
| TOS | `key`, `secret`, `session_token` / `token` | `access_key_id`, `secret_access_key`, `security_token` |
| Dropbox | `token` | `access_token` |
| Hugging Face | `token=False` / `anon=True` | Omits authentication token for anonymous public access |
| IPFS | `gateway_addr` | `endpoint` (also reads `IPFS_GATEWAY` env var) |

Conflicting values for an alias and its OpenDAL equivalent raise `ValueError`.
Use native OpenDAL credential options for any credential form not listed above.
