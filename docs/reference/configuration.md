---
myst:
  html_meta:
    description: >-
      Configuration options for opendalfs: retries, concurrent multipart
      writes, block size, native OpenDAL service options, and option aliases.
---

# Configuration reference

`opendalfs` accepts three layers of options: adapter settings below, standard
{class}`fsspec.asyn.AsyncFileSystem` arguments (`asynchronous`,
`use_listings_cache`, `skip_instance_cache`, etc.), and native
[OpenDAL service options](https://opendal.apache.org/services/).

## Adapter settings

| Option | Default | Description |
| --- | --- | --- |
| `scheme` | required for `OpendalFileSystem` / `opendal://` | OpenDAL service name (for example `"s3"` or `"memory"`). Built-in adapters supply this automatically. |
| `retries` | `5` | Maximum attempts on OpenDAL's retry layer (`0` disables retries). |
| `write_concurrent` | `8` | Concurrent part uploads per opened writer (overridable in `fs.open`). |
| `write_chunk` | backend default | Part size in bytes for opened writers (overridable in `fs.open`). |
| `block_size` | fsspec default | Default read/write buffer size in bytes for built-in service adapters. |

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
