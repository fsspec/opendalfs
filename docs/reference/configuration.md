# Configuration reference

`OpendalFileSystem` and the service adapters accept adapter settings, fsspec
settings, and OpenDAL service settings.

## Adapter settings

| Option | Default | Meaning |
| --- | --- | --- |
| `scheme` | required by `OpendalFileSystem` | OpenDAL service name, such as `s3` or `memory`. A service adapter supplies this internally. |
| `retries` | `5` | Maximum attempts configured on the OpenDAL retry layer |
| `write_concurrent` | `8` | Concurrent part uploads for opened writers |
| `write_chunk` | backend default | Part size in bytes for opened writers |

`write_concurrent` and `write_chunk` can also be passed to `fs.open` for one
writer.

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

Pass native OpenDAL options such as `region`, `endpoint`, and `root` to
the filesystem constructor or through a library's `storage_options`. The
[OpenDAL service directory](https://opendal.apache.org/services/) lists the
options and credential behavior for each backend.

When using `OpendalFileSystem` directly, set the required scope in the
OpenDAL options. For S3, set `bucket`.

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    endpoint="https://s3.amazonaws.com",
    region="us-east-1",
)
```

For an adapter with bucket or container routing, pass `bucket=` or
`container=` to pin the scope. Omit it to select the scope from each path.
See {doc}`protocols` for both path forms.

For Alluxio, pass the full REST proxy `endpoint`, for example
`http://localhost:39999`, and optionally a `root` directory. With `root="/warehouse"`,
`opendal+alluxio:///orders.parquet` selects `/warehouse/orders.parquet`.
The adapter does not implement `alluxiofs` worker discovery or underlying
filesystem fallback; its `alluxio` override leaves `alluxiofs://` untouched.

The IPFS adapter is read-only and needs an HTTP gateway. Pass `endpoint=` or
`gateway_addr=`, or set the `IPFS_GATEWAY` environment variable. A `root`
option must start with `/ipfs/` or `/ipns/`; omit it to select the CID or IPNS
name from each path.

## Translated service options

The built-in service adapters accept these selected options from their native
fsspec implementations (`s3fs`, `gcsfs`, `adlfs`, `ossfs`, `webdav4`, `tosfs`,
`dropboxdrivefs`, `huggingface_hub`, etc.). The same translations apply to the
installed `opendal+` protocols and native overrides.

| Adapter | Input | Meaning or OpenDAL equivalent |
| --- | --- | --- |
| S3 | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `session_token`, respectively |
| S3, GCS, Azure Blob, OSS, WebDAV, COS, OBS, Swift, TOS, Hugging Face | `endpoint_url` | `endpoint` |
| S3 | `client_kwargs` | Accepts `endpoint_url` and `region_name`, mapped to `endpoint` and `region`. Other keys raise `ValueError`. |
| S3, Azure Blob, OSS, OBS, TOS | `anon=True` | Defaults `skip_signature` to `"true"` |
| S3 | `requester_pays=True` | Defaults `enable_request_payer` to `"true"` |
| Alluxio, Google Drive, S3, OSS, WebDAV, COS, OBS, Swift, TOS, Dropbox, Hugging Face | `default_block_size` | `block_size` |
| GCS | `token="anon"` | Defaults `skip_signature` to `"true"` |
| OSS | `key`, `secret`, `token` | `access_key_id`, `access_key_secret`, `security_token`, respectively |
| WebDAV | `base_url` | `endpoint` |
| WebDAV | `auth=(username, password)` | `username`, `password` |
| COS | `key`, `secret`, `token` | `secret_id`, `secret_key`, `security_token`, respectively |
| OBS | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `security_token`, respectively |
| TOS | `key`, `secret`, `session_token` / `token` | `access_key_id`, `secret_access_key`, `security_token`, respectively |
| Dropbox | `token` | `access_token` |
| Hugging Face | `token=False` / `anon=True` | Omits authentication token for anonymous public access |
| IPFS | `gateway_addr` | `endpoint` |
| IPFS | `default_block_size` | `block_size` |

Conflicting values for a renamed option and its equivalent raise
`ValueError`. Use native OpenDAL credential options for service-specific
credential forms outside this table.

The Dropbox adapter accepts a short-lived `access_token`, or a
`refresh_token` with `client_id` and `client_secret` so OpenDAL refreshes the
token automatically. Set at most one of `access_token` and `refresh_token`.
A `client` object from the `dropbox` package raises `ValueError` because
OpenDAL talks to the Dropbox HTTP API directly.

For Google Drive, pass an OAuth `access_token`, or a `refresh_token` with
`client_id` and `client_secret`. `root` is a folder **path** in My Drive, not a
folder or shared-drive ID. The `gdrive-fsspec` authentication flows (`token`,
`creds`, `auth_kwargs`, `access`) and scope selectors (`drive`, `root_file_id`,
`spaces`) are not supported by this adapter. Use `opendal+gdrive:///Reports/file`
for a path relative to `root`.

### Swift account and container

Set `endpoint` to the account storage URL (for example,
`https://swift.example.org/v1/AUTH_project`) and pass `token` for authenticated
access. Unlike swiftspec's host-and-account URLs, `opendal+swift://reports/daily.csv`
selects the `reports` container at that endpoint. The native `swift://` override
uses the same container-first form. Set `container="reports"` to pin the scope.

To run the upstream fsspec open and pipe contracts against a disposable writable
container, set `OPENDAL_SWIFT_ENDPOINT`, `OPENDAL_SWIFT_CONTAINER` and, when
needed, `OPENDAL_SWIFT_TOKEN`. Then run `pytest tests/core/test_fsspec_abstract.py -k TestSwift`.
