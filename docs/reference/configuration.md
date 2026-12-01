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

## Translated service options

The S3, GCS, Azure Blob, OSS, and WebDAV adapters accept these selected options
from `s3fs`, `gcsfs`, `adlfs`, `ossfs`, and `webdav4`. The same translations apply
to the installed `opendal+` protocols and native overrides.

| Adapter | Input | Meaning or OpenDAL equivalent |
| --- | --- | --- |
| S3 | `key`, `secret`, `token` | `access_key_id`, `secret_access_key`, `session_token`, respectively |
| S3, GCS, Azure Blob, OSS, WebDAV | `endpoint_url` | `endpoint` |
| S3 | `client_kwargs` | Accepts `endpoint_url` and `region_name`, mapped to `endpoint` and `region`. Other keys raise `ValueError`. |
| S3 | `anon=True` | Defaults `skip_signature` to `"true"` |
| S3 | `requester_pays=True` | Defaults `enable_request_payer` to `"true"` |
| S3, OSS, WebDAV | `default_block_size` | `block_size` |
| GCS | `token="anon"` | Defaults `skip_signature` to `"true"` |
| Azure Blob | `anon=True` | Defaults `skip_signature` to `"true"` |
| OSS | `key`, `secret`, `token` | `access_key_id`, `access_key_secret`, `security_token`, respectively |
| OSS | `anon=True` | Defaults `skip_signature` to `"true"` |
| WebDAV | `base_url` | `endpoint` |
| WebDAV | `auth=(username, password)` | `username`, `password` |

Conflicting values for a renamed option and its equivalent raise
`ValueError`. Use native OpenDAL credential options for service-specific
credential forms outside this table.
