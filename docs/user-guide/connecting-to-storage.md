# Connecting to storage

Use a filesystem object when your code controls the connection. Use an
fsspec URL when a library constructs the filesystem for you.

## Construct a filesystem directly

Pass the OpenDAL service name and its options to
{class}`opendalfs.OpendalFileSystem`. This creates one operator for the
configured backend. For S3, supply a bucket and any other connection
options your storage requires.

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("s3", bucket="my-bucket", region="us-east-1")
```

Use keys relative to the operator's root, such as `reports/summary.csv`.

## Connect through fsspec

Installation provides `opendal+s3://`, `opendal+gcs://`, and
`opendal+azblob://` URLs. Pass the bucket or container in the URL and the
connection settings as keyword arguments.

```python
from fsspec.core import url_to_fs

url = "opendal+s3://my-bucket/reports/summary.csv"
fs, path = url_to_fs(url, region="us-east-1")
assert fs.unstrip_protocol(path) == url
```

Use `fs.open(path)` to read the object once you have configured access.
You can reuse this filesystem with paths in another bucket if the same
credentials and endpoint apply. Pass `bucket="my-bucket"` to pin it to that
bucket and use bare keys. For Azure Blob use `container=`.

If a library already uses native S3 URLs, wrap the call that resolves them in
`with override_protocols("s3"):`. See {doc}`../reference/protocols` for the
override lifecycle, the other native aliases, and the path rules.

## Register a protocol at runtime

Use {func}`opendalfs.register_service` before opening a URL for a service
without an installed entry point. For example, `register_service("oss")`
makes `opendal+oss://my-bucket/reports/summary.csv` available in the current
process. Services without an authority use three slashes, as in
`opendal+memory:///reports/summary.csv`.

The following pandas example uses the memory service so it can run without
credentials.

```python
import fsspec
import pandas as pd

from opendalfs import register_service

protocol = register_service("memory").protocol
fs = fsspec.filesystem(protocol)
fs.pipe_file("data/table.csv", b"name,value\nalice,1\nbob,2\n")

frame = pd.read_csv("opendal+memory:///data/table.csv")
assert frame["value"].tolist() == [1, 2]
```

For S3, pass connection options through the library's `storage_options`
argument, for example `storage_options={"region": "us-east-1"}` in
`pd.read_csv`. The S3, GCS, and Azure Blob adapters accept native OpenDAL
options and a selection of options from `s3fs`, `gcsfs`, and `adlfs`. See
{doc}`../reference/configuration` for the supported translations.

Use the provider's credential configuration or pass credentials from your
application's secret manager.
