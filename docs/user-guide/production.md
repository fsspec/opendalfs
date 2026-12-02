# Production use

Start with the defaults, measure the workload, and tune only the settings that
matter for your backend.

## Retries

`opendalfs` wraps every OpenDAL operator with OpenDAL's retry layer
(`retries=5` by default):

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("s3", bucket="my-bucket", region="us-east-1", retries=5)
```

Set `retries=0` if retries are already handled by an outer orchestrator or
client layer.

## Concurrent multipart writes

Opened write streams upload parts concurrently (`write_concurrent=8` by
default). Set `write_chunk` (in bytes) to control part size, or override either
setting per call in `fs.open(..., "wb")`:

```python
fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    region="us-east-1",
    write_concurrent=8,
    write_chunk=16 * 1024 * 1024,
)
```

## Backend capabilities

Optional operations such as server-side copy, rename, append, and multipart
upload depend on the target OpenDAL service. Unsupported operations raise
{exc}`opendalfs.errors.UnsupportedOperationError`. See
{doc}`../concepts/capabilities` for details.
