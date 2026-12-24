# Production use

Start with the defaults, measure the workload, and tune only the settings that
matter for your backend.

## Retries and layers

By default (`layers=None`), non-URI filesystems apply an OpenDAL retry layer
(`RetryLayerConfig(name="retry", max_times=5)`). Pass `layers=()` to disable
default retries, or pass an explicit `layers` sequence using `opendal.config`
to configure retries, timeouts, or concurrency limits:

```python
from datetime import timedelta

from opendal.config import RetryLayerConfig, TimeoutLayerConfig

from opendalfs import OpendalFileSystem

fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    region="us-east-1",
    layers=[
        TimeoutLayerConfig(name="timeout", timeout=timedelta(seconds=10)),
        RetryLayerConfig(name="retry", max_times=5),
    ],
)
```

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
