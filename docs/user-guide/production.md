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

## Read and write options

Pass OpenDAL `WriteKwargs` and `ReadKwargs` through `write_options` and
`read_options` (at filesystem construction or per call in `open`, `open_async`,
`put_file`, `pipe_file`, `cat_file`, and `get_file`).

By default (`write_options=None`), writes use `{"concurrent": 8}` for
concurrent multipart uploads. Pass `write_options={}` to disable default write
options, or pass an explicit mapping to replace them:

```python
fs = OpendalFileSystem(
    "s3",
    bucket="my-bucket",
    region="us-east-1",
    write_options={"concurrent": 8, "chunk": 16 * 1024 * 1024},
    read_options={"concurrent": 4, "chunk": 4 * 1024 * 1024, "prefetch": 2},
)
```

## Backend capabilities

Optional operations such as server-side copy, rename, append, and multipart
upload depend on the target OpenDAL service. Unsupported operations raise
{exc}`opendalfs.errors.UnsupportedOperationError`. See
{doc}`../concepts/capabilities` for details.
