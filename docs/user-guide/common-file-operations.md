# Working with files

`OpendalFileSystem` implements standard `fsspec` methods (`open`, `pipe_file`,
`cat_file`, `info`, `ls`, `glob`, `find`, `copy`, `mv`, `get`, `put`, `rm`)
against the underlying OpenDAL operator:

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("data/example.txt", b"hello\n")
fs.copy("data/example.txt", "archive/example.txt")

assert fs.cat_file("archive/example.txt") == b"hello\n"
assert fs.glob("**/example.txt") == ["archive/example.txt", "data/example.txt"]
```

## Mutable mapping (`get_mapper`)

Libraries such as Zarr and Xarray accept an fsspec mapping:

```python
mapper = fs.get_mapper("arrays/example.zarr")
mapper["metadata.json"] = b"{}"
assert mapper["metadata.json"] == b"{}"
```

## Async API

`OpendalFileSystem` subclasses {class}`fsspec.asyn.AsyncFileSystem`. Inside an
active event loop, pass `asynchronous=True` and await the coroutine methods
directly:

```python
import asyncio

from opendalfs import OpendalFileSystem


async def main():
    async_fs = OpendalFileSystem("memory", asynchronous=True)
    await async_fs._pipe_file("result.bin", b"result")
    assert await async_fs._cat_file("result.bin") == b"result"


asyncio.run(main())
```

## Listing and instance caching

`opendalfs` inherits fsspec's directory listing and instance caches. Pass
`use_listings_cache`, `listings_expiry_time`, or `skip_instance_cache=True` to
control them, and call `fs.invalidate_cache(path)` after out-of-band updates.
