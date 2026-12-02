# Quickstart

`opendalfs` requires Python 3.12 or newer:

```console
pip install opendalfs
```

## Read and write with `OpendalFileSystem`

OpenDAL's `memory` service runs locally with no credentials or disk state:

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("demo/hello.txt", b"hello from opendalfs\n")

assert fs.cat_file("demo/hello.txt") == b"hello from opendalfs\n"
assert fs.ls("demo", detail=False) == ["demo/hello.txt"]

with fs.open("demo/notes.txt", "wt") as stream:
    stream.write("written through fsspec\n")

with fs.open("demo/notes.txt", "rt") as stream:
    assert stream.read() == "written through fsspec\n"
```

## Open through an fsspec URL

Pass a URL to fsspec or any data library that accepts `storage_options`. For
generic backends, pass `scheme=` with `opendal://`:

```python
import fsspec
import pandas as pd

with fsspec.open("opendal:///demo/table.csv", "wb", scheme="memory") as stream:
    stream.write(b"name,value\nalice,1\nbob,2\n")

frame = pd.read_csv(
    "opendal:///demo/table.csv",
    storage_options={"scheme": "memory"},
)
assert frame["value"].tolist() == [1, 2]
```

For cloud and hub backends such as S3, GCS, Azure Blob, or Hugging Face Hub,
use the built-in `opendal+<service>://` protocols documented in
{doc}`connecting-to-storage` and {doc}`../reference/protocols`.
