# Seekable ZIP archives

Pass an OpenDAL-backed binary file to `zipfile.ZipFile`. It can seek to the central directory and open a named member without downloading and extracting every entry. The actual bytes fetched depend on the block size and the backend.

Run `uv run python examples/seekable_zip.py` from the project checkout. No credentials or external data are needed.

```{literalinclude} ../../examples/seekable_zip.py
:language: python
:lines: 3-
```
