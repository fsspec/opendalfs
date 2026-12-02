"""Run with: uv run python examples/seekable_zip.py"""

from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

from opendalfs import register_service


def read_member(fs, path, member):
    # ZipFile seeks to the archive directory before opening the selected entry.
    with fs.open(path, "rb", block_size=4096) as stream, ZipFile(stream) as archive:
        return archive.read(member)


if __name__ == "__main__":
    fs = register_service("memory")()
    buffer = BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        archive.writestr("zones.csv", "zone,name\n1,Airport\n")
        archive.writestr("license.txt", "Example data")
    fs.pipe_file("taxi.zip", buffer.getvalue())
    print(read_member(fs, "taxi.zip", "zones.csv").decode())
