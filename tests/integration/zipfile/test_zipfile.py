from io import BytesIO
from zipfile import ZipFile

from examples.seekable_zip import read_member


def test_read_selected_member_from_seekable_archive(opendal_fs, opendal_root):
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("unrelated.bin", bytes(65536))
        archive.writestr("zones.csv", b"zone,name\n1,Airport\n")
    path = f"{opendal_root}/taxi.zip"
    opendal_fs.makedirs(opendal_root, exist_ok=True)
    opendal_fs.pipe_file(path, buffer.getvalue())
    assert read_member(opendal_fs, path, "zones.csv") == b"zone,name\n1,Airport\n"
