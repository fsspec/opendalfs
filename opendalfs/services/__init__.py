from .alluxio import AlluxioFileSystem
from .azblob import AzBlobFileSystem
from .base import ServiceFileSystem
from .cos import COSFileSystem
from .dropbox import DropboxFileSystem
from .fs import LocalFileSystem
from .gcs import GCSFileSystem
from .gdrive import GDriveFileSystem
from .http import HTTPFileSystem
from .huggingface import HuggingFaceFileSystem
from .ipfs import IPFSFileSystem
from .memory import MemoryFileSystem
from .obs import OBSFileSystem
from .oss import OSSFileSystem
from .s3 import S3FileSystem
from .swift import SwiftFileSystem
from .tos import TOSFileSystem
from .webdav import WebDAVFileSystem

__all__ = [
    "AlluxioFileSystem",
    "AzBlobFileSystem",
    "COSFileSystem",
    "DropboxFileSystem",
    "GCSFileSystem",
    "GDriveFileSystem",
    "HTTPFileSystem",
    "HuggingFaceFileSystem",
    "IPFSFileSystem",
    "LocalFileSystem",
    "MemoryFileSystem",
    "OBSFileSystem",
    "OSSFileSystem",
    "S3FileSystem",
    "ServiceFileSystem",
    "SwiftFileSystem",
    "TOSFileSystem",
    "WebDAVFileSystem",
]
