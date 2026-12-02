from .alluxio import AlluxioFileSystem
from .azblob import AzBlobFileSystem
from .base import ServiceFileSystem
from .cos import COSFileSystem
from .dropbox import DropboxFileSystem
from .gcs import GCSFileSystem
from .gdrive import GDriveFileSystem
from .huggingface import HuggingFaceFileSystem
from .ipfs import IPFSFileSystem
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
    "HuggingFaceFileSystem",
    "IPFSFileSystem",
    "OBSFileSystem",
    "OSSFileSystem",
    "S3FileSystem",
    "ServiceFileSystem",
    "SwiftFileSystem",
    "TOSFileSystem",
    "WebDAVFileSystem",
]
