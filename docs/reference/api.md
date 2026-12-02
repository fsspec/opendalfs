# API reference

Import filesystems and registration helpers from `opendalfs`. Filesystem
operations follow the {class}`fsspec.spec.AbstractFileSystem` and
{class}`fsspec.asyn.AsyncFileSystem` interfaces.

## Filesystems

Use {class}`opendalfs.OpendalFileSystem` for a single OpenDAL operator. Use a
service adapter for bucket, container, or content-address routing and
service-specific option preparation. See {doc}`protocols` for path rules and
{doc}`configuration` for options.

````{eval-rst}
.. autoclass:: opendalfs.OpendalFileSystem
   :members:
   :show-inheritance:

.. autoclass:: opendalfs.ServiceFileSystem
   :members: prepare_options

.. autoclass:: opendalfs.S3FileSystem

.. autoclass:: opendalfs.GDriveFileSystem

.. autoclass:: opendalfs.GCSFileSystem

.. autoclass:: opendalfs.AlluxioFileSystem

.. autoclass:: opendalfs.AzBlobFileSystem

.. autoclass:: opendalfs.OSSFileSystem

.. autoclass:: opendalfs.WebDAVFileSystem

.. autoclass:: opendalfs.COSFileSystem

.. autoclass:: opendalfs.OBSFileSystem

.. autoclass:: opendalfs.SwiftFileSystem

.. autoclass:: opendalfs.TOSFileSystem

.. autoclass:: opendalfs.DropboxFileSystem

.. autoclass:: opendalfs.HuggingFaceFileSystem

.. autoclass:: opendalfs.IPFSFileSystem

.. autoclass:: opendalfs.HTTPFileSystem

.. autoclass:: opendalfs.LocalFileSystem

.. autoclass:: opendalfs.MemoryFileSystem
````

## Service lookup and registration

````{eval-rst}
.. autofunction:: opendalfs.all_services
````

Returns a sorted tuple of built-in service names and registered protocol names.

````{eval-rst}
.. autofunction:: opendalfs.get_service
````

Pass a service name such as `"gcs"` or a protocol such as `"opendal+gcs"` or
`"gs"` to get its adapter class. An unknown name raises
{exc}`opendalfs.errors.ServiceNotFoundError`.

````{eval-rst}
.. autofunction:: opendalfs.register_service
````

Pass an OpenDAL backend name or a {class}`opendalfs.ServiceFileSystem` subclass
(or use `@register_service` / `@register_service(protocol=...)` as a class
decorator). The return value is the registered adapter class. Use `protocol=`
to choose a name and `clobber=True` to allow replacing an existing fsspec
implementation.

````{eval-rst}
.. autofunction:: opendalfs.override_protocols

   :returns: An override handle with a ``restore()`` method that also works as a context manager.
   :rtype: ``ProtocolOverride``
````

The override takes effect immediately in the current process. With no
arguments, the function overrides all built-in native aliases. An unknown
service or alias raises {exc}`opendalfs.errors.ServiceNotFoundError`.

## Errors

Import these exceptions from `opendalfs.errors`.

````{eval-rst}
.. autoexception:: opendalfs.errors.OpendalFSError

.. autoexception:: opendalfs.errors.ServiceNotFoundError

.. autoexception:: opendalfs.errors.UnsupportedOperationError

.. autoexception:: opendalfs.errors.BucketScopeError
````
