"""The exception a cancelled scan or directory walk raises.

It lives in a module of its own, importing nothing first-party, so code
that only needs to raise or catch cancellation (directory walkers,
``scanner.volume_outage``) does not have to import ``image_loader`` or
``scanner`` and join their import cycle. ``image_loader.ScanCancelled``
and ``scanner.ScanCancelled`` are this class.
"""


class ScanCancelled(RuntimeError):
    """Raised when a scan's or a directory walker's ``cancel_check``
    callable returns truthy."""
