"""The RAW reads ``raw_mask_alignment`` needs, without importing ``image_loader``.

``image_loader`` belongs to the application's large import cycle
(``vireo/tests/test_import_graph.py``). ``image_edits`` and ``local_masks``
align camera masks while rendering and painting, and modules in that cycle
(``export``) import them, so the alignment may not import the loader. This
module is the port between them: ``image_loader`` installs itself here when
it is imported. Every linear RAW, and the source path stamped on it, comes
from ``image_loader``, so a process with a mask to align has the provider.

The provider is looked up on every call, never cached, so a test that
monkeypatches ``image_loader`` reaches these reads unchanged.
"""

from __future__ import annotations

from typing import Any, Protocol


class RawMaskSource(Protocol):
    RAW_EXTENSIONS: Any
    RAW_DECODE_LINEAR: str

    def aligned_source_state(self, path: Any) -> Any: ...

    def embedded_mask_reference(self, path: Any, edge: int) -> Any: ...

    def load_image(self, path: Any, *args: Any, **kwargs: Any) -> Any: ...


_provider: RawMaskSource | None = None


def install(provider: RawMaskSource) -> None:
    """Make ``provider`` the RAW source; the first one wins (see ``settings_source``)."""
    global _provider
    if _provider is None:
        _provider = provider


def installed() -> RawMaskSource:
    if _provider is None:
        raise RuntimeError(
            "No RAW source is installed for mask alignment. Import image_loader "
            "first; importing it installs it here. raw_mask_alignment never "
            "imports image_loader itself (vireo/tests/test_import_graph.py)."
        )
    return _provider
