"""How many bytes a directory tree holds on disk. Imports nothing first-party."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping


def directory_bytes(path: str, *, measured: Mapping[str, int] | None = None,
                    checkpoint: Callable[[], None] | None = None) -> int:
    """Logical file bytes without following nested symlinks or duplicate blobs."""
    if measured and path in measured:
        return measured[path]
    total = 0
    for root, dirs, files in os.walk(path):
        if checkpoint:
            checkpoint()
        remaining = []
        for name in dirs:
            child = os.path.join(root, name)
            if os.path.islink(child):
                continue
            if measured and child in measured:
                total += measured[child]
            else:
                remaining.append(name)
        dirs[:] = remaining
        for index, name in enumerate(files):
            if checkpoint and index % 256 == 0:
                checkpoint()
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                continue
    return total
