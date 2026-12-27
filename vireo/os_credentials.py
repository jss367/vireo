"""Choose the operating system credential store for connected accounts."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from keyring.backend import KeyringBackend


def system_store() -> KeyringBackend:
    # Choose only OS-backed stores, including in a frozen desktop build where
    # package entry point discovery cannot be relied on.
    if sys.platform == "darwin":
        from keyring.backends.macOS import Keyring
    elif sys.platform == "win32":
        from keyring.backends.Windows import WinVaultKeyring as Keyring
    else:
        from keyring.backends.SecretService import Keyring
    store = Keyring()
    if store.priority <= 0:
        raise RuntimeError("Credential storage is unavailable")
    return store
