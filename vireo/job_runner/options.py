"""Options shared by background job launchers."""

from dataclasses import dataclass


@dataclass(frozen=True)
class JobVisibility:
    """Control history retention, runtime warnings, and attention badges."""

    ephemeral: bool = False
    runtime_warning: dict | None = None
    counts_for_badge: bool = True
