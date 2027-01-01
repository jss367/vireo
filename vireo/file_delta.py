"""Describe a rewritten file as pieces of the file it was made from.

Changing a few metadata bytes makes ExifTool write a whole new photo whose
image data is the old photo's, moved by a few bytes. ``describe_changes``
finds those runs, so a computer that already holds the old file can build the
new one from a few kilobytes. The caller must check the result's digest: this
module describes how to build it, and does not prove that it was built.
"""

from __future__ import annotations

Piece = tuple[int, int] | bytes
"""``(offset, length)`` copied from the old file, or bytes the old file lacks."""

_PROBE = 64
"""Bytes that must match before a run counts. A shorter run is not worth naming."""

_CHUNK = 1 << 20
_LONGEST_STEP = 1 << 16


def _matching_length(old: memoryview, new: memoryview, src: int, pos: int) -> int:
    """How many bytes agree from ``old[src]`` and ``new[pos]`` on."""
    limit = min(len(old) - src, len(new) - pos)
    length = 0
    while length < limit:
        size = min(_CHUNK, limit - length)
        if old[src + length:src + length + size] == new[pos + length:pos + length + size]:
            length += size
            continue
        # The first difference is in this chunk: halve it until it is found.
        low, high = 0, size
        while high - low > 1:
            middle = (low + high) // 2
            start = length + low
            if old[src + start:src + length + middle] == new[pos + start:pos + length + middle]:
                low = middle
            else:
                high = middle
        return length + low
    return length


def _find(old: bytes, new: bytes, pos: int, shift: int) -> int:
    """Where ``old`` holds the bytes at ``new[pos]``, or -1."""
    probe = new[pos:pos + _PROBE]
    if len(probe) < _PROBE:
        return -1
    likely = pos + shift
    if likely >= 0 and old[likely:likely + _PROBE] == probe:
        return likely
    # Padding such as a run of zeros matches almost anywhere.
    return -1 if len(set(probe)) == 1 else old.find(probe)


def describe_changes(old: bytes, new: bytes) -> list[Piece]:
    """The pieces that, joined in order, make ``new``."""
    old_view, new_view = memoryview(old), memoryview(new)
    pieces: list[Piece] = []
    pos = unnamed = shift = 0
    step = 1
    while pos < len(new):
        src = _find(old, new, pos, shift)
        if src < 0:
            # Search less often the longer nothing matches, so that an
            # unrelated file costs a bounded number of searches.
            pos += step
            step = min(step * 2, _LONGEST_STEP)
            continue
        # A long step can land inside a run: take back what it skipped.
        while pos > unnamed and src > 0 and old[src - 1] == new[pos - 1]:
            pos, src = pos - 1, src - 1
        if pos > unnamed:
            pieces.append(new[unnamed:pos])
        length = _matching_length(old_view, new_view, src, pos)
        pieces.append((src, length))
        pos += length
        unnamed, shift, step = pos, src + length - pos, 1
    if unnamed < len(new):
        pieces.append(new[unnamed:])
    return pieces


def new_bytes(pieces: list[Piece]) -> int:
    """How many bytes of ``pieces`` the old file does not hold."""
    return sum(len(piece) for piece in pieces if isinstance(piece, bytes))
