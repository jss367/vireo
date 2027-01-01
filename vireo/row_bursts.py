"""Bursts among the photos of one species row, by folder and capture time.

Shared by the Highlights payload and the website feedback that promotes a
reviewed burst mate, so neither has to import the other.
"""

from datetime import datetime

# Two photos of a row are in one burst when they are in the same folder and
# no more than this many seconds apart, the gap Best Batch chains frames by.
BURST_GAP_SECONDS = 8.0
_EPOCH = datetime(1970, 1, 1)


def _capture_seconds(timestamp):
    """A capture time as seconds on the camera's clock, or None when it does
    not parse. A stored offset is dropped: frames of one burst share it."""
    try:
        taken = datetime.fromisoformat(str(timestamp))
    except (TypeError, ValueError):
        return None
    return (taken.replace(tzinfo=None) - _EPOCH).total_seconds()


def row_bursts(photos):
    """``{photo id: burst number}`` for the photos that share a burst.

    A burst is a run of ``photos`` in one folder, each taken within
    ``BURST_GAP_SECONDS`` of the next. Only the given photos chain, so a
    row's bursts depend on nothing outside the row. A photo with no usable
    capture time or folder is in no burst.
    """
    by_folder = {}
    for photo in photos:
        taken = _capture_seconds(photo.get("timestamp"))
        if taken is not None and photo.get("folder_id") is not None:
            by_folder.setdefault(photo["folder_id"], []).append((taken, photo["id"]))
    bursts = {}
    for frames in by_folder.values():
        frames.sort()
        start = 0
        for end in range(1, len(frames) + 1):
            if end < len(frames) and frames[end][0] - frames[end - 1][0] <= BURST_GAP_SECONDS:
                continue
            if end - start > 1:
                number = len(bursts)
                bursts.update((photo_id, number) for _taken, photo_id in frames[start:end])
            start = end
    return bursts
