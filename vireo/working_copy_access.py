"""Share working-copy access stamps and publication locking without loading quota policy."""

import os
import threading
import time
from contextlib import contextmanager

# Publication paths may need to run quota enforcement before releasing the
# guard (for example, when a settings write lowers the ceiling while a slow
# RAW decode is in flight). Keep that nested enforcement serialized with
# other publishers without deadlocking the current thread.
_eviction_lock = threading.RLock()


@contextmanager
def working_copy_publication_guard(*, cancelled=None):
    """Serialize canonical publication with quota scan/delete passes.

    Preview supervisors can abandon a queued source lease on cancellation;
    ordinary publishers retain the existing blocking, reentrant behavior.
    """
    if cancelled is None:
        with _eviction_lock:
            yield
        return
    while not _eviction_lock.acquire(timeout=0.05):
        if cancelled():
            raise InterruptedError('Preview source lease cancelled')
    try:
        if cancelled():
            raise InterruptedError('Preview source lease cancelled')
        yield
    finally:
        _eviction_lock.release()


_ACCESS_TOUCH_INTERVAL_SECONDS = 6 * 60 * 60


def touch_working_copy_access(path):
    """Record a working-copy cache hit for eviction ordering.

    Advances the file's ATIME only, leaving its mtime stable. Callers
    that key off the working copy's mtime treat it as a content-version
    marker — ``_external_edit_handoff_path`` stamps the WC's mtime into
    the handoff meta and regenerates ``external-edits/<id>.jpg`` (via
    ``os.replace``) whenever it changes, which would overwrite anything
    the external editor saved into that file. Advancing atime instead
    keeps the content-version key stable while still giving
    ``_evict_once`` an LRU signal — it sorts by ``max(mtime_ns,
    atime_ns)`` for that reason.

    Display-cache freshness (``/photos/<id>/original``) also compares
    the render's mtime against its sources' mtimes; keeping the WC's
    mtime stable avoids spuriously invalidating that cache on serve.

    Throttled to ``_ACCESS_TOUCH_INTERVAL_SECONDS`` (using
    ``max(atime, mtime)`` as the current recency) so a burst of 1:1
    zoom requests costs one ``utime``. Best-effort: callers are
    serving bytes, so a failed stat/utime costs only eviction-ordering
    accuracy and must never fail the request. Returns True when the
    stamp moved.
    """
    if not path:
        return False
    now = time.time()
    try:
        stat_result = os.stat(path)
    except OSError:
        return False
    current_recency = max(stat_result.st_atime, stat_result.st_mtime)
    if now - current_recency < _ACCESS_TOUCH_INTERVAL_SECONDS:
        return False
    try:
        # Advance atime only; keep mtime as the content-version key.
        os.utime(path, (now, stat_result.st_mtime))
    except OSError:
        return False
    return True
