"""Removing a model from Settings, together with its Hugging Face cache copy."""

from __future__ import annotations

from typing import TYPE_CHECKING

from models import unregister_model
from services.hf_cache import purge_model, purge_outcome
from services.hf_cache_lock import cache_access

if TYPE_CHECKING:
    from services.service_types import JsonDict


@cache_access
def remove_model(model_id: str) -> JsonDict | None:
    """Delete a model's files, unregister it, then purge its cache copy.

    The cache copy only spares Repair and re-downloads the network, so once
    the user removes the model it is dead weight that Settings never lists.
    The purge runs after ``unregister_model`` returns: it reads the
    registrations again, and must not see the removed one.

    Returns ``None`` if the model is unknown, otherwise a dict with
    ``files_deleted`` (bool) and ``kept_path`` (str or ``None``). A cache
    purge that did not finish also reports ``ok=False`` and
    ``cache_cleanup``, so callers do not call the whole removal successful.
    """
    removed = unregister_model(model_id)
    if removed is None:
        return None
    hf_source = removed.pop("hf_source")
    return {**removed, **purge_outcome(lambda mid: purge_model(mid, hf_source=hf_source), model_id)}
