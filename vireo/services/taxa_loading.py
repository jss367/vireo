"""Loading a taxonomy file into the catalog's ``taxa`` tables.

``taxonomy.json`` is a file in the data root; keyword creation reads the
``taxa`` tables. The two come apart whenever the file arrives without the
load: a Process run downloads only the file, and a catalog that is replaced
or restored keeps the file it had. ``load_taxa_from_file`` is the load the
Settings download runs after fetching the file, and ``taxonomy_file_to_load``
says when a catalog needs it run on its own.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from services.service_types import JsonDict

log = logging.getLogger(__name__)


def taxonomy_file_to_load(db: Database) -> str | None:
    """The taxonomy file a catalog with no taxa should be loaded from, or None.

    None when the catalog already has taxa, when no usable file is on disk,
    and when the file's common-name index is outdated: loading that one
    links no keyword by common name, so the user has to download a new file.
    """
    from models import get_taxonomy_info

    if db.taxa.count():
        return None
    info = get_taxonomy_info()
    if not info["available"] or info.get("common_names_outdated"):
        return None
    return info["path"]


def load_taxa_from_file(db: Database, path: str, progress: Callable[[str], None], *,
                        report: Callable[[JsonDict], None] | None = None) -> JsonDict:
    """Fill the ``taxa`` tables from the taxonomy file at ``path`` and retype keywords.

    Returns ``taxa_loaded``, ``common_names_loaded`` and ``keywords_retyped``.
    A failure rolls back and raises, so the job that called this fails.
    """
    from taxonomy import (
        clear_taxonomy_cache,
        load_local_taxonomy,
        populate_taxa_db_from_json,
        seed_informal_groups,
    )

    # Release the cached parse before ``populate_taxa_db_from_json`` reads the
    # whole file again, so the two multi-gigabyte parses are never alive
    # together. ``download_taxonomy`` clears it for the same reason; startup
    # reaches this with the cache filled by the keyword-marking thread.
    clear_taxonomy_cache()
    # ``populate_taxa_db_from_json`` issues its INSERTs inside one open
    # transaction. Without the rollback a later commit on this connection
    # would write a partial table to disk.
    populated = False
    try:
        loaded = populate_taxa_db_from_json(db, path, progress_callback=progress, report=report)
        seed_informal_groups(db)
        populated = True
    finally:
        if not populated:
            db.rollback()

    # Retype existing keywords that match the taxonomy, so the user sees the
    # effect without restarting. The taxa are committed by now, and the
    # retype is idempotent, so a retry repeats only this step's work.
    progress("Retyping existing keywords...")
    # ``load_local_taxonomy`` drops the cached parse before it reads the
    # file, so two multi-gigabyte parses are never alive together, and it
    # seeds the cache for the next request. ``path=`` pins it to the file
    # the taxa came from: falling back to an older copy would retype
    # keywords from one taxonomy while the tables hold another.
    tax = load_local_taxonomy(path=path)
    if tax is None:
        raise RuntimeError(f"taxonomy unreadable: {path}")
    with db.transaction():
        retyped = db.keyword_taxa.mark_species(tax)
    log.info("Retyped %d existing keywords as taxonomy from %s", retyped, path)
    return {**loaded, "keywords_retyped": retyped}
