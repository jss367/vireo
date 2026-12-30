"""The photos a website shows on its front page, from a collection the user chose."""

from __future__ import annotations

from typing import TYPE_CHECKING

from site_render import FrontPage

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict

#: A front page loads every chosen photo at once, and each one is published.
FRONT_PAGE_LIMIT = 100


def choices(db: Database) -> list[JsonDict]:
    """The collections the Website page offers, without counting their photos."""
    return [{"id": row["id"], "name": row["name"]}
            for row in db.collections.list_for_picker() if not row["visual_json"]]


def request_error(body: JsonDict) -> str | None:
    """What is wrong with a publish request's ``front_page_collection``, or None."""
    collection_id = body.get("front_page_collection")
    if collection_id is None:
        return None
    if type(collection_id) is not int or collection_id < 1:
        return "front_page_collection must be a collection ID"
    if not body.get("species_preset"):
        return "Choose a photo selection before adding front page photos."
    return None


def chosen(db: Database, options: JsonDict) -> FrontPage | None:
    """The chosen collection's name and photos, or None when no collection is set.

    Call this before the publication binds its source, so a photo the source
    leaves out is counted by ``summary``.
    """
    collection_id = options.get("front_page_collection")
    if collection_id is None or not options["include_pages"]:
        return None
    collection = db.collections.get(collection_id)
    if collection is None:
        raise ValueError("The front page collection no longer exists. Choose another one.")
    if collection["visual_json"]:
        raise ValueError(f"{collection['name']} searches photos by description. "
                         "Choose a collection without a description search for the front page.")
    ids = db.collections.get_photo_ids(collection_id)
    if len(ids) > FRONT_PAGE_LIMIT:
        raise ValueError(f"{collection['name']} has {len(ids):,} photos. "
                         f"Choose a collection of at most {FRONT_PAGE_LIMIT} for the front page.")
    return FrontPage(collection["name"], tuple(ids))


def summary(front_page: FrontPage | None, published: set[int]) -> JsonDict:
    """How many of the chosen photos the site shows, for the publishing summary."""
    if front_page is None:
        return {}
    shown = sum(pid in published for pid in front_page.photo_ids)
    return {"front_page": {
        "name": front_page.title, "shown": shown, "left_out": len(front_page.photo_ids) - shown,
    }}
