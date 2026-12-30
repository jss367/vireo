"""Review by encounter keeps an encounter's species control in reach.

An encounter has one species control, in its header. The header stays at the
top of the list while the encounter's photos scroll under it, and its species
menu shows in full where little of the card is left below the header.
"""
import json
import os
import re

import pytest
from playwright.sync_api import expect

from e2e.test_pipeline_review_group_reject import _write_grouped_pipeline_cache

pytestmark = pytest.mark.usefixtures("saved_pipeline_suggestions")

IS_OPEN = re.compile(r"\bopen\b")
SPECIES = [
    "Red-tailed Hawk", "Cooper's Hawk", "Osprey", "Bald Eagle", "Merlin",
    "Peregrine Falcon", "American Kestrel", "Northern Harrier", "Golden Eagle",
]


def _open_long_encounter(live_server, page):
    """One encounter of two bursts, with enough suggestions for a full-height
    species menu, in a window too short to show the whole encounter."""
    _write_grouped_pipeline_cache(live_server, live_server["data"]["photos"][:4])
    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path), f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as cache_file:
        cache = json.load(cache_file)
    encounter = cache["encounters"][0]
    encounter["species"] = SPECIES[:1]
    encounter["species_predictions"] = [
        {"species": name, "models": [{"model": "BioCLIP", "confidence": 0.8}]}
        for name in SPECIES
    ]
    with open(path, "w") as cache_file:
        json.dump(cache, cache_file)
    page.set_viewport_size({"width": 1000, "height": 460})
    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(4)


def _scroll_to_the_end(page):
    page.locator("#mainArea").evaluate("el => { el.scrollTop = el.scrollHeight; }")
    expect(page.locator(".burst-strip").last).to_be_in_viewport(ratio=1)


def _menu_covers_the_point_below_its_card(page):
    """Whether the open species menu is what shows just past the end of its
    encounter card, where a clipped menu would leave the page behind it."""
    return page.evaluate(
        """() => {
          const menu = document.querySelector('.species-dropdown.open').getBoundingClientRect();
          const card = document.querySelector('.encounter-card').getBoundingClientRect();
          if (menu.bottom < card.bottom + 20) return 'menu ends inside the card';
          const shown = document.elementFromPoint(menu.left + 20, card.bottom + 10);
          return Boolean(shown && shown.closest('.species-dropdown.open'));
        }"""
    )


def test_encounter_header_stays_at_the_top_while_its_photos_scroll(live_server, page):
    _open_long_encounter(live_server, page)

    # The species is named and confirmed in one place per encounter.
    expect(page.locator(".encounter-header")).to_have_count(1)
    expect(page.locator('.species-widget[data-level="encounter"]')).to_have_count(1)

    _scroll_to_the_end(page)
    assert page.locator("#mainArea").evaluate("el => el.scrollTop") > 100
    page.wait_for_function(
        """() => {
          const top = el => document.querySelector(el).getBoundingClientRect().top;
          return Math.abs(top('.encounter-header') - top('#mainArea')) <= 1;
        }"""
    )
    header = page.locator(".encounter-header")
    expect(header.locator(".species-name")).to_have_text("Red-tailed Hawk")
    expect(header.locator(".species-confirm-btn")).to_be_in_viewport(ratio=1)
    expect(header.get_by_test_id("reject-encounter")).to_be_in_viewport(ratio=1)


def test_species_menu_shows_in_full_past_the_end_of_its_card(live_server, page):
    _open_long_encounter(live_server, page)
    name = page.locator(".encounter-header .species-name")
    menu = page.locator("#spDrop_0_enc")

    # Under the stuck header at the end of a long encounter.
    _scroll_to_the_end(page)
    name.click()
    expect(menu).to_have_class(IS_OPEN)
    expect(menu.locator(".species-dropdown-item")).to_have_count(len(SPECIES))
    assert _menu_covers_the_point_below_its_card(page) is True
    name.click()
    expect(menu).not_to_have_class(IS_OPEN)

    # On a collapsed encounter, whose card is only its header.
    page.locator("#encChev0").click()
    expect(page.locator("#encBody0")).to_be_hidden()
    name.click()
    expect(menu).to_have_class(IS_OPEN)
    assert _menu_covers_the_point_below_its_card(page) is True
