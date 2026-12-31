import json
import os
import re
from urllib.parse import urlsplit

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure

pytestmark = pytest.mark.usefixtures("saved_pipeline_suggestions")


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _write_predictionless_pipeline_cache(live_server, photo_ids):
    db = live_server["db"]
    # Undo rebuilds species from the catalog too; keep the fixture truly
    # predictionless there as well as in the saved snapshot.
    db.predictions.clear(collection_photo_ids=photo_ids)
    db.commit()
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids,
                        "species_predictions": [],
                        "species_override": None,
                    }
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def _write_multi_subject_pipeline_cache(live_server, photo_ids):
    _write_predictionless_pipeline_cache(live_server, photo_ids)
    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as f:
        cache = json.load(f)
    cache["photos"][0]["species_top5"] = [
        ["American Wigeon", 0.98, "BioCLIP"],
        ["Blue-winged Teal", 0.91, "BioCLIP"],
    ]
    cache["photos"][0]["subjects"] = [
        {
            "detection_id": 40633,
            "box": {"x": 0.07, "y": 0.47, "w": 0.11, "h": 0.18},
            "detection_confidence": 0.66,
            "category": "animal",
            "predictions": [["American Wigeon", 0.98, "BioCLIP"]],
        },
        {
            "detection_id": 40634,
            "box": {"x": 0.47, "y": 0.42, "w": 0.10, "h": 0.15},
            "detection_confidence": 0.24,
            "category": "animal",
            "predictions": [["Blue-winged Teal", 0.91, "BioCLIP"]],
        },
    ]
    with open(path, "w") as f:
        json.dump(cache, f)


def _write_confirmation_pipeline_cache(live_server, photo_ids):
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    species = ["Red-tailed Hawk", "American Robin"]
    photos = []
    photo_species = []
    for idx, row in enumerate(rows):
        species_name = species[idx % len(species)]
        photo_species.append(species_name)
        photos.append({
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
            "confirmed_species": species_name if idx == 0 else None,
        })
    encounters = []
    for idx, photo in enumerate(photos):
        species_name = photo_species[idx]
        confirmed = idx == 0
        encounters.append(
            {
                "photo_ids": [photo["id"]],
                "photo_count": 1,
                "burst_count": 1,
                "time_range": [photo["timestamp"], photo["timestamp"]],
                "species": [species_name],
                "species_predictions": [
                    {"species": species_name, "models": [{"confidence": 0.92}]},
                ],
                "species_confirmed": confirmed,
                "confirmed_species": species_name if confirmed else None,
                "bursts": [
                    {
                        "photo_ids": [photo["id"]],
                        "species_predictions": [
                            {"species": species_name, "models": [{"confidence": 0.92}]},
                        ],
                        "species_override": (
                            {"species": species_name, "confirmed": True}
                            if confirmed
                            else None
                        ),
                    }
                ],
            }
        )
    cache = {
        "photos": photos,
        "encounters": encounters,
        "summary": {
            "total_photos": len(photos),
            "encounter_count": len(encounters),
            "burst_count": len(encounters),
            "keep_count": 0,
            "review_count": len(photos),
            "reject_count": 0,
            "rarity_protected": 0,
            "confirmed_count": 1,
            "unconfirmed_count": len(photos) - 1,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def _write_species_conflict_pipeline_cache(live_server, photo_ids):
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = []
    predictions = [
        [("Mute Swan", 0.93, "Bird model"), ("Little Grebe", 0.04, "Bird model")],
        [("Little Grebe", 0.96, "Bird model"), ("Mute Swan", 0.04, "Bird model")],
        [("Little Grebe", 0.88, "Bird model"), ("Mute Swan", 0.09, "Bird model")],
    ]
    for row, species_top5 in zip(rows, predictions, strict=True):
        photos.append(
            {
                "id": row["id"],
                "filename": row["filename"],
                "timestamp": row["timestamp"],
                "label": "REVIEW",
                "quality_composite": 0.5,
                "flag": "none",
                "rating": 0,
                "species_top5": species_top5,
            }
        )

    ids = [photo["id"] for photo in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 2,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": ["Mute Swan", 0.35],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids[:1],
                        "species_predictions": [],
                        "species_override": None,
                    },
                    {
                        "photo_ids": ids[1:],
                        "species_predictions": [],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def _review_result_for_ids(live_server, photo_ids):
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    return {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1 if ids else 0,
                "time_range": [
                    photos[0]["timestamp"] if photos else None,
                    photos[-1]["timestamp"] if photos else None,
                ],
                "species": [],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [{"photo_ids": ids, "species_predictions": []}]
                if ids else [],
            }
        ] if ids else [],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1 if ids else 0,
            "burst_count": 1 if ids else 0,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }


def test_predictionless_pipeline_encounter_can_add_species(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    species_name = page.locator(".species-widget .species-name").first
    expect(species_name).to_have_text("Add species")
    species_name.click()

    input_box = page.locator(".species-dropdown.open input").first
    input_box.fill("Yellow-breasted Chat")
    input_box.press("Enter")
    page.locator('#speciesConfirmationPreview .species-preview-apply').click()

    expect(species_name).to_have_text("Yellow-breasted Chat")

    db = live_server["db"]
    rows = db.conn.execute(
        """
        SELECT p.id
        FROM photos p
        JOIN photo_keywords pk ON pk.photo_id = p.id
        JOIN keywords k ON k.id = pk.keyword_id
        WHERE p.id IN (?, ?) AND k.name = ? AND k.is_species = 1
        """,
        (*photo_ids, "Yellow-breasted Chat"),
    ).fetchall()
    assert {r["id"] for r in rows} == set(photo_ids)

    page.locator('#historyUndoBtn').click()
    expect(species_name).to_have_text('Add species')
    page.locator('#historyRedoBtn').click()
    expect(species_name).to_have_text('Yellow-breasted Chat')
    page.reload()
    expect(species_name).to_have_text('Yellow-breasted Chat')


@pytest.mark.parametrize("time_format", ["12h", "24h"])
def test_pipeline_review_encounter_time_range_includes_capture_date(
    live_server, page, time_format
):
    page.request.post(live_server["url"] + "/api/config", data={"time_format": time_format})
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)

    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as f:
        cache = json.load(f)
    cache["encounters"][0]["time_range"] = [
        "2026-08-15T10:12:03",
        "2026-08-15T10:15:47",
    ]
    with open(path, "w") as f:
        json.dump(cache, f)

    page.goto(f"{live_server['url']}/pipeline/review")

    same_day = page.locator(
        ".encounter-meta > span",
        has_text=("Aug 15, 2026 · 10:12:03 AM–10:15:47 AM" if time_format == "12h"
                  else "Aug 15, 2026 · 10:12:03–10:15:47"),
    )
    expect(same_day).to_have_count(1)

    page.evaluate(
        """() => {
            pipelineReviewState.pipelineResults.encounters[0].time_range = [
                '2026-08-15T23:59:52',
                '2026-08-16T00:01:14'
            ];
            pageModules.results.renderResults();
        }"""
    )
    across_days = page.locator(
        ".encounter-meta > span",
        has_text=("Aug 15, 2026 11:59:52 PM – Aug 16, 2026 12:01:14 AM" if time_format == "12h"
                  else "Aug 15, 2026 23:59:52 – Aug 16, 2026 00:01:14"),
    )
    expect(across_days).to_have_count(1)


def test_pipeline_review_can_hide_encounters_without_species_suggestions(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][:3]
    _write_confirmation_pipeline_cache(live_server, photo_ids)

    # Keep one confirmed suggestion and one unconfirmed suggestion, then turn
    # the final encounter into the exact state rendered as "Add species".
    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as f:
        cache = json.load(f)
    missing = cache["encounters"][-1]
    missing["species"] = []
    missing["species_predictions"] = []
    missing["bursts"][0]["species_predictions"] = []
    with open(path, "w") as f:
        json.dump(cache, f)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator(".encounter-card")).to_have_count(3)
    expect(page.locator(".species-widget .species-name.missing")).to_have_count(1)

    hide_missing = page.locator("#hideWithoutSuggestionsBtn")
    hide_missing.click()
    expect(hide_missing).to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator(".encounter-card")).to_have_count(2)
    expect(page.locator(".species-widget .species-name.missing")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (2)")

    # The new toggle composes with Hide confirmed to leave only suggested,
    # unconfirmed encounters, and both settings survive a reload.
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    page.reload()
    expect(hide_missing).to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator("#hideConfirmedBtn")).to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator(".encounter-card")).to_have_count(1)

    hide_missing.click()
    expect(page.locator(".encounter-card")).to_have_count(2)
    expect(page.locator(".species-widget .species-name.missing")).to_have_count(1)


def test_pipeline_review_search_matches_filename_without_species_predictions(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    search = page.locator("#speciesFilterInput")
    expect(search).to_have_attribute("placeholder", "Search species or filename...")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("hawk2.jpg")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")

    search.fill("not-a-photo.jpg")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")


def _write_low_confidence_consensus_pipeline_cache(live_server, photo_ids):
    """Cache an encounter whose consensus label sits below the default slider.

    The classifier picks 'Mute Swan' as the encounter-level winner with an
    average confidence of 0.35 (below the default 40% slider). Every
    prediction that shares that species also stays under the threshold, so
    the encounter should NOT match a species search unless the user drops
    the slider below 35%.
    """
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": ["Mute Swan", 0.35],
                "species_predictions": [
                    {
                        "species": "Mute Swan",
                        "count": len(ids),
                        "avg_confidence": 0.35,
                        "models": [{"model": "Bird model", "confidence": 0.35}],
                    }
                ],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids,
                        "species_predictions": [],
                        "species_override": None,
                    }
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_respects_min_confidence_for_consensus_label(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_low_confidence_consensus_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")
    search.fill("Mute Swan")

    # The consensus label is displayed on the card but its confidence (0.35)
    # is below the default 40% slider, so the search must not match through
    # the encounter's classifier-derived label.
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # Dropping the slider under the prediction's confidence brings the
    # encounter back — the search still works, just gated by the threshold.
    page.evaluate("pageModules.viewControls.setMinConfidence(30)")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")


def _write_unconfirmed_burst_override_pipeline_cache(live_server, photo_ids):
    """Cache an encounter whose burst carries an unconfirmed classifier-derived
    override (as `detach-photo` and group-review paths stamp them). The override
    species also has a burst-level prediction with confidence 0.35 — below the
    default 40% slider — so searching that species must NOT match through the
    unconfirmed override; only the threshold-gated prediction path applies.
    """
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids,
                        "species_predictions": [
                            {
                                "species": "Mute Swan",
                                "count": len(ids),
                                "avg_confidence": 0.35,
                                "models": [{"model": "Bird model", "confidence": 0.35}],
                            }
                        ],
                        "species_override": {"species": "Mute Swan", "confirmed": False},
                    }
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_gates_unconfirmed_burst_override(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_unconfirmed_burst_override_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")
    search.fill("Mute Swan")

    # The burst override is unconfirmed (classifier-derived) and its backing
    # prediction sits at 0.35 — below the default 40% slider — so the search
    # must not surface it via the override bypass.
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # Dropping the slider below the prediction's confidence brings the
    # encounter back through the gated burst prediction path.
    page.evaluate("pageModules.viewControls.setMinConfidence(30)")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")


def _write_confirmed_burst_override_pipeline_cache(live_server, photo_ids):
    """Cache an encounter whose burst carries a *confirmed* override for a
    species with no supporting predictions. Confirmed overrides are manual
    labels, so they must bypass the confidence slider regardless of any
    classifier prediction (or lack thereof).
    """
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids,
                        "species_predictions": [],
                        "species_override": {"species": "Mute Swan", "confirmed": True},
                    }
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def _write_mixed_confirmed_burst_pipeline_cache(live_server, hawk_id, robin_id):
    """Cache an encounter with two bursts: the first (confirmed) burst carries
    a confirmed override for 'Red-tailed Hawk' with filename hawk1.jpg; the
    second (unconfirmed) burst has no override and holds robin1.jpg. When Hide
    confirmed is on, the confirmed burst should not contribute its species or
    filename to the search — otherwise queries for the hidden burst's content
    would surface the unrelated visible burst.
    """
    db = live_server["db"]
    rows = db.conn.execute(
        "SELECT id, filename, timestamp FROM photos WHERE id IN (?, ?) ORDER BY id",
        (hawk_id, robin_id),
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    hawk_photo = next(p for p in photos if p["id"] == hawk_id)
    robin_photo = next(p for p in photos if p["id"] == robin_id)
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": [hawk_photo["id"], robin_photo["id"]],
                "photo_count": 2,
                "burst_count": 2,
                "time_range": [hawk_photo["timestamp"], robin_photo["timestamp"]],
                "species": [],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": [hawk_photo["id"]],
                        "species_predictions": [],
                        "species_override": {
                            "species": "Red-tailed Hawk",
                            "confirmed": True,
                        },
                    },
                    {
                        "photo_ids": [robin_photo["id"]],
                        "species_predictions": [
                            {
                                "species": "American Robin",
                                "count": 1,
                                "avg_confidence": 0.92,
                                "models": [
                                    {"model": "Bird model", "confidence": 0.92}
                                ],
                            }
                        ],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": 2,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 2,
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_scopes_to_visible_bursts_with_hide_confirmed(
    live_server, page
):
    photos = live_server["data"]["photos"]
    # hawk1.jpg (index 0) goes in the confirmed burst; robin1.jpg (index 3) is
    # the visible unconfirmed burst.
    _write_mixed_confirmed_burst_pipeline_cache(live_server, photos[0], photos[3])

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(2)

    # Baseline (Hide confirmed off): both burst species and filenames match.
    search = page.locator("#speciesFilterInput")
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)
    search.fill("hawk1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)

    # With Hide confirmed on, searching the hidden burst's confirmed override
    # species must NOT match — otherwise the encounter would surface with only
    # its unrelated visible burst rendered.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # Same for the hidden burst's filename.
    search.fill("hawk1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # The visible burst's species and filename still match.
    search.fill("American Robin")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    search.fill("robin1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    # Toggling Hide confirmed back off restores matches on the confirmed
    # burst's species/filename.
    page.locator("#hideConfirmedBtn").click()
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")


def _write_aggregate_from_confirmed_burst_pipeline_cache(
    live_server, hawk_id, robin_id
):
    """Cache an encounter whose two bursts both contribute classifier
    predictions to the encounter-level aggregate. The confirmed burst
    predicts 'Red-tailed Hawk' at 0.92; the unconfirmed burst predicts
    'American Robin' at 0.92. The encounter aggregate carries both species,
    which is the shape the pipeline actually serializes (species_predictions
    is rolled up from every photo in the encounter). Under Hide confirmed,
    searching 'Red-tailed Hawk' must not surface the encounter — the only
    evidence for that species is in the hidden burst.
    """
    db = live_server["db"]
    rows = db.conn.execute(
        "SELECT id, filename, timestamp FROM photos WHERE id IN (?, ?) ORDER BY id",
        (hawk_id, robin_id),
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    hawk_photo = next(p for p in photos if p["id"] == hawk_id)
    robin_photo = next(p for p in photos if p["id"] == robin_id)
    hawk_pred = {
        "species": "Red-tailed Hawk",
        "count": 1,
        "avg_confidence": 0.92,
        "models": [{"model": "Bird model", "confidence": 0.92}],
    }
    robin_pred = {
        "species": "American Robin",
        "count": 1,
        "avg_confidence": 0.92,
        "models": [{"model": "Bird model", "confidence": 0.92}],
    }
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": [hawk_photo["id"], robin_photo["id"]],
                "photo_count": 2,
                "burst_count": 2,
                "time_range": [hawk_photo["timestamp"], robin_photo["timestamp"]],
                "species": [],
                # Aggregate rolled up from every photo — includes the hawk
                # prediction contributed by the confirmed burst.
                "species_predictions": [hawk_pred, robin_pred],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": [hawk_photo["id"]],
                        "species_predictions": [hawk_pred],
                        "species_override": {
                            "species": "Red-tailed Hawk",
                            "confirmed": True,
                        },
                    },
                    {
                        "photo_ids": [robin_photo["id"]],
                        "species_predictions": [robin_pred],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": 2,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 2,
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_scopes_aggregate_predictions_to_visible_bursts(
    live_server, page
):
    photos = live_server["data"]["photos"]
    # hawk1.jpg goes in the confirmed burst; robin1.jpg is the visible burst.
    _write_aggregate_from_confirmed_burst_pipeline_cache(
        live_server, photos[0], photos[3]
    )

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(2)

    search = page.locator("#speciesFilterInput")

    # Baseline (Hide confirmed off): the aggregate carries both species, so
    # 'Red-tailed Hawk' matches via either the confirmed burst's override or
    # the encounter aggregate.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)

    # With Hide confirmed on, the encounter aggregate still contains
    # 'Red-tailed Hawk' (rolled up from the hidden burst), but no visible
    # burst supports it — searching must not surface the encounter with only
    # the unrelated Robin burst rendered.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # The visible burst's species still matches.
    search.fill("American Robin")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")


def _write_mixed_encounter_prior_label_pipeline_cache(
    live_server, hawk_id, robin_id
):
    """Cache a mixed encounter where the encounter-level confirmation was
    withdrawn (species_confirmed=False) but the serializer keeps the prior
    'Red-tailed Hawk' label in enc.confirmed_species for replacement flows.
    The only burst still carrying that label is a confirmed override on the
    hawk burst (which Hide confirmed will hide); the visible robin burst has
    no override. Searching the prior label under Hide confirmed must not
    surface the encounter.
    """
    db = live_server["db"]
    rows = db.conn.execute(
        "SELECT id, filename, timestamp FROM photos WHERE id IN (?, ?) ORDER BY id",
        (hawk_id, robin_id),
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    hawk_photo = next(p for p in photos if p["id"] == hawk_id)
    robin_photo = next(p for p in photos if p["id"] == robin_id)
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": [hawk_photo["id"], robin_photo["id"]],
                "photo_count": 2,
                "burst_count": 2,
                "time_range": [hawk_photo["timestamp"], robin_photo["timestamp"]],
                "species": [],
                "species_predictions": [],
                # Mixed encounter: the encounter itself is unconfirmed, but a
                # prior label survives (serializer keeps it for replacement).
                "species_confirmed": False,
                "confirmed_species": "Red-tailed Hawk",
                "bursts": [
                    {
                        "photo_ids": [hawk_photo["id"]],
                        "species_predictions": [],
                        "species_override": {
                            "species": "Red-tailed Hawk",
                            "confirmed": True,
                        },
                    },
                    {
                        "photo_ids": [robin_photo["id"]],
                        "species_predictions": [
                            {
                                "species": "American Robin",
                                "count": 1,
                                "avg_confidence": 0.92,
                                "models": [
                                    {"model": "Bird model", "confidence": 0.92}
                                ],
                            }
                        ],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": 2,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 2,
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_scopes_mixed_encounter_prior_label(
    live_server, page
):
    photos = live_server["data"]["photos"]
    _write_mixed_encounter_prior_label_pipeline_cache(
        live_server, photos[0], photos[3]
    )

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(2)

    search = page.locator("#speciesFilterInput")

    # Baseline (Hide confirmed off): the prior encounter label is still
    # searchable because the confirmed burst carrying it is visible.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)

    # With Hide confirmed on, only the robin burst renders. The encounter is
    # unconfirmed, but renderSpeciesWidget still inherits and displays
    # `enc.confirmed_species` on the no-override robin burst, so the visible
    # burst-level widget reads 'Red-tailed Hawk'. Searching that label must
    # therefore surface the encounter — the visible burst is displaying it.
    # Only the robin photo is counted because the confirmed hawk burst
    # remains hidden.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    # The visible burst's species still matches.
    search.fill("American Robin")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")


def _write_visible_burst_below_threshold_pipeline_cache(
    live_server, hawk_id, robin_id
):
    """Cache an encounter whose encounter-level aggregate carries 'Peregrine
    Falcon' at high confidence (rolled up from the hidden confirmed hawk
    burst), while the visible robin burst only has a below-threshold Falcon
    prediction. Under Hide confirmed at the default 40% slider, the aggregate
    passes the threshold gate but the visible burst's own Falcon evidence is
    below it — searching 'Peregrine Falcon' must not surface the encounter.
    """
    db = live_server["db"]
    rows = db.conn.execute(
        "SELECT id, filename, timestamp FROM photos WHERE id IN (?, ?) ORDER BY id",
        (hawk_id, robin_id),
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    hawk_photo = next(p for p in photos if p["id"] == hawk_id)
    robin_photo = next(p for p in photos if p["id"] == robin_id)
    hidden_pred = {
        "species": "Peregrine Falcon",
        "count": 1,
        "avg_confidence": 0.9,
        "models": [{"model": "Bird model", "confidence": 0.9}],
    }
    visible_pred = {
        "species": "Peregrine Falcon",
        "count": 1,
        "avg_confidence": 0.1,
        "models": [{"model": "Bird model", "confidence": 0.1}],
    }
    # Aggregate carries a Falcon entry whose top model confidence passes
    # the default slider — but that evidence comes from the hidden burst.
    aggregate_pred = {
        "species": "Peregrine Falcon",
        "count": 2,
        "avg_confidence": 0.5,
        "models": [{"model": "Bird model", "confidence": 0.9}],
    }
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": [hawk_photo["id"], robin_photo["id"]],
                "photo_count": 2,
                "burst_count": 2,
                "time_range": [hawk_photo["timestamp"], robin_photo["timestamp"]],
                "species": [],
                "species_predictions": [aggregate_pred],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": [hawk_photo["id"]],
                        "species_predictions": [hidden_pred],
                        "species_override": {
                            "species": "Red-tailed Hawk",
                            "confirmed": True,
                        },
                    },
                    {
                        "photo_ids": [robin_photo["id"]],
                        "species_predictions": [visible_pred],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": 2,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 2,
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_gates_visible_burst_support_by_confidence(
    live_server, page
):
    photos = live_server["data"]["photos"]
    _write_visible_burst_below_threshold_pipeline_cache(
        live_server, photos[0], photos[3]
    )

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(2)

    search = page.locator("#speciesFilterInput")

    # Baseline (Hide confirmed off): the aggregate Falcon prediction passes
    # the slider and matches.
    search.fill("Peregrine Falcon")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)

    # With Hide confirmed on, the aggregate still passes threshold, but the
    # only visible burst has Falcon at 0.1 — below the 40% default. Aggregate
    # search must require threshold-passing visible-burst support, so it
    # does not surface the encounter.
    search.fill("Peregrine Falcon")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # Dropping the slider so the visible burst's Falcon prediction meets the
    # threshold brings the encounter back — visible-burst support is now real.
    page.evaluate("pageModules.viewControls.setMinConfidence(5)")
    search.fill("Peregrine Falcon")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")


def test_pipeline_review_search_matches_confirmed_burst_override(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_confirmed_burst_override_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")
    search.fill("Mute Swan")

    # Confirmed manual overrides bypass the slider — the encounter must match
    # even at the default threshold with no classifier predictions.
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")


def _write_legacy_raw_burst_pipeline_cache(live_server, photo_ids):
    """Cache an unconfirmed encounter whose ``bursts`` entries are the
    legacy raw photo-id array shape this page still supports — no
    per-burst ``species_predictions`` or ``species_override``. The
    encounter-level aggregate carries the classifier prediction. Under
    Hide confirmed, the search must still match the aggregate species
    even though no burst carries per-burst prediction evidence.
    """
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                "species_predictions": [
                    {
                        "species": "Mute Swan",
                        "count": len(ids),
                        "avg_confidence": 0.9,
                        "models": [{"model": "Bird model", "confidence": 0.9}],
                    }
                ],
                "species_confirmed": False,
                "confirmed_species": None,
                # Legacy raw shape: burst is the photo-id array itself,
                # not an object with species_predictions/species_override.
                "bursts": [ids],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_falls_back_to_aggregate_for_legacy_bursts(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_legacy_raw_burst_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")

    # Baseline: aggregate prediction matches.
    search.fill("Mute Swan")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()

    # None of the legacy bursts are confirmed, so the encounter is still
    # entirely visible. Because the bursts don't carry per-burst
    # prediction data, the visible-burst gate must fall back to the
    # aggregate — searching the aggregate species must still match.
    search.fill("Mute Swan")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(f" ({len(photo_ids)})")


def _write_mixed_legacy_and_object_burst_pipeline_cache(live_server, photo_ids):
    """Cache an unconfirmed encounter whose ``bursts`` mix the legacy raw
    photo-id array shape (no per-burst predictions) with an object burst
    that carries its own ``species_predictions``. The GRM detach flow
    can leave the source burst as a raw array while appending a new
    object burst, so search under Hide confirmed must still match the
    encounter aggregate species — the raw burst is opaque to the visible-
    burst gate and might well be the source of the aggregate species.
    """
    assert len(photo_ids) >= 2, "need at least two photos to split into two bursts"
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    raw_ids = ids[:1]
    object_ids = ids[1:]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 2,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                # Aggregate carries a species that only the opaque raw
                # burst could source (the object burst below predicts a
                # different species).
                "species_predictions": [
                    {
                        "species": "Mute Swan",
                        "count": len(ids),
                        "avg_confidence": 0.9,
                        "models": [{"model": "Bird model", "confidence": 0.9}],
                    }
                ],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    # Legacy raw shape — no per-burst prediction data.
                    raw_ids,
                    # Object burst that predicts a different species than
                    # the aggregate. It stays visible under Hide confirmed
                    # (no override), so the visible-burst gate must not
                    # exclude the aggregate species just because this
                    # burst doesn't back it.
                    {
                        "photo_ids": object_ids,
                        "species_predictions": [
                            {
                                "species": "Trumpeter Swan",
                                "count": len(object_ids),
                                "avg_confidence": 0.85,
                                "models": [
                                    {"model": "Bird model", "confidence": 0.85}
                                ],
                            }
                        ],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_falls_back_to_aggregate_for_mixed_legacy_bursts(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][1:4]
    _write_mixed_legacy_and_object_burst_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")

    # Baseline: aggregate prediction matches without any filtering.
    search.fill("Mute Swan")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()

    # No burst is confirmed, so the whole encounter is still visible.
    # The visible bursts are mixed (one raw legacy array, one object).
    # Because the raw burst is opaque to the visible-burst gate — it
    # cannot report which species it contributes to the aggregate — the
    # gate must fall back to trusting the aggregate. Searching the
    # aggregate species must therefore still match, even though the
    # object visible burst predicts a different species.
    search.fill("Mute Swan")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(f" ({len(photo_ids)})")


def _write_mixed_shape_hidden_object_burst_pipeline_cache(
    live_server, raw_id, hidden_id
):
    """Cache an encounter with a visible legacy raw burst alongside a hidden
    object burst that carries a confirmed override. The aggregate carries the
    hidden burst's confirmed species — the GRM detach flow can leave the raw
    source burst opaque while the detached object burst is confirmed away —
    so searching that species must not surface the encounter and render only
    the unrelated raw visible burst.
    """
    db = live_server["db"]
    rows = db.conn.execute(
        "SELECT id, filename, timestamp FROM photos WHERE id IN (?, ?) ORDER BY id",
        (raw_id, hidden_id),
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    raw_photo = next(p for p in photos if p["id"] == raw_id)
    hidden_photo = next(p for p in photos if p["id"] == hidden_id)
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": [raw_photo["id"], hidden_photo["id"]],
                "photo_count": 2,
                "burst_count": 2,
                "time_range": [raw_photo["timestamp"], hidden_photo["timestamp"]],
                "species": [],
                # Aggregate carries the hidden burst's species — it was rolled
                # up from every photo in the encounter, including the ones in
                # the object burst that ended up confirmed.
                "species_predictions": [
                    {
                        "species": "Red-tailed Hawk",
                        "count": 1,
                        "avg_confidence": 0.9,
                        "models": [{"model": "Bird model", "confidence": 0.9}],
                    }
                ],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    # Legacy raw burst — no per-burst predictions to consult.
                    [raw_photo["id"]],
                    # Object burst confirmed to Red-tailed Hawk — Hide confirmed
                    # will hide this burst and its filename.
                    {
                        "photo_ids": [hidden_photo["id"]],
                        "species_predictions": [
                            {
                                "species": "Red-tailed Hawk",
                                "count": 1,
                                "avg_confidence": 0.9,
                                "models": [
                                    {"model": "Bird model", "confidence": 0.9}
                                ],
                            }
                        ],
                        "species_override": {
                            "species": "Red-tailed Hawk",
                            "confirmed": True,
                        },
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": 2,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 2,
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_preserves_aggregate_species_for_raw_bursts_alongside_hidden(
    live_server, page
):
    photos = live_server["data"]["photos"]
    # photos[3]=robin1 (raw visible burst); photos[0]=hawk1 (object hidden burst
    # confirmed to Red-tailed Hawk).
    _write_mixed_shape_hidden_object_burst_pipeline_cache(
        live_server, photos[3], photos[0]
    )

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(2)

    search = page.locator("#speciesFilterInput")

    # Baseline (Hide confirmed off): the aggregate species matches; both
    # bursts render, and the raw burst's filename still matches too.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)
    search.fill("robin1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(1)

    search.fill("")
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)

    # With Hide confirmed on, the raw visible burst is opaque — we can't tell
    # which species it contributes to the aggregate. The GRM detach flow can
    # leave the source raw burst carrying unconfirmed Red-tailed Hawk photos
    # while its detached sibling is confirmed to Red-tailed Hawk, so the raw
    # burst may well share the hidden burst's species. Keep the aggregate
    # species searchable so those legitimate matches aren't dropped; the
    # tradeoff is that the encounter also surfaces for the rare case where
    # the raw burst genuinely has no such species, and only the raw burst's
    # own photo renders.
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    # The hidden burst's filename must not match — filenames are scoped to
    # photos in visible bursts, so nothing from the hidden burst leaks in.
    search.fill("hawk1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # The visible raw burst's filename still matches — its photo is what
    # actually renders under Hide confirmed.
    search.fill("robin1.jpg")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (1)")

    # Toggling Hide confirmed back off keeps the aggregate species match.
    page.locator("#hideConfirmedBtn").click()
    search.fill("Red-tailed Hawk")
    expect(page.locator(".encounter-card")).to_have_count(1)


def _write_cross_field_pipeline_cache(live_server, photo_ids):
    """Cache an encounter whose eligible predictions are 'Mute Grouse' and
    'Trumpeter Swan'. A multi-token search for 'Mute Swan' shouldn't match:
    no single field contains both tokens, even though 'Mute' appears in one
    prediction and 'Swan' in another.
    """
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    photos = [
        {
            "id": row["id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "label": "REVIEW",
            "quality_composite": 0.5,
            "flag": "none",
            "rating": 0,
        }
        for row in rows
    ]
    ids = [p["id"] for p in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 1,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": [],
                "species_predictions": [
                    {
                        "species": "Mute Grouse",
                        "count": len(ids),
                        "avg_confidence": 0.9,
                        "models": [{"model": "Bird model", "confidence": 0.9}],
                    },
                    {
                        "species": "Trumpeter Swan",
                        "count": len(ids),
                        "avg_confidence": 0.85,
                        "models": [{"model": "Bird model", "confidence": 0.85}],
                    },
                ],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids,
                        "species_predictions": [],
                        "species_override": None,
                    }
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_search_rejects_cross_field_token_split(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_cross_field_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator(".encounter-card")).to_have_count(1)

    search = page.locator("#speciesFilterInput")
    search.fill("Mute Swan")

    # Neither 'Mute Grouse' nor 'Trumpeter Swan' contains the full query, so
    # the encounter must not match — even though each token appears once
    # across the two prediction fields.
    expect(page.locator(".encounter-card")).to_have_count(0)
    expect(page.locator("#countAll")).to_have_text(" (0)")

    # Searching a single prediction verbatim still matches, proving the
    # threshold-gated prediction path is unaffected.
    search.fill("Trumpeter Swan")
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("#countAll")).to_have_text(" (2)")


def test_burst_review_surfaces_and_switches_multi_subject_predictions(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][:2]
    _write_multi_subject_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")
    page.wait_for_function("() => pipelineReviewState.pipelineResults !== null")
    page.evaluate("(photoId) => pageModules.groupSession.openGroupReview(0, 0, photoId)", photo_ids[0])

    expect(page.locator('[data-testid="multi-subject-badge"]')).to_have_count(1)
    review = page.locator('[data-testid="multi-subject-review"]')
    expect(review).to_be_visible()
    expect(review).to_contain_text("2 subjects detected")
    chips = page.locator('[data-testid="subject-chip"]')
    expect(chips).to_have_count(2)
    expect(chips.nth(0)).to_contain_text("American Wigeon")
    expect(chips.nth(1)).to_contain_text("Blue-winged Teal")
    expect(page.locator("#grmLoupeDetail")).to_contain_text("American Wigeon")

    chips.nth(1).click()
    expect(chips.nth(1)).to_have_class(re.compile(r"\bselected\b"))
    expect(page.locator("#grmLoupeDetail")).to_contain_text(
        "Selected subject predictions"
    )
    expect(page.locator("#grmLoupeDetail")).to_contain_text("Blue-winged Teal")

    # A detected subject remains visible even before classification has
    # produced a species row (the current _D856860.NEF state).
    page.evaluate(
        """() => {
          pageModules.groupSession.grmState.items[0].subjects[1].predictions = [];
          pageModules.groupRender.grmRefreshSelectedLoupe();
        }"""
    )
    expect(page.locator('[data-testid="subject-unclassified"]')).to_contain_text(
        "No species prediction is available"
    )

    # The second cached photo has no multi-subject payload, so selecting it
    # follows the legacy single-subject detail path without extra controls.
    page.evaluate(
        "(photoId) => { pageModules.groupSession.grmState.selected = photoId; pageModules.groupRender.grmRefreshSelectedLoupe(); }",
        photo_ids[1],
    )
    expect(page.locator('[data-testid="multi-subject-review"]')).to_have_count(0)


def test_single_burst_encounter_names_its_species_once(live_server, page):
    photo_ids = live_server["data"]["photos"][:2]
    _write_confirmation_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    # The first encounter is confirmed and its only burst stores the same
    # confirmed species. The header says so, and the burst row adds no second
    # species control for the same photos.
    first = page.locator('.encounter-card[data-encounter-index="0"]')
    expect(first.locator(".encounter-header .species-name")).to_have_text("Red-tailed Hawk")
    expect(first.locator(".encounter-header .species-name")).to_have_class(
        re.compile(r"\bconfirmed\b")
    )
    expect(first.locator(".burst-strip")).to_have_count(1)
    expect(first.locator(".burst-species-widget")).to_have_count(0)

    # A burst that names another species keeps its own control.
    page.evaluate(
        """() => {
          const burst = pageModules.state.currentReviewResults().encounters[0].bursts[0];
          burst.species_override = {species: 'American Robin', confirmed: true, species_list: ['American Robin']};
          pageModules.results.renderResults();
        }"""
    )
    expect(first.locator(".burst-species-widget .species-name")).to_have_text("American Robin")

    # So does one whose confirmed state differs from the header's.
    page.evaluate(
        """() => {
          const burst = pageModules.state.currentReviewResults().encounters[0].bursts[0];
          burst.species_override = {species: 'Red-tailed Hawk', confirmed: false};
          pageModules.results.renderResults();
        }"""
    )
    expect(first.locator(".burst-species-widget .species-name")).to_have_text("Red-tailed Hawk")
    expect(first.locator(".burst-species-widget .species-name")).to_have_class(
        re.compile(r"\bunconfirmed\b")
    )


def test_pipeline_review_species_confirm_ignores_duplicate_inflight_clicks(live_server, page):
    photo_ids = live_server["data"]["photos"][:2]
    _write_confirmation_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")
    confirm_button = page.locator(
        '[data-species-widget="1"][data-enc="1"] .species-confirm-btn'
    ).first
    confirm_button.wait_for(state="visible")

    page.evaluate(
        """
        () => {
          window.__speciesPosts = [];
          const originalSafeFetch = window.safeFetch;
          window.safeFetch = (url, opts, cfg) => {
            if (String(url).includes('/api/encounters/species') && !JSON.parse(opts.body).preview) {
              window.__speciesPosts.push(JSON.parse(opts.body));
              return new Promise((resolve, reject) => {
                window.__resolveSpeciesPost = () => originalSafeFetch(url, opts, cfg).then(resolve, reject);
              });
            }
            return originalSafeFetch(url, opts, cfg);
          };
        }
        """
    )

    page.evaluate(
        """
        () => {
          const event = { stopPropagation() {} };
          window.__confirmPromises = [
            pageModules.speciesEditor.confirmSpecies(event, 1, null, null),
            pageModules.speciesEditor.confirmSpecies(event, 1, null, null),
          ];
        }
        """
    )
    expect(page.locator('#speciesConfirmationPreview')).to_have_count(1)
    expect(page.locator('#speciesConfirmationPreview .species-preview-apply')).to_be_enabled()
    expect(confirm_button).to_be_disabled()
    assert page.evaluate('window.__speciesPosts.length') == 0
    page.locator('#speciesConfirmationPreview .species-preview-apply').click()
    assert page.evaluate('window.__speciesPosts.length') == 1

    page.evaluate("() => window.__resolveSpeciesPost()")
    page.evaluate("() => Promise.all(window.__confirmPromises)")

    posts = page.evaluate("() => window.__speciesPosts")
    assert len(posts) == 1
    assert posts[0]["species"] == "American Robin"
    assert posts[0]["photo_ids"] == [photo_ids[1]]
    expect(
        page.locator('[data-species-widget="1"][data-enc="1"] .species-confirm-btn')
    ).to_have_count(0)


def test_species_name_arg_keeps_nullish_values_empty(live_server, page):
    page.goto(f"{live_server['url']}/pipeline/review")

    assert page.evaluate("pageModules.viewControls.speciesNameArg(null)") == ""
    assert page.evaluate("pageModules.viewControls.speciesNameArg(undefined)") == ""


def test_pipeline_review_explains_partial_cache(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    banner = page.locator("[data-testid='pipeline-review-cache-scope']")
    expect(banner).to_be_visible()
    expect(banner).to_contain_text(
        f"Showing {len(photo_ids)} of {len(live_server['data']['photos'])}"
    )
    expect(banner).to_contain_text("Run Process on additional photos")


def test_pipeline_review_folder_and_collection_scopes_filter_saved_review(live_server, page):
    """Folder and Collection scopes narrow the saved review without
    regrouping it, keep it editable, and say how many scoped photos the
    review does not cover."""
    all_ids = live_server["data"]["photos"]
    park, yard = live_server["data"]["folders"]
    # robin2 (all_ids[4], in "yard") is left out of the saved review.
    cached_ids = all_ids[:4]
    _write_predictionless_pipeline_cache(live_server, cached_ids)
    collection_id = live_server["db"].collections.add(
        "First hawk", json.dumps([{"field": "photo_ids", "value": [all_ids[0]]}]),
    )
    live_server["db"].commit()
    regroup_payloads = []
    flag_payloads = []

    def regroup_live(route):
        regroup_payloads.append(route.request.post_data_json)
        route.fulfill(json=_review_result_for_ids(live_server, [all_ids[0]]))

    page.route("**/api/pipeline/regroup-live", regroup_live)
    page.route(
        "**/api/photos/*/flag",
        lambda route: (
            flag_payloads.append(route.request.post_data_json),
            route.fulfill(json={"ok": True}),
        ),
    )

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator("#statTotalPhotos")).to_have_text("4")

    scope = page.locator("[data-testid='pipeline-review-scope']")
    scope.select_option("folder")
    page.locator("[data-testid='pipeline-review-folder']").select_option(str(yard))
    expect(page.locator("#statTotalPhotos")).to_have_text("1")
    expect(page.locator("#reviewScopeStatus")).to_have_text("1 of 2 in saved results")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(1)
    expect(page.locator(".encounter-scope-partial").first).to_have_text(
        "1 of 4 photos in scope"
    )
    banner = page.locator("[data-testid='pipeline-review-cache-scope']")
    expect(banner).to_contain_text(
        "1 of 2 photos in this folder is not in the saved review"
    )
    assert regroup_payloads == []

    # Filtering keeps the saved review editable.
    with page.expect_request("**/api/photos/*/flag"):
        page.evaluate("(photoId) => Vireo.pageHook('setFlagFor')(photoId, 'flagged')", all_ids[3])

    scope.select_option("collection")
    page.locator("[data-testid='pipeline-review-collection']").select_option(
        str(collection_id)
    )
    expect(page.locator("#statTotalPhotos")).to_have_text("1")
    expect(page.locator("#reviewScopeStatus")).to_have_text("1 photo")
    expect(banner).to_be_hidden()
    assert regroup_payloads == []

    # Regroup reruns grouping on just the collection, view-only.
    regroup = page.locator("[data-testid='pipeline-review-scope-regroup']")
    regroup.click()
    expect(regroup).to_have_text("Show saved grouping")
    expect(page.locator("#reviewScopeStatus")).to_have_text("1 photo, regrouped")
    assert regroup_payloads[-1]["collection_id"] == collection_id
    assert regroup_payloads[-1]["save_cache"] is False
    flags_before = len(flag_payloads)
    page.evaluate("(photoId) => Vireo.pageHook('setFlagFor')(photoId, 'flagged')", all_ids[0])
    page.wait_for_timeout(100)
    assert len(flag_payloads) == flags_before

    regroup.click()
    expect(regroup).to_have_text("Regroup")
    expect(page.locator("#reviewScopeStatus")).to_have_text("1 photo")

    scope.select_option("workspace")
    expect(regroup).to_be_hidden()
    assert regroup_payloads[-1]["save_cache"] is False
    assert "collection_id" not in regroup_payloads[-1]
    assert "photo_ids" not in regroup_payloads[-1]

    scope.select_option("cache")
    expect(page.locator("#statTotalPhotos")).to_have_text("4")


def test_pipeline_review_scope_guard_blocks_writes_to_hidden_photos(live_server, page):
    """A photo a Folder scope hides cannot become a write target through any
    entry point: the right-click selection the native Photo menu reads, the
    legacy inspector and its P/X shortcuts, trace links, the lightbox, or the
    page's flag/rating/wildlife writers. In-scope photos stay writable."""
    all_ids = live_server["data"]["photos"]
    _park, yard = live_server["data"]["folders"]
    cached_ids = all_ids[:4]
    hidden, visible = all_ids[0], all_ids[3]  # park / yard
    _write_predictionless_pipeline_cache(live_server, cached_ids)
    # A flat encounter (no bursts) with a trace, so photo clicks open the
    # legacy inspector and the trace panel renders pair-photo links.
    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as f:
        cache = json.load(f)
    enc = cache["encounters"][0]
    enc["bursts"] = []
    enc["burst_count"] = 0
    enc["trace"] = [
        {"decision": "kept", "dt_seconds": 60, "score": 0.9}
        for _ in range(len(cached_ids) - 1)
    ]
    with open(path, "w") as f:
        json.dump(cache, f)

    writes = []
    page.on(
        "request",
        lambda request: writes.append(
            (urlsplit(request.url).path, request.post_data or "")
        ) if request.method != "GET" and "/api/" in request.url else None,
    )

    def hidden_writes():
        pattern = re.compile(rf"(?<!\d){hidden}(?!\d)")
        return [w for w in writes if pattern.search(w[0]) or pattern.search(w[1])]

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(4)

    # Right-click the photo, dismiss the menu, then pick a folder that hides it.
    page.locator(f".photo-card[data-photo-id='{hidden}'] img").click(button="right")
    page.keyboard.press("Escape")
    page.locator("[data-testid='pipeline-review-scope']").select_option("folder")
    page.locator("[data-testid='pipeline-review-folder']").select_option(str(yard))
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(1)
    expect(page.locator(f".photo-card[data-photo-id='{hidden}']")).to_have_count(0)

    # Trace links for the hidden photo are not clickable.
    page.evaluate("() => pageModules.summary.setFocusedEncounter(0)")
    expect(page.locator(".trace-pair-photo[data-pr-click='openInspect']").first).to_be_attached()
    assert page.locator(f".trace-pair-photo[data-pr-photo='{hidden}']").count() == 0

    result = page.evaluate(
        """async (hidden) => {
          const out = {};
          // Native Photo menu commands resolve through getActiveSelection().
          out.afterScopeChange = pageModules.photoActions.getActiveSelection();
          pipelineReviewState.pipelineReviewContextPhotoIds = [hidden];
          out.staleContext = pageModules.photoActions.getActiveSelection();
          await window.handleNativeMenuCommand('photo_flag_pick');
          await window.handleNativeMenuCommand('photo_rate_3');
          await window.handleNativeMenuCommand('review_exclude_wildlife');
          pipelineReviewState.pipelineReviewContextPhotoIds = [];
          // Card click, filmstrip and trace links all call openInspect().
          pageModules.inspection.openInspect(hidden);
          out.inspected = pipelineReviewState.inspectPhotoId;
          out.inspectorOpen = document.getElementById('inspectOverlay')
            .classList.contains('open');
          // The shared lightbox and native menu call these page writers.
          out.flag = await Vireo.pageHook('setFlagFor')(hidden, 'rejected');
          out.rating = await pageModules.photoActions.setRatingFor(hidden, 2);
          out.wildlife = await Vireo.pageHook('setWildlifeExcludedFor')(hidden, true);
          out.lightbox = pageModules.lightboxIntegration.openPipelineLightbox(hidden);
          out.lightboxReadOnly = Vireo.pageHook('getLightboxOpenOptions')(hidden).readOnly;
          return out;
        }""",
        hidden,
    )
    assert result["afterScopeChange"] == []
    assert result["staleContext"] == []
    assert result["inspected"] is None
    assert result["inspectorOpen"] is False
    assert result["flag"] is False
    assert result["rating"] is False
    assert result["wildlife"] is False
    assert result["lightbox"] is False
    assert result["lightboxReadOnly"] is True

    # The inspector's P/X shortcuts, left pointing at the hidden photo.
    page.locator(f".photo-card[data-photo-id='{visible}'] img").click()
    expect(page.locator("#inspectOverlay")).to_have_class(re.compile(r"\bopen\b"))
    page.evaluate("(hidden) => { pipelineReviewState.inspectPhotoId = hidden; }", hidden)
    page.keyboard.press("x")
    page.evaluate("() => pageModules.inspection.closeInspect()")

    # The in-scope photo is still writable, and its write is the only one.
    with page.expect_request(f"**/api/photos/{visible}/flag"):
        page.evaluate("(pid) => Vireo.pageHook('setFlagFor')(pid, 'flagged')", visible)
    assert hidden_writes() == []


def test_pipeline_review_sidebar_collapses_and_persists(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    content = page.locator("#pipelineSidebarContent")
    toggle = page.get_by_role("button", name="Adjust thresholds")
    expect(content).to_be_hidden()
    expect(toggle).to_have_attribute("aria-expanded", "false")
    expect(page.locator("#statTotalPhotos")).to_be_hidden()
    expect(page.locator('#filterBar [data-filter="REVIEW"]')).to_contain_text("(2)")

    photo = page.locator(".photo-card img").first
    for width in (1440, 1024):
        page.set_viewport_size({"width": width, "height": 900})
        expect(photo).to_be_in_viewport()
        assert photo.bounding_box()["y"] < 400

    toggle.click()
    expect(content).to_be_visible()
    page.reload()
    close = page.get_by_role("button", name="Hide thresholds")
    expect(close).to_have_attribute("aria-expanded", "true")
    close.click()
    expect(content).to_be_hidden()
    page.reload()
    expect(toggle).to_have_attribute("aria-expanded", "false")


def test_pipeline_review_view_settings_persist(live_server, page):
    photo_ids = live_server["data"]["photos"][1:3]
    _write_confirmation_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".encounter-card")).to_have_count(2)
    expect(page.locator(".photo-label")).to_have_count(0)
    expect(page.locator(".photo-card.review")).to_have_count(0)

    page.evaluate(
        "(photoId) => Vireo.pageHook('setFlagFor')(photoId, 'flagged')",
        photo_ids[0],
    )
    expect(page.locator(".photo-label")).to_have_count(1)
    expect(page.locator(".photo-label")).to_have_text("KEEP")
    expect(page.locator(".photo-card.keep")).to_have_count(1)
    expect(page.locator(".photo-card.review")).to_have_count(0)

    page.get_by_role("button", name="Adjust thresholds").click()
    show_labels = page.locator("#showPhotoLabelsChk")
    expect(show_labels).not_to_be_checked()
    show_labels.check()
    expect(page.locator(".photo-label")).to_have_count(2)
    expect(page.locator(".photo-card.review")).to_have_count(1)
    page.locator("#hideConfirmedBtn").click()
    page.locator('[data-filter="REVIEW"]').click()
    page.locator("#speciesFilterInput").fill("Robin")
    page.locator("#thumbSizeSlider").evaluate(
        """el => {
            el.value = '220';
            el.dispatchEvent(new Event('input', { bubbles: true }));
        }"""
    )

    expect(page.locator(".encounter-card")).to_have_count(1)
    page.reload()

    expect(page.locator("#hideConfirmedBtn")).to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator('[data-filter="REVIEW"]')).to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator("#speciesFilterInput")).to_have_value("Robin")
    expect(page.locator("#thumbSizeSlider")).to_have_value("220")
    expect(page.locator("#showPhotoLabelsChk")).to_be_checked()
    expect(page.locator(".photo-label")).to_have_count(1)
    expect(page.locator(".encounter-card")).to_have_count(1)

    page.reload()
    expect(page.locator("#speciesFilterInput")).to_have_value("Robin")
    expect(page.locator(".encounter-card")).to_have_count(1)

    page.locator("#speciesFilterClear").click()
    expect(page.locator("#speciesFilterInput")).to_have_value("")
    expect(page.locator(".encounter-card")).to_have_count(1)


def test_pipeline_review_marks_photo_and_burst_species_conflicts(live_server, page):
    photo_ids = live_server["data"]["photos"][:3]
    _write_species_conflict_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    conflicts = page.locator("[data-species-conflict]")
    expect(conflicts).to_have_count(2)
    expect(conflicts.first).to_contain_text("Little Grebe 96%")
    expect(conflicts.first).to_have_attribute(
        "title",
        re.compile(r"Strong classification conflict: 1 classifier averages Little Grebe at 96%.*Mute Swan averages 4%"),
    )
    expect(page.locator(".burst-species-conflict")).to_contain_text(
        "2 suggest Little Grebe"
    )
    expect(page.locator(".encounter-species-conflict").first).to_contain_text(
        "2 species conflicts"
    )
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (2)")

    threshold_examples = page.evaluate(
        """
        () => ({
          possible: pageModules.speciesConflicts.analyzePhotoSpeciesConflict({
            species_top5: [
              ['Little Grebe', 0.62, 'Bird model'],
              ['Mute Swan', 0.31, 'Bird model'],
            ],
          }, 'Mute Swan').severity,
          matching: pageModules.speciesConflicts.analyzePhotoSpeciesConflict({
            species_top5: [
              ['Mute Swan', 0.94, 'Bird model'],
              ['Little Grebe', 0.03, 'Bird model'],
            ],
          }, 'Mute Swan').severity,
        })
        """
    )
    assert threshold_examples == {"possible": "possible", "matching": None}

    page.locator('[data-filter="SPECIES_CONFLICT"]').click()
    expect(page.locator(".photo-card")).to_have_count(2)
    expect(page.locator(".photo-card").filter(has_text="Little Grebe")).to_have_count(2)

    conflicts.first.click()
    expect(page.locator(".inspect-species-conflict")).to_be_visible()
    expect(page.locator(".inspect-species-conflict")).to_contain_text(
        "This photo averages Little Grebe at 96%"
    )


def _write_confirmed_burst_conflict_pipeline_cache(live_server, photo_ids):
    """A single encounter with two bursts: the first (confirmed) burst holds
    the only conflicting frame; the second is clean and unconfirmed so the
    encounter stays visible when hide-confirmed is on."""
    db = live_server["db"]
    placeholders = ",".join("?" for _ in photo_ids)
    rows = db.conn.execute(
        f"SELECT id, filename, timestamp FROM photos WHERE id IN ({placeholders}) ORDER BY id",
        photo_ids,
    ).fetchall()
    predictions = [
        [("Little Grebe", 0.96, "Bird model"), ("Mute Swan", 0.04, "Bird model")],
        [("Mute Swan", 0.92, "Bird model"), ("Little Grebe", 0.05, "Bird model")],
        [("Mute Swan", 0.9, "Bird model"), ("Little Grebe", 0.06, "Bird model")],
    ]
    photos = []
    for row, species_top5 in zip(rows, predictions, strict=True):
        photos.append(
            {
                "id": row["id"],
                "filename": row["filename"],
                "timestamp": row["timestamp"],
                "label": "REVIEW",
                "quality_composite": 0.5,
                "flag": "none",
                "rating": 0,
                "species_top5": species_top5,
            }
        )
    ids = [photo["id"] for photo in photos]
    cache = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": ids,
                "photo_count": len(ids),
                "burst_count": 2,
                "time_range": [photos[0]["timestamp"], photos[-1]["timestamp"]],
                "species": ["Mute Swan", 0.35],
                "species_predictions": [],
                "species_confirmed": False,
                "confirmed_species": None,
                "bursts": [
                    {
                        "photo_ids": ids[:1],
                        "species_predictions": [],
                        "species_override": {"species": "Mute Swan", "confirmed": True},
                    },
                    {
                        "photo_ids": ids[1:],
                        "species_predictions": [],
                        "species_override": None,
                    },
                ],
            }
        ],
        "summary": {
            "total_photos": len(ids),
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": len(ids),
            "reject_count": 0,
            "rarity_protected": 0,
        },
    }
    path = os.path.join(
        os.path.dirname(db._db_path),
        f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path, "w") as f:
        json.dump(cache, f)


def test_pipeline_review_reports_no_conflict_against_a_confirmed_species(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][:3]
    _write_confirmed_burst_conflict_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    # The first burst is confirmed as Mute Swan and its only frame classifies
    # as Little Grebe at 96%. The user already decided that burst's species,
    # so no card, badge or count questions it, with Hide confirmed off or on.
    expect(page.locator(".burst-strip")).to_have_count(2)
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (0)")
    expect(page.locator("[data-species-conflict]")).to_have_count(0)
    expect(page.locator(".encounter-species-conflict")).to_have_count(0)

    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(1)
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (0)")
    expect(page.locator(".encounter-species-conflict")).to_have_count(0)
    page.locator("#hideConfirmedBtn").click()
    expect(page.locator(".burst-strip")).to_have_count(2)

    # The inspector reads the same rule as the card it opened from.
    page.locator(f'.photo-card[data-photo-id="{photo_ids[0]}"] img').click()
    expect(page.locator("#grmLoupeDetail")).to_contain_text("Little Grebe")
    expect(page.locator(".inspect-species-conflict")).to_have_count(0)


def test_pipeline_review_confirming_a_species_clears_its_conflict_warnings(
    live_server, page
):
    photo_ids = live_server["data"]["photos"][:3]
    _write_species_conflict_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    expect(page.locator("[data-species-conflict]")).to_have_count(2)
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (2)")

    # Both conflicting frames sit in the second burst. Confirming Mute Swan
    # for that burst answers the question the warnings ask.
    page.locator('.burst-species-widget[data-burst="1"] .species-confirm-btn').click()
    page.locator("#speciesConfirmationPreview .species-preview-apply").click()

    expect(page.locator('.burst-species-widget[data-burst="1"] .species-name')).to_have_class(
        re.compile(r"\bconfirmed\b")
    )
    expect(page.locator("[data-species-conflict]")).to_have_count(0)
    expect(page.locator(".burst-species-conflict")).to_have_count(0)
    expect(page.locator(".encounter-species-conflict")).to_have_count(0)
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (0)")


def test_pipeline_review_partial_species_replace_restores_conflict_warnings(live_server, page):
    photo_ids = live_server["data"]["photos"][:3]
    _write_species_conflict_pipeline_cache(live_server, photo_ids)
    db = live_server["db"]
    path = os.path.join(
        os.path.dirname(db._db_path), f"pipeline_results_ws{db.catalog_key}.json",
    )
    with open(path) as f:
        cache = json.load(f)
    encounter = cache["encounters"][0]
    encounter["bursts"] = [{"photo_ids": photo_ids, "species_predictions": [], "species_override": None}]
    encounter["burst_count"] = cache["summary"]["burst_count"] = 1
    with open(path, "w") as f:
        json.dump(cache, f)

    page.goto(f"{live_server['url']}/pipeline/review")
    species = page.locator('[data-species-widget="1"][data-level="encounter"] .species-name').first
    expect(species).to_have_text("Mute Swan")
    page.locator('[data-species-widget="1"][data-level="encounter"] .species-confirm-btn').click()
    page.locator("#speciesConfirmationPreview .species-preview-apply").click()
    expect(species).to_have_class(re.compile(r"\bconfirmed\b"))
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (0)")

    # Keep the burst intact but replace the species on just one frame. The
    # burst no longer shares a confirmed species, so classifier conflicts
    # must become visible immediately, even though the old card had no badge.
    species.click()
    field = page.locator(".species-dropdown.open input").first
    field.fill("Little Grebe")
    field.press("Enter")
    preview = page.locator("#speciesConfirmationPreview")
    expect(preview.locator(".species-preview-apply")).to_be_enabled()
    preview.locator(".species-preview-from").fill("2")
    preview.locator(".species-preview-through").fill("2")
    preview.locator(".species-preview-range").click()
    preview.locator(".species-preview-mode").select_option("replace")
    preview.locator(".species-preview-previous").select_option("Mute Swan")
    expect(preview.locator(".species-preview-summary")).to_contain_text("1 of 3 photos")
    preview.locator(".species-preview-apply").click()
    expect(species).not_to_have_class(re.compile(r"\bconfirmed\b"))
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator(".burst-strip")).to_have_count(1)
    expect(page.locator("[data-species-conflict]")).to_have_count(1)
    expect(page.locator(".encounter-species-conflict")).to_contain_text("1 species conflict")
    expect(page.locator("#countSpeciesConflict")).to_have_text(" (1)")


def test_pipeline_review_conflicting_burst_can_split_and_undo(live_server, page):
    photo_ids = live_server["data"]["photos"][:3]
    _write_species_conflict_pipeline_cache(live_server, photo_ids)

    page.goto(f"{live_server['url']}/pipeline/review")

    split = page.locator(".burst-conflict-split")
    expect(split).to_have_count(1)
    split.click()

    expect(page.locator(".encounter-card")).to_have_count(2)
    expect(page.locator("[data-species-conflict]")).to_have_count(0)
    expect(page.locator("#undoToast")).to_be_visible()
    expect(page.locator("#undoMsg")).to_have_text("Burst detached from encounter")

    page.locator("#historyUndoBtn").click()
    expect(page.locator(".encounter-card")).to_have_count(1)
    expect(page.locator("[data-species-conflict]")).to_have_count(2)


def _add_species_in_pipeline_review(live_server, page, species):
    """Confirm ``species`` on a predictionless encounter through the UI."""
    photo_ids = live_server["data"]["photos"][1:3]
    _write_predictionless_pipeline_cache(live_server, photo_ids)
    page.goto(f"{live_server['url']}/pipeline/review")
    species_name = page.locator(".species-widget .species-name").first
    expect(species_name).to_have_text("Add species")
    species_name.click()
    input_box = page.locator(".species-dropdown.open input").first
    input_box.fill(species)
    input_box.press("Enter")
    page.locator('#speciesConfirmationPreview .species-preview-apply').click()
    expect(species_name).to_have_text(species)


def _fail_pipeline_cache_refresh(monkeypatch):
    import pipeline

    def _fail(*_args, **_kwargs):
        raise OSError("No space left on device")

    monkeypatch.setattr(pipeline, "refresh_cache_species_for_photos", _fail)


def test_pipeline_review_says_when_undo_cannot_update_its_results(
    live_server, page, monkeypatch,
):
    """Undo stands, but a cache refresh that failed must not be silent.

    The review results this page reads still list the old species, and a
    reload reads the same file, so the page says so and what rebuilds them.
    """
    _add_species_in_pipeline_review(live_server, page, "Yellow-breasted Chat")
    banner = page.get_by_test_id("pipeline-review-history-cache-stale")
    expect(banner).to_be_hidden()
    _fail_pipeline_cache_refresh(monkeypatch)

    with page.expect_response(lambda r: r.url.endswith("/api/undo")) as undo:
        page.locator("#historyUndoBtn").click()
    assert undo.value.json()["pipeline_cache_stale"] is True

    expect(banner).to_be_visible()
    expect(banner).to_contain_text("These review results may be out of date.")
    expect(banner).to_contain_text("Undoing “Confirmed species")
    expect(banner).to_contain_text("may still list the old species")
    expect(banner).to_contain_text("Reloading this page will not fix that")
    expect(banner).to_contain_text("run Process on these photos again")
    expect(banner.get_by_role("link", name="Open Process")).to_have_attribute(
        "href", "/pipeline"
    )
    toast = page.locator('#toastContainer [data-type="warning"] span')
    expect(toast).to_have_text(
        "Undo saved, but Vireo could not update the saved Review "
        "results to match, so they may still list the old species for these photos."
    )

    page.locator("#historyRedoBtn").click()
    expect(banner).to_contain_text("Redoing “Confirmed species")


def test_pipeline_review_banner_clears_when_its_inverse_succeeds(
    live_server, page, monkeypatch,
):
    """A failed Undo puts up the stale-cache banner; when the user clicks
    Redo on the same entry and that refresh succeeds, the cache for those
    photos is back in sync so the banner is misleading and comes down.
    """
    _add_species_in_pipeline_review(live_server, page, "Yellow-breasted Chat")
    banner = page.get_by_test_id("pipeline-review-history-cache-stale")

    # Scope the cache-refresh failure to its own context: a bare
    # ``monkeypatch.undo()`` would also revert ``live_server``'s HOME,
    # config, model, taxonomy, and disk-space patches, so the Redo and
    # ``/api/pipeline/page-init`` requests below would read
    # developer-machine state.
    with monkeypatch.context() as patch:
        _fail_pipeline_cache_refresh(patch)
        with page.expect_response(lambda r: r.url.endswith("/api/undo")) as undo:
            page.locator("#historyUndoBtn").click()
        undo_body = undo.value.json()
        assert undo_body["pipeline_cache_stale"] is True
        expect(banner).to_be_visible()

    # Exiting the context restored the real refresh so the next Redo resyncs the cache.
    with page.expect_response(lambda r: r.url.endswith("/api/redo")) as redo:
        page.locator("#historyRedoBtn").click()
    redo_body = redo.value.json()
    assert "pipeline_cache_stale" not in redo_body
    assert redo_body["entry_id"] == undo_body["entry_id"]
    expect(banner).to_be_hidden()


def test_pipeline_review_banner_stays_while_an_earlier_stale_undo_remains(
    live_server, page, monkeypatch,
):
    """Two consecutive failed cache refreshes stack: the inverse of the
    latest failed undo repairs only its own entry's cache, so the banner
    must stay up while an earlier failed undo's photos are still stale,
    and come down only once every outstanding entry has been repaired.
    """
    _add_species_in_pipeline_review(live_server, page, "Yellow-breasted Chat")
    # Second species edit on top of the first, so there are two undoable
    # entries whose ids do not collide (same backend contract as
    # test_undo_redo_entry_id_differs_across_separate_history_entries).
    species_name = page.locator(".species-widget .species-name").first
    species_name.click()
    input_box = page.locator(".species-dropdown.open input").first
    input_box.fill("American Robin")
    input_box.press("Enter")
    preview = page.locator('#speciesConfirmationPreview')
    expect(preview.locator('.species-preview-apply')).to_be_enabled()
    preview.locator('.species-preview-mode').select_option('replace')
    preview.locator('.species-preview-previous').select_option('Yellow-breasted Chat')
    preview.locator('.species-preview-apply').click()
    expect(species_name).to_have_text("American Robin")

    banner = page.get_by_test_id("pipeline-review-history-cache-stale")
    expect(banner).to_be_hidden()

    with monkeypatch.context() as patch:
        _fail_pipeline_cache_refresh(patch)
        with page.expect_response(lambda r: r.url.endswith("/api/undo")) as first_undo:
            page.locator("#historyUndoBtn").click()
        first_undo_body = first_undo.value.json()
        assert first_undo_body["pipeline_cache_stale"] is True
        expect(banner).to_be_visible()

        with page.expect_response(lambda r: r.url.endswith("/api/undo")) as second_undo:
            page.locator("#historyUndoBtn").click()
        second_undo_body = second_undo.value.json()
        assert second_undo_body["pipeline_cache_stale"] is True
        assert second_undo_body["entry_id"] != first_undo_body["entry_id"]
        expect(banner).to_be_visible()

    # Transient failure cleared; the next Redo is the inverse of the SECOND
    # undo. Its successful refresh resyncs only those photos, so the earlier
    # failed undo's entry is still stale and the banner must stay up.
    with page.expect_response(lambda r: r.url.endswith("/api/redo")) as first_redo:
        page.locator("#historyRedoBtn").click()
    first_redo_body = first_redo.value.json()
    assert "pipeline_cache_stale" not in first_redo_body
    assert first_redo_body["entry_id"] == second_undo_body["entry_id"]
    expect(banner).to_be_visible()

    # Second Redo clears the remaining stale entry; the banner finally hides.
    with page.expect_response(lambda r: r.url.endswith("/api/redo")) as second_redo:
        page.locator("#historyRedoBtn").click()
    second_redo_body = second_redo.value.json()
    assert "pipeline_cache_stale" not in second_redo_body
    assert second_redo_body["entry_id"] == first_undo_body["entry_id"]
    expect(banner).to_be_hidden()


def test_undo_elsewhere_warns_when_process_review_results_go_stale(
    live_server, page, monkeypatch,
):
    """The navbar's undo shows the warning on every page, not just Review."""
    _add_species_in_pipeline_review(live_server, page, "Yellow-breasted Chat")
    _fail_pipeline_cache_refresh(monkeypatch)
    page.goto(f"{live_server['url']}/library")
    expect(page.locator("#historyUndoBtn")).to_be_enabled()

    page.locator("#historyUndoBtn").click()

    expect(page.locator('#toastContainer [data-type="success"]')).to_contain_text(
        "Undone: "
    )
    expect(page.locator('#toastContainer [data-type="warning"] span')).to_have_text(
        "Undo saved, but Vireo could not update the saved Review "
        "results to match, so they may still list the old species for these photos."
    )
