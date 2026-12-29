"""The reviewer can inspect focus evidence and identify legacy uncertainty."""

import json
from pathlib import Path

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure
from e2e.test_pipeline_review_group_reject import _write_grouped_pipeline_cache


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


@pytest.mark.parametrize("basis", ["eye", "subject", "legacy"])
def test_focus_evidence_is_visible_in_group_and_legacy_inspectors(live_server, page, basis):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:4]
    _write_grouped_pipeline_cache(live_server, ids)
    path = Path(db._db_path).parent / f"pipeline_results_ws{db.catalog_key}.json"
    cache = json.loads(path.read_text())
    for photo in cache["photos"]:
        photo.update(focus_score=.125, eye_tenengrad=1229.57, subject_tenengrad=32813.38,
                     bg_tenengrad=6057.47)
        if basis != "legacy":
            photo["focus_evidence"] = {
                "basis": basis, "measurement": 1229.57 if basis == "eye" else 32813.38,
                "background_measurement": None if basis == "eye" else 6057.47,
                "percentile": .125, "relative_score": .125, "cohort_key": basis,
                "cohort_size": 4, "cohort_scope": "encounter", "absolute_status": "not_validated",
                "method": "eye_percentile" if basis == "eye" else "subject_percentile_background_ratio",
            }
    enc = cache["encounters"][0]
    enc["focus_cohorts"] = {basis: {"scope": "encounter", "basis": basis,
                                    "size": 4, "photo_ids": ids, "unidentified_count": 0}}
    if basis == "legacy":
        enc["bursts"] = []  # openInspect falls back to the flat-cache inspector.
        cache["photos"][0]["reject_reasons"] = ["out_of_focus (F=.125 < .35)"]
    path.write_text(json.dumps(cache))
    # Exercise presentation of a fixed evidence response. Saved-result recovery
    # independently refreshes derived scores from the catalog and must not be
    # expected to preserve these synthetic cached measurements.
    def evidence_response(route):
        response = route.fetch()
        data = response.json()
        data["results"] = cache
        route.fulfill(response=response, json=data)

    page.route("**/api/pipeline/page-init*", evidence_response)
    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".photo-card").first).to_be_visible()
    page.evaluate("id => pageModules.inspection.openInspect(id)", ids[0])
    evidence = page.locator(".relative-focus-evidence")
    expect(evidence).to_be_visible()
    if basis == "legacy":
        expect(evidence).to_contain_text("comparison group were not recorded")
        expect(page.locator("#inspectPanel")).to_contain_text("Rerun scoring to refresh this saved focus suggestion.")
    else:
        expect(evidence).to_contain_text("12.50% among 4 photos")
        expect(evidence).to_contain_text("Eye window" if basis == "eye" else "Subject mask (multiple scales)")
        expect(evidence).to_contain_text("1229.57" if basis == "eye" else "32813.38")
        method = evidence.get_by_text("Rank depends on the comparison group.", exact=False)
        expect(method).to_be_hidden()
        evidence.get_by_text("How to read focus scores").click()
        expect(method).to_be_visible()
        if basis == "subject":
            expect(evidence).to_contain_text("70% subject percentile + 30%")
            expect(evidence).to_contain_text("6057.47")
        evidence.locator("summary", has_text="Comparison group").click()
        expect(evidence).to_contain_text("hawk1.jpg")
        expect(evidence).to_contain_text("robin1.jpg")  # Cohort covers the encounter, not just the burst.


def test_misses_focus_category_explains_uncalibrated_review_evidence(live_server, page):
    pid = live_server["data"]["photos"][0]
    page.route("**/api/misses", lambda route: route.fulfill(json={
        "no_subject": [], "clipped": [], "oof": [{"id": pid, "filename": "candidate.jpg",
            "subject_tenengrad": 5., "bg_tenengrad": 20.}],
    }))
    page.goto(f"{live_server['url']}/misses")
    section = page.locator("#missesSection-oof")
    expect(section).to_contain_text("Focus needs review")
    expect(section).to_contain_text("Subject/background gradients: 0.25")
    explanation = section.get_by_text("Either can flag a burst frame.", exact=False)
    expect(explanation).to_be_hidden()
    section.get_by_text("How focus review works").click()
    expect(explanation).to_be_visible()
