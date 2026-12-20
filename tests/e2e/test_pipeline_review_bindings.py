"""Pipeline Review's template controls and rendered markup reach their handlers.

The template's controls name their handlers in ``data-pipeline-review-on``
(bound from the table in pipeline-review/boot.js, with a literal argument in
``data-pipeline-review-arg``), and the markup the page renders carries
``data-pr-*`` attributes read by delegated listeners
(pipeline-review/rendered-actions.js). These drive, with real events, the
bindings no other browser test does: the controls that pass a literal
argument, the dialogs' backdrop and Enter handlers, an action nested inside
another, and the Group Review loupe and footer.
"""
import json
import re
from pathlib import Path

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure
from e2e.test_pipeline_review_group_reject import _write_grouped_pipeline_cache

pytestmark = pytest.mark.usefixtures("saved_pipeline_suggestions")

IS_OPEN = re.compile(r"\bopen\b")
IS_ACTIVE = re.compile(r"\bactive\b")


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _open_grouped_review(live_server, page):
    ids = live_server["data"]["photos"][:4]
    _write_grouped_pipeline_cache(live_server, ids)
    page.goto(f"{live_server['url']}/pipeline/review")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(4)
    return ids


def _input(slider, value):
    """Set a range slider, which may sit in a collapsed sidebar section, and
    send the input event a drag would."""
    slider.evaluate(
        "(el, value) => { el.value = value; el.dispatchEvent(new Event('input', {bubbles: true})); }",
        value,
    )


def test_toolbar_controls_pass_their_own_argument(live_server, page):
    _open_grouped_review(live_server, page)

    # Each filter button sends the filter it names, not its neighbor's.
    for name in ("KEEP", "REVIEW", "REJECT", "SPECIES_CONFLICT", "all"):
        button = page.locator(f'.filter-btn[data-filter="{name}"]')
        button.click()
        assert page.evaluate("pipelineReviewState.activeFilter") == name
        expect(button).to_have_class(IS_ACTIVE)
        expect(page.locator(".filter-btn[data-filter].active")).to_have_count(1)
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(4)

    # The two search options toggle their own flag.
    match_case = page.locator("#speciesFilterMatchCaseBtn")
    whole_word = page.locator("#speciesFilterWholeWordBtn")
    match_case.click()
    assert page.evaluate("pipelineReviewState.speciesFilterSearchOptions") == {
        "matchCase": True, "wholeWord": False,
    }
    whole_word.click()
    match_case.click()
    assert page.evaluate("pipelineReviewState.speciesFilterSearchOptions") == {
        "matchCase": False, "wholeWord": True,
    }
    expect(match_case).to_have_attribute("aria-pressed", "false")
    expect(whole_word).to_have_attribute("aria-pressed", "true")

    # Controls that pass their own value or checked state.
    _input(page.locator("#thumbSizeSlider"), 200)
    assert page.locator("#encountersContainer").evaluate(
        "el => el.style.getPropertyValue('--photo-card-size')"
    ) == "200px"
    labels = page.locator("#showPhotoLabelsChk")
    before = labels.is_checked()
    labels.evaluate("el => el.click()")
    assert page.evaluate("pipelineReviewState.showPhotoLabels") is (not before)
    page.locator("#encounterSortSelect").select_option("photos_asc")
    assert page.evaluate("pipelineReviewState.encounterSort") == "photos_asc"
    page.locator("#speciesFilterInput").fill("no-such-file")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(0)
    page.locator("#speciesFilterClear").click()
    expect(page.locator("#speciesFilterInput")).to_have_value("")
    expect(page.locator(".photo-card[data-photo-id]")).to_have_count(4)


def test_encounter_header_runs_the_clicked_action_before_its_own(live_server, page):
    _open_grouped_review(live_server, page)
    chevron = page.locator("#encChev0")
    body = page.locator("#encBody0")
    collapsed = re.compile(r"\bcollapsed\b")

    # The chevron sits inside the header: its click collapses the encounter
    # and then the header's focuses it.
    page.evaluate("pipelineReviewState.focusedEncounterIdx = null")
    chevron.click()
    expect(chevron).to_have_class(collapsed)
    expect(body).to_be_hidden()
    assert page.evaluate("pipelineReviewState.focusedEncounterIdx") == 0
    page.locator(".encounter-header .encounter-meta").first.click()
    expect(chevron).not_to_have_class(collapsed)
    expect(body).to_be_visible()

    # The species name stops its click, so the header's action does not run.
    page.evaluate("pipelineReviewState.focusedEncounterIdx = null")
    page.locator('.species-widget .species-name[data-pr-pos="top"]').click()
    dropdown = page.locator("#spDrop_0_enc_top")
    expect(dropdown).to_have_class(IS_OPEN)
    assert page.evaluate("pipelineReviewState.focusedEncounterIdx") is None

    # Typing in the menu filters it (input), and its option buttons keep the
    # menu open while toggling their own flag (click).
    search = dropdown.locator(".species-dropdown-search input")
    search.fill("hawk red")
    expect(dropdown.locator(".species-dropdown-item .sp-name", has_text="Red-tailed Hawk")).to_be_visible()
    search.fill("Binding Bird")
    expect(dropdown.locator(".species-dropdown-item")).to_contain_text(["Binding Bird"])
    dropdown.locator(".species-dropdown-whole-word").click()
    assert page.evaluate("pipelineReviewState.speciesDropdownSearchOptions") == {
        "matchCase": False, "wholeWord": True,
    }
    expect(dropdown).to_have_class(IS_OPEN)

    # Enter in the menu's field confirms the typed name for this encounter (keydown).
    search.fill("Binding Bird")
    with page.expect_request("**/api/encounters/species") as confirmed:
        search.press("Enter")
    assert confirmed.value.post_data_json["species"] == "Binding Bird"


def test_dialog_backdrops_and_enter_keys(live_server, page):
    db = live_server["db"]
    collection_id = db.collections.add(
        "Binding Picks", json.dumps([{"field": "photo_ids", "value": []}]),
    )
    db.commit()
    ids = _open_grouped_review(live_server, page)

    # Keyword dialog: a click inside keeps it, a click on the backdrop closes it.
    keyword = page.locator("#pipelineKeywordModal")
    page.evaluate("ids => { pageModules.organization.batchAddKeyword(ids); }", ids[:2])
    expect(keyword).to_have_class(IS_OPEN)
    page.locator("#pipelineKeywordTitle").click()
    expect(keyword).to_have_class(IS_OPEN)
    keyword.click(position={"x": 4, "y": 4})
    expect(keyword).not_to_have_class(IS_OPEN)

    # Enter in its field submits the photos the dialog was opened for.
    page.evaluate("ids => { pageModules.organization.batchAddKeyword(ids); }", ids[:2])
    field = page.locator("#pipelineKeywordInput")
    field.fill("Binding Keyword")
    field.press("a")
    expect(keyword).to_have_class(IS_OPEN)
    with page.expect_request("**/api/batch/keyword") as tagged:
        field.press("Enter")
    assert tagged.value.post_data_json == {"photo_ids": ids[:2], "name": "Binding Keyworda"}
    expect(keyword).not_to_have_class(IS_OPEN)

    # Collection dialog: the rendered choice picks its own collection, and
    # Enter in the name field submits to it.
    collection = page.locator("#pipelineCollectionModal")
    assert page.evaluate("ids => pageModules.organization.addToCollection(ids)", ids[2:]) is True
    expect(collection).to_have_class(IS_OPEN)
    page.locator("#pipelineCollectionTitle").click()
    expect(collection).to_have_class(IS_OPEN)
    collection.click(position={"x": 4, "y": 4})
    expect(collection).not_to_have_class(IS_OPEN)
    assert page.evaluate("ids => pageModules.organization.addToCollection(ids)", ids[2:]) is True
    page.locator(f'.pipeline-collection-choice[data-id="{collection_id}"]').click()
    with page.expect_request(f"**/api/collections/{collection_id}/add-photos") as added:
        page.locator("#pipelineCollectionNewName").press("Enter")
    assert added.value.post_data_json == {"photo_ids": ids[2:]}
    expect(collection).not_to_have_class(IS_OPEN)


def test_inspector_closes_from_its_backdrop_and_filmstrip_opens_its_photo(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:4]
    _write_grouped_pipeline_cache(live_server, ids)
    path = Path(db._db_path).parent / f"pipeline_results_ws{db.active_workspace_id}.json"
    cache = json.loads(path.read_text())
    # Without bursts a photo opens in the inspector, not in Group Review.
    cache["encounters"][0]["bursts"] = []
    path.write_text(json.dumps(cache))

    def saved_results(route):
        response = route.fetch()
        data = response.json()
        data["results"] = cache
        route.fulfill(response=response, json=data)

    page.route("**/api/pipeline/page-init*", saved_results)
    page.goto(f"{live_server['url']}/pipeline/review")
    overlay = page.locator("#inspectOverlay")
    page.locator(f".photo-card[data-photo-id='{ids[0]}'] img").click()
    expect(overlay).to_have_class(IS_OPEN)
    assert page.evaluate("pipelineReviewState.inspectPhotoId") == ids[0]

    # A filmstrip thumbnail opens the photo it shows.
    other = page.locator(f'#inspectPanel img[data-pr-click="openInspect"][data-pr-photo="{ids[2]}"]')
    expect(other).to_have_count(1)
    other.click()
    page.wait_for_function("id => pipelineReviewState.inspectPhotoId === id", arg=ids[2])
    expect(overlay).to_have_class(IS_OPEN)

    overlay.click(position={"x": 4, "y": 4})
    expect(overlay).not_to_have_class(IS_OPEN)
    assert page.evaluate("pipelineReviewState.inspectPhotoId") is None

    page.locator(f".photo-card[data-photo-id='{ids[1]}'] img").click()
    expect(overlay).to_have_class(IS_OPEN)
    page.locator("#inspectPanel .inspect-close").click()
    expect(overlay).not_to_have_class(IS_OPEN)


def test_group_review_loupe_cards_and_footer_controls(live_server, page):
    ids = _open_grouped_review(live_server, page)
    overlay = page.locator("#grmOverlay")
    page.locator(f".photo-card[data-photo-id='{ids[0]}'] img").click()
    expect(overlay).to_have_class(IS_OPEN)
    page.wait_for_function("pageModules.groupSession.grmState && pageModules.groupSession.grmState.seeded")

    # A card click selects that card's photo.
    page.locator(f'#grmOverlay .grm-card[data-photo-id="{ids[1]}"]').click()
    assert page.evaluate("pageModules.groupSession.grmState.selected") == ids[1]
    page.locator(f'#grmOverlay .grm-card[data-photo-id="{ids[0]}"]').click()
    assert page.evaluate("pageModules.groupSession.grmState.selected") == ids[0]

    # The loupe: a click pins it and a second releases it; the wheel zooms.
    loupe = page.locator("#grmLoupeImg")
    loupe.click()
    assert page.evaluate("pageModules.groupViewport.grmView.loupeLocked") is True
    loupe.click()
    assert page.evaluate("pageModules.groupViewport.grmView.loupeLocked") is False
    zoom = page.evaluate("pageModules.groupViewport.grmView.zoomMultiplier")
    loupe.hover()
    page.mouse.wheel(0, 240)
    page.wait_for_function("zoom => pageModules.groupViewport.grmView.zoomMultiplier !== zoom", arg=zoom)
    loupe.dispatch_event("mouseleave")

    # The footer: each checkbox records its own override, the sliders pass
    # their value, and the species field relabels Apply.
    species_box = page.locator("#grmConfirmSpeciesChk")
    flags_box = page.locator("#grmApplyFlagsChk")
    flags_before = flags_box.is_checked()
    flags_box.click()
    assert page.evaluate("pageModules.groupSession.grmState.applyFlagsOverride") is (not flags_before)
    assert page.evaluate("pageModules.groupSession.grmState.confirmSpeciesOverride") is None
    flags_box.click()
    species_before = species_box.is_checked()
    species_box.click()
    assert page.evaluate("pageModules.groupSession.grmState.confirmSpeciesOverride") is (not species_before)
    _input(page.locator("#grmThumbSizeSlider"), 240)
    assert overlay.evaluate("el => el.style.getPropertyValue('--grm-card-w')") == "240px"
    page.locator("#grmSpecies").fill("Osprey")
    expect(page.locator("#grmApplyBtn")).to_contain_text("Osprey")

    page.locator("#grmRemoveBtn").click()
    assert page.evaluate("Array.from(pageModules.groupSession.grmState.removed)") == [ids[0]]
    expect(page.locator(f'#grmOverlay .grm-card[data-photo-id="{ids[0]}"]')).to_have_count(0)

    # The close button asks before discarding the edits above.
    page.evaluate("pageModules.groupSession.closeGroupReview(true)")
    expect(overlay).not_to_have_class(IS_OPEN)
    page.locator(f".photo-card[data-photo-id='{ids[0]}'] img").click()
    expect(overlay).to_have_class(IS_OPEN)
    page.locator("#grmOverlay .grm-close").click()
    expect(overlay).not_to_have_class(IS_OPEN)
