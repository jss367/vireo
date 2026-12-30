"""The iNaturalist dialog for a photo that shows more than one species."""

import pytest
from playwright.sync_api import expect

from e2e.operation_jobs import complete_job

OPTIONS = [
    {"species": "House Finch", "scientific_name": "Haemorhous mexicanus",
     "source": "confirmed", "confidence": None, "primary": False},
    {"species": "Northern Cardinal", "scientific_name": "Cardinalis cardinalis",
     "source": "prediction", "confidence": 0.95, "primary": True},
]


def _prepared(mode, options):
    return {
        "species": "Northern Cardinal", "scientific_name": "Cardinalis cardinalis",
        "confidence": 0.95, "species_options": options,
        "timestamp": "2024-06-01T10:00:00", "latitude": 32.7, "longitude": -117.1,
        "filename": "bird.jpg", "edit_recipe": None,
        "upload_url": "https://www.inaturalist.org/observations/upload",
        "mode": mode, "already_submitted": False, "existing_observation_url": None,
    }


def _open(live_server, page, mode, options):
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=_prepared(mode, options)))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatModal")).to_have_class("modal-overlay open")


def test_closing_during_preparation_keeps_the_late_review_closed(live_server, page):
    pending = []
    page.route("**/api/inat/prepare/1", lambda route: pending.append(route))
    page.goto(f"{live_server['url']}/inaturalist")
    with page.expect_request("**/api/inat/prepare/1"):
        page.evaluate("() => { window.preparation = submitToInat(1); }")
    dialog = page.locator("#inatModal")
    expect(dialog.get_by_role("status")).to_have_text("Preparing photo for review…")
    expect(dialog.locator("#inatSubmitBtn")).to_be_hidden()
    dialog.get_by_role("button", name="Close").click()
    pending[0].fulfill(json=_prepared("direct", OPTIONS))
    page.evaluate("window.preparation")
    expect(dialog).to_be_hidden()


def test_quick_dialog_says_the_photo_has_two_species_and_sends_the_chosen_one(live_server, page):
    _open(live_server, page, "quick", OPTIONS)
    expect(page.locator("#inatSpeciesNote0")).to_have_text(
        "This photo has 2 species: House Finch, Northern Cardinal. "
        "Choose one species to send or select “No species” to leave the identification blank."
    )
    picker = page.locator("#inatSpecies0")
    # The default stays the prefilled primary taxon.
    expect(picker.locator("option:checked")).to_have_text(
        "Northern Cardinal (Cardinalis cardinalis) · 95% prediction")
    expect(page.locator("#inatTaxonText0")).to_have_text("Cardinalis cardinalis")
    picker.select_option(label="House Finch (Haemorhous mexicanus) · confirmed")
    expect(page.locator("#inatTaxonText0")).to_have_text("Haemorhous mexicanus")

    # The choice carries into direct submission after a token is saved.
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"ok": True, "login": "birder42"}))
    page.locator("#inatQuickToken").fill("valid-token")
    page.locator("#inatQuickTokenBtn").click()
    expect(page.locator("#inatTaxon0")).to_have_value("Haemorhous mexicanus")
    expect(page.locator("#inatSpecies0 option:checked")).to_have_text(
        "House Finch (Haemorhous mexicanus) · confirmed")


def test_direct_dialog_picker_fills_the_taxon_field(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    expect(page.locator("#inatSpeciesNote0")).to_contain_text("This photo has 2 species")
    expect(page.locator("#inatTaxon0")).to_have_value("Cardinalis cardinalis")
    page.locator("#inatSpecies0").select_option(label="House Finch (Haemorhous mexicanus) · confirmed")
    expect(page.locator("#inatTaxon0")).to_have_value("Haemorhous mexicanus")


def test_no_species_omits_the_suggested_name_and_account_taxon_id(live_server, page):
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=_prepared("direct", OPTIONS)))
    page.route("**/api/inat/submit", lambda route: route.fulfill(json={
        "observation_url": "https://www.inaturalist.org/observations/1",
    }))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1, {name: 'Haemorhous mexicanus', id: 100, login: 'birder'})")
    picker = page.locator("#inatSpecies0")
    taxon = page.locator("#inatTaxon0")
    expect(taxon).to_have_value("Haemorhous mexicanus")
    picker.select_option(label="No species")
    expect(taxon).to_have_value("")
    taxon.fill("Cardinalis cardinalis")
    expect(picker.locator("option:checked")).to_contain_text("Northern Cardinal")
    picker.select_option(label="No species")
    with page.expect_request("**/api/inat/submit") as request:
        page.locator("#inatSubmitBtn").click()
    submission = request.value.post_data_json
    assert submission["taxon_name"] == ""
    assert "taxon_id" not in submission
    assert submission["observed_on"] == "2024-06-01"


def test_no_species_can_be_reversed_and_survives_switching_to_direct(live_server, page):
    _open(live_server, page, "quick", OPTIONS)
    picker = page.locator("#inatSpecies0")
    include = page.locator("#inatIncludeTaxon0")
    picker.select_option(label="No species")
    expect(include).not_to_be_checked()
    expect(include).to_be_disabled()
    expect(page.locator("#inatTaxonText0")).to_have_text("No species")
    picker.select_option(label="House Finch (Haemorhous mexicanus) · confirmed")
    expect(include).to_be_enabled()
    expect(include).to_be_checked()
    picker.select_option(label="No species")
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"ok": True, "login": "birder42"}))
    page.locator("#inatQuickToken").fill("valid-token")
    page.locator("#inatQuickTokenBtn").click()
    expect(page.locator("#inatTaxon0")).to_have_value("")
    expect(picker.locator("option:checked")).to_have_text("No species")


PICK = (
    "Shown as House Finch (iNat21, 60%) instead of Purple Finch (BioCLIP-2.5, 97%), which scored "
    "higher, because iNaturalist's list of species recorded near this photo's location has House "
    "Finch and not Purple Finch."
)


def test_the_note_names_the_location_pick_of_the_species_chosen(live_server, page):
    """A second subject's species can be a location pick when the prefilled one is not."""
    options = [
        {**OPTIONS[1], "location_pick": None},
        {"species": "House Finch", "scientific_name": "Haemorhous mexicanus", "source": "prediction",
         "confidence": 0.6, "primary": False, "location_pick": PICK},
    ]
    for mode in ("quick", "direct"):
        _open(live_server, page, mode, options)
        note = page.locator("#inatLocationPick0")
        expect(note).to_be_hidden()
        page.locator("#inatSpecies0").select_option(label="House Finch (Haemorhous mexicanus) · 60% prediction")
        expect(note).to_have_text("By location: " + PICK)
        page.locator("#inatSpecies0").select_option(label="No species")
        expect(note).to_be_hidden()
        page.locator("#inatSpecies0").select_option(
            label="Northern Cardinal (Cardinalis cardinalis) · 95% prediction")
        expect(note).to_be_hidden()


def test_the_note_names_the_location_pick_of_the_prefilled_species(live_server, page):
    prepared = {**_prepared("quick", [{**OPTIONS[1], "location_pick": PICK}]), "location_pick": PICK}
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=prepared))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatLocationPick0")).to_have_text("By location: " + PICK)


def test_single_species_photo_has_no_picker(live_server, page):
    _open(live_server, page, "quick", OPTIONS[1:])
    expect(page.locator("#inatSpecies0")).to_have_count(0)
    expect(page.locator("#inatTaxonText0")).to_have_text("Cardinalis cardinalis")


def test_species_queue_compares_account_and_sends_selected_candidate(live_server, page):
    def entry(name, scientific, remote_id, local_id):
        return {"species": name, "scientific_name": scientific, "taxon_rank": "species",
                "taxon_id": local_id, "inat_id": remote_id, "photo_count": 2,
                "best": {"id": 1, "filename": "chosen.jpg"}}

    entries = [entry("House Finch", "Haemorhous mexicanus", 100, 99),
               entry("Northern Cardinal", "Cardinalis cardinalis", 99, 100),
               entry("Unlinked", None, None, None)]
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": entries}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [99], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.route("**/api/life-list/species?*", lambda r: r.fulfill(json={
        "photos": [{"id": 2, "filename": "alternate.jpg"}], "photo_count": 2,
    }))
    page.route("**/api/inat/prepare/2", lambda r: r.fulfill(json=_prepared("direct", OPTIONS)))
    submissions = []

    def submit(route):
        submissions.append(route.request.post_data_json)
        route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"})

    page.route("**/api/inat/submit", submit)
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    expect(page.locator("article")).to_have_count(1)
    expect(page.locator("article")).to_contain_text("House Finch")
    page.get_by_label("Show", exact=True).select_option(label="Already observed")
    expect(page.locator("article h2")).to_have_text(["Northern Cardinal"])
    expect(page.locator("#summary")).to_contain_text("1 of 2 linked species already observed.")
    page.get_by_label("Show", exact=True).select_option(label="Unreported on iNaturalist")
    expect(page.locator("article h2")).to_have_text(["House Finch"])
    expect(page.locator("article")).to_contain_text("chosen.jpg")
    page.get_by_role("button", name="Next").click()
    expect(page.locator("article")).to_contain_text("alternate.jpg")
    page.locator(".preview img").click(button="right")
    with page.expect_popup() as browse:
        page.get_by_role("menuitem", name="Open in Browse").click()
    expect(browse.value.locator("#viewDialog")).to_have_attribute("data-photo-id", "2")
    browse.value.close()
    # The menu must pass the same account, taxon and candidate as the row button.
    page.locator(".preview img").click(button="right")
    page.get_by_role("menuitem", name="Send to iNaturalist").click()
    expect(page.locator("#inatTaxon0")).to_have_value("Haemorhous mexicanus")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("article")).to_have_count(0)
    assert submissions[0]["expected_login"] == "birder"
    assert submissions[0]["taxon_id"] == 100
    assert submissions[0]["photo_id"] == 2
    expect(page.locator("#receipt a")).to_have_attribute("href", "https://www.inaturalist.org/observations/1")


def test_submission_preserves_pending_account_switch(live_server, page):
    def snapshot(login):
        return {"login": login, "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z"}

    pending = []
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": []}))
    page.route("**/api/inat/account-species?login=first", lambda r: r.fulfill(json=snapshot("first")))
    page.route("**/api/inat/account-species?login=second", lambda route: pending.append(route))
    page.goto(f"{live_server['url']}/inaturalist")
    login = page.get_by_label("iNaturalist username")
    refresh = page.get_by_role("button", name="Refresh observations")
    login.fill("first")
    refresh.click()
    expect(page.locator("#summary")).to_contain_text("first ·")
    login.fill("second")
    with page.expect_request("**/api/inat/account-species?login=second"):
        refresh.click()
    page.evaluate("""document.dispatchEvent(new CustomEvent('inat:species-submitted', {
        detail: {login: 'first', id: 100, url: 'https://www.inaturalist.org/observations/1'}
    }))""")
    expect(page.locator("#status")).to_have_text("Checking observations…")
    cached = page.evaluate("JSON.parse(localStorage.getItem('vireo.inaturalist.observer'))")
    assert cached["login"] == "first" and cached["taxon_ids"] == [100]
    pending[0].fulfill(json=snapshot("second"))
    expect(page.locator("#summary")).to_contain_text("second ·")
    expect(page.locator("#status")).to_be_empty()


def test_prepare_all_saves_recommendations_until_individual_review(live_server, page, monkeypatch):
    import publication

    db = live_server["db"]
    with db.transaction():
        for remote_id, name in [(10, "Red-tailed Hawk"), (20, "American Robin")]:
            taxon = db.conn.execute(
                "INSERT INTO taxa (rank,name,common_name,inat_id) VALUES ('species',?,?,?)",
                (name, name, remote_id),
            ).lastrowid
            db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name=?", (taxon, name))
        db.conn.execute("UPDATE photos SET quality_score=0.85")
    monkeypatch.setattr(publication.Publication, "_best_render", lambda *args:
                        publication.Version(publication.Appearance(.9, 500, 0, 1), None, False))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    requests = []
    page.on("request", lambda r: requests.append(r.url) if "/api/inat/" in r.url else None)
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    prepare = page.get_by_role("button", name="Prepare all")
    expect(page.locator("#inatBatchCounts")).to_contain_text("0 of 2 species ready")
    with page.expect_request("**/api/jobs/prepare-inat?*") as submitted:
        prepare.click()
    assert len(submitted.value.post_data_json["entries"]) == 2
    expect(page.locator("#inatBatchProgress")).to_contain_text("Preparation complete")
    expect(page.locator("#inatBatchCounts")).to_contain_text("2 of 2 species ready")
    expect(prepare).to_be_disabled()
    expect(page.locator("#queue .ready")).to_have_count(2)
    expect(page.locator("#inatModal")).to_be_hidden()
    assert not any("/prepare/" in url or "/submit" in url for url in requests)
    page.reload()
    expect(page.locator("#queue .ready")).to_have_count(2)
    hawk = page.locator("#queue article").filter(has_text="Red-tailed Hawk")
    hawk.get_by_role("button", name="Review observation").click()
    expect(page.locator("#inatModal")).to_contain_text("hawk1.jpg")
    assert not any("/submit" in url for url in requests)


def test_prepare_all_skips_ready_and_hidden_rows_and_preserves_manual_selection(live_server, page):
    species = [
        {"species": name, "scientific_name": name, "inat_id": tid, "taxon_id": tid,
         "taxon_rank": "species", "photo_count": 2, "best": {"id": 1, "filename": "first.jpg"}}
        for tid, name in [(10, "Already posted"), (20, "Ready species"), (30, "Retry species"), (None, "Unlinked")]
    ]
    species[1]["preparation"] = {"state": "ready", "primary": 1, "inat": 1, "photos": [species[1]["best"]]}
    species[2]["preparation"] = {"state": "review"}
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": species}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "refreshed_at": "2026-11-01", "taxon_ids": [10],
    }))
    page.route("**/api/life-list/species?*", lambda r: r.fulfill(json={
        "photos": [{"id": 2, "filename": "alternate.jpg"}], "photo_count": 2,
    }))
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "batch"}))
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    retry = page.locator("article").filter(has_text="Retry species")
    retry.get_by_role("button", name="Next").click()
    expect(retry.locator(".info")).to_contain_text("alternate.jpg")
    page.evaluate("window.safeEventSource = (url, callbacks) => {window.batchCallbacks = callbacks;}")
    with page.expect_request("**/api/jobs/prepare-inat?*") as job:
        page.get_by_role("button", name="Prepare all").click()
    assert job.value.post_data_json["entries"] == [{"species": "Retry species", "taxon_id": 30, "photo_id": 1}]
    page.wait_for_function("() => !!window.batchCallbacks")
    page.evaluate("""rec => batchCallbacks.onProgress({
        current:1, total:1, taxon_id:30, recommendation:rec
    })""", species[1]["preparation"])
    expect(retry.locator(".ready")).to_be_visible()
    expect(retry.locator(".info")).to_contain_text("alternate.jpg")
    page.evaluate("batchCallbacks.onComplete({status:'cancelled'})")
    expect(page.locator("#inatBatchProgress")).to_contain_text("canceled")
    expect(page.locator("#inatModal")).to_be_hidden()


def test_review_row_explains_the_problem_and_offers_the_held_pick(live_server, page):
    species = [
        {"species": name, "scientific_name": name, "inat_id": tid, "taxon_id": tid,
         "taxon_rank": "species", "photo_count": 2, "best": {"id": tid, "filename": f"{tid}.jpg"}}
        for tid, name in [(20, "Ready species"), (30, "Held species"), (40, "Unreadable species")]
    ]
    species[0]["preparation"] = {"state": "ready", "primary": 20, "inat": 20, "photos": [species[0]["best"]]}
    species[1]["common_name"] = "Swallow-tailed Hummingbird"
    problem = "Your pick 30.jpg did not pass Vireo's photo check: only 28% of its saved animal region is inside your crop."
    species[1]["preparation"] = {"state": "review", "retry": False, "primary": 30, "inat": 30,
                                 "problem": problem, "photos": [species[1]["best"]]}
    species[2]["preparation"] = {"state": "review", "retry": True, "primary": 40, "inat": 40,
                                 "problem": "Vireo could not open or measure 1 of these photos.",
                                 "photos": [species[2]["best"]]}
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": species}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "refreshed_at": "2026-11-01", "taxon_ids": [],
    }))
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "batch"}))
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    held = page.locator("article").filter(has_text="Swallow-tailed Hummingbird")
    expect(held.locator(".preparation")).to_contain_text("Needs review · " + problem)
    expect(held.get_by_role("button", name="Try again")).to_have_count(0)
    expect(held.get_by_role("button", name="Send 30.jpg anyway")).to_be_visible()
    unreadable = page.locator("article").filter(has_text="Unreadable species")
    expect(unreadable.get_by_role("button", name="Try again")).to_be_visible()

    counts = page.locator("#inatBatchCounts")
    expect(counts).to_contain_text("1 of 3 species ready")
    counts.get_by_role("button", name="Needs review (2)").click()
    expect(held.locator(".preparation")).to_be_focused()
    counts.get_by_role("button", name="Needs review (2)").click()
    expect(unreadable.locator(".preparation")).to_be_focused()

    page.evaluate("() => { window.safeEventSource = (url, callbacks) => callbacks.onComplete({status:'completed'}); }")
    with page.expect_request("**/api/jobs/prepare-inat?*") as job:
        page.get_by_role("button", name="Prepare all").click()
    # Only a review that a second run could change is retried.
    assert job.value.post_data_json["entries"] == [
        {"species": "Unreadable species", "taxon_id": 40, "photo_id": 40}]
    progress = page.locator("#inatBatchProgress")
    expect(progress).to_have_text("2 species need your attention. Select “Needs review” to check each one.")

    # A fast retry can finish before the progress stream opens. The held pick still needs a decision.
    species[2]["preparation"] = {"state": "ready", "primary": 40, "inat": 40, "photos": [species[2]["best"]]}
    page.get_by_role("button", name="Prepare all").click()
    expect(counts).to_contain_text("2 of 3 species ready")
    expect(progress).to_have_text("Swallow-tailed Hummingbird needs your attention. Select “Needs review” to see why.")
    counts.get_by_role("button", name="Needs review (1)").click()
    expect(held.locator(".preparation")).to_be_focused()

    page.evaluate("""document.dispatchEvent(new CustomEvent('inat:species-submitted', {
        detail: {login: 'birder', id: 30, url: 'https://www.inaturalist.org/observations/1'}
    }))""")
    expect(counts).to_contain_text("2 of 2 species ready")
    expect(progress).to_have_text("Preparation complete.")


def test_review_row_with_two_picks_sends_the_selected_photo(live_server, page):
    website, inat = {"id": 40, "filename": "40.jpg"}, {"id": 41, "filename": "41.jpg"}
    species = [{"species": "Split species", "scientific_name": "Split species", "inat_id": 40, "taxon_id": 40,
                "taxon_rank": "species", "photo_count": 3, "best": website,
                "preparation": {"state": "review", "retry": True, "primary": 40, "inat": 41,
                                "problem": "Vireo could not open or measure 1 of these photos.",
                                "photos": [website, inat]}}]
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": species}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "refreshed_at": "2026-11-01", "taxon_ids": [],
    }))
    page.route("**/api/inat/prepare/*", lambda r: r.fulfill(json=_prepared("direct", OPTIONS)))
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    row = page.locator("article").filter(has_text="Split species")
    # The iNaturalist pick is the default for this view.
    expect(row.get_by_role("button", name="Send 41.jpg anyway")).to_be_visible()
    row.locator(".choice").filter(has_text="Website ·").click()
    expect(row.get_by_role("button", name="Send 40.jpg anyway")).to_be_visible()
    row.locator(".choice").filter(has_text="iNaturalist ·").click()
    with page.expect_request("**/api/inat/prepare/*") as sent:
        row.get_by_role("button", name="Send 41.jpg anyway").click()
    assert sent.value.url.endswith("/api/inat/prepare/41")


def test_prepare_all_is_disabled_when_every_review_waits_for_a_choice(live_server, page):
    species = [{"species": "Held species", "scientific_name": "Held species", "inat_id": 30, "taxon_id": 30,
                "taxon_rank": "species", "photo_count": 2, "best": {"id": 30, "filename": "30.jpg"},
                "preparation": {"state": "review", "retry": False, "problem": "None of the 2 photos passed."}}]
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": species}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "refreshed_at": "2026-11-01", "taxon_ids": [],
    }))
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    expect(page.locator("#inatBatchCounts")).to_contain_text("0 of 1 species ready")
    expect(page.get_by_role("button", name="Prepare all")).to_be_disabled()
    row = page.locator("article").filter(has_text="Held species")
    expect(row.locator(".preparation")).to_contain_text("Needs review · None of the 2 photos passed.")
    expect(row.get_by_role("button", name="Try again")).to_have_count(0)


def test_new_places_reviews_two_views_as_one_observation(live_server, page):
    page.route("**/api/inat/locations", lambda r: r.fulfill(json=[
        {"id": 5, "name": "Marsh", "located": True},
    ]))
    species = [
        {"species": name, "scientific_name": name, "inat_id": tid, "taxon_id": tid,
         "taxon_rank": "species", "photo_count": 2, "best": {"id": 1, "filename": "front.jpg"}}
        for tid, name in [(10, "Local species"), (20, "New here"), (30, "Never posted")]
    ]
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": species}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "refreshed_at": "2026-11-01", "taxon_ids": (
            [10] if "location_id=5" in r.request.url else [10, 20]
        ),
    }))
    page.route("**/api/life-list/species?*", lambda r: r.fulfill(json={
        "photos": [{"id": 2, "filename": "side.jpg"}], "photo_count": 2,
    }))
    page.route("**/api/inat/prepare/1", lambda r: r.fulfill(json=_prepared("direct", [])))
    page.route("**/api/inat/prepare/2", lambda r: r.fulfill(json={**_prepared("direct", []), "filename": "side.jpg"}))
    submissions = []

    def accept(route):
        submissions.append(route.request.post_data_json)
        route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/42"})

    page.route("**/api/inat/submit", accept)
    page.goto(f"{live_server['url']}/inaturalist")
    area = page.get_by_label("Check observations within 10 km of")
    expect(area).to_be_hidden()
    page.get_by_label("Show", exact=True).select_option("places")
    area.select_option("5")
    page.get_by_label("iNaturalist username").fill("birder")
    with page.expect_request("**/api/life-list?*") as photos:
        page.get_by_role("button", name="Refresh observations").click()
    assert "location_id" not in photos.value.url
    expect(page.locator("article")).to_have_count(1)
    expect(page.locator("article h2")).to_have_text("New here")
    with page.expect_request("**/api/life-list?*") as photos:
        page.get_by_label("Show", exact=True).select_option("missing")
    expect(area).to_be_hidden()
    assert "location_id" not in photos.value.url
    expect(page.locator("article h2")).to_have_text("Never posted")
    page.get_by_label("Show", exact=True).select_option("places")
    expect(page.locator("article h2")).to_have_text("New here")
    page.get_by_text("Select views of the same individual").click()
    page.get_by_label("front.jpg").check()
    page.get_by_label("side.jpg").check()
    page.get_by_role("button", name="Review observation").click()
    expect(page.locator("#inatCards")).to_contain_text("2 views of one individual")
    expect(page.locator('.inat-selected img[alt="side.jpg"]')).to_have_count(1)
    expect(page.locator("#inatReviewBtn")).to_be_disabled()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#receipt a")).to_have_text("View observation on iNaturalist")
    assert [(s["photo_id"], s["additional_photo_ids"], s["taxon_id"]) for s in submissions] == [(1, [2], 20)]


def test_inat_species_preparation_reviews_the_actual_winner_before_upload(live_server, page):
    entry = {"species": "House Finch", "scientific_name": "Haemorhous mexicanus", "taxon_rank": "species",
             "taxon_id": 99, "inat_id": 100, "photo_count": 50, "best": {"id": 1, "filename": "first.jpg"}}
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": [entry]}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "choose"}))
    prep = {"compared": 50, "unmeasured": 2,
            "measurement_note": "Measured 3 of 5 on a second look · 2 could not be measured · Animal detection failed (2)"}
    result = {"photo_id": 2, "publication_token": "choice", "preparation": prep}
    page.goto(f"{live_server['url']}/inaturalist")
    page.evaluate("""result => {window.safeEventSource = (url, callbacks) =>
        callbacks.onComplete({status:'completed', result})}""", result)
    prepared = {**_prepared("direct", []), "filename": "winner.jpg",
                "publication_token": "choice", "publication_recipe": {"adjustments": {"exposure": 0.3}}}
    page.route("**/photos/2/edit-preview?*", lambda r: r.fulfill(content_type="image/svg+xml", body='<svg xmlns="http://www.w3.org/2000/svg"/>'))
    page.route("**/api/inat/prepare/2", lambda r: r.fulfill(json=prepared))
    posted = []

    def submit(route):
        posted.append(route.request.post_data_json)
        route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"})

    page.route("**/api/inat/submit", submit)
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    with page.expect_request("**/api/inat/prepare/2") as request:
        page.get_by_role("button", name="Prepare best photo").click()
    assert request.value.headers["x-vireo-publication"] == "choice"
    expect(page.locator("#inatModal")).to_contain_text("winner.jpg")
    expect(page.locator("#inatModal")).to_contain_text("50 candidates checked")
    expect(page.locator("#inatModal")).to_contain_text(prep["measurement_note"])
    expect(page.locator("#inatTaxon0")).to_have_value("Haemorhous mexicanus")
    choice = page.get_by_label("Use automatic edit")
    expect(choice).to_be_checked()
    choice.uncheck()
    original = page.get_by_alt_text("Original photo", exact=True)
    expect(original).to_have_attribute("src", live_server["url"] + "/photos/2/edit-preview?size=720&recipe=%7B%7D")
    choice.check()
    assert posted == []
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("article")).to_have_count(0)
    assert posted[0]["publication_token"] == "choice"
    assert posted[0]["photo_id"] == 2


def test_quick_dialog_keeps_edit_opt_out_when_switching_to_direct(live_server, page):
    prepared = {**_prepared("quick", []), "publication_token": "edit",
                "publication_recipe": {"adjustments": {"exposure": 0.3}}}
    page.route("**/api/inat/prepare/1", lambda r: r.fulfill(json=prepared))
    page.route("**/photos/1/edit-preview?*", lambda r: r.fulfill(
        content_type="image/svg+xml", body='<svg xmlns="http://www.w3.org/2000/svg"/>',
    ))
    page.route("**/api/inat/token", lambda r: r.fulfill(json={"ok": True, "login": "birder"}))
    page.route("**/api/inat/submit", lambda r: r.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"}))
    page.goto(f"{live_server['url']}/library")
    with page.expect_request("**/api/inat/prepare/1") as request:
        page.evaluate("submitToInat(1)")
    assert request.value.headers["x-vireo-publication"] == "auto"
    page.get_by_label("Use automatic edit").uncheck()
    page.locator("#inatTag0").fill("Perched")
    page.locator("#inatTag0").press("Enter")
    page.locator("#inatQuickToken").fill("valid-token")
    page.locator("#inatQuickTokenBtn").click()
    expect(page.locator("#inatTaxon0")).to_be_visible()
    expect(page.locator("#inatAuto0")).to_have_count(0)
    with page.expect_request("**/api/inat/submit") as submit:
        page.locator("#inatSubmitBtn").click()
    assert submit.value.post_data_json["tags"] == ["Perched"]
    assert "publication_token" not in submit.value.post_data_json
    assert submit.value.post_data_json["photo_id"] == 1


def test_geoprivacy_explains_only_the_active_setting_and_omission_is_reversible(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    dialog = page.locator("#inatModal")
    expect(dialog.locator("#inatLocationSummary")).to_have_count(0)
    expect(dialog.get_by_role("button", name="Omit all coordinates")).to_have_count(0)
    hint = dialog.locator("#inatGeoHint0")
    privacy = dialog.get_by_label("Geoprivacy")
    expect(hint).to_have_text("Anyone may see the exact location.")
    for invalid in ["12oops", "91", ""]:
        dialog.get_by_label("Latitude").fill(invalid)
        expect(hint).to_contain_text("Enter a valid latitude")
        expect(privacy).to_be_disabled()
    dialog.get_by_label("Latitude").fill("0")
    privacy.select_option("obscured")
    expect(hint).to_contain_text("receives the exact location and shows a nearby point")
    privacy.select_option("private")
    expect(hint).to_contain_text("receives the exact location and hides it")
    include = dialog.get_by_label("Include coordinates")
    include.uncheck()
    expect(hint).to_have_text("No coordinates will be sent.")
    expect(privacy).to_be_disabled()
    expect(dialog.get_by_label("Longitude")).to_be_disabled()
    include.check()
    expect(privacy).to_have_value("private")
    expect(dialog.get_by_label("Latitude")).to_have_value("0")
    expect(dialog.get_by_label("Longitude")).to_have_value("-117.1")
    dialog.get_by_label("Latitude").fill("")
    dialog.get_by_label("Longitude").fill("")
    expect(hint).to_have_text("No coordinates will be sent.")
    expect(privacy).to_be_disabled()


def test_quick_dialog_disables_location_for_photo_without_gps(live_server, page):
    prepared = {**_prepared("quick", OPTIONS), "latitude": None, "longitude": None}
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=prepared))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatIncludeLocation0")).to_be_disabled()
    expect(page.locator("#inatCard0 .inat-hint")).to_have_count(0)


def test_quick_batch_clears_cached_coordinates_for_only_the_unchecked_photo(live_server, page):
    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=_prepared("quick", OPTIONS)))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInatBatch([1, 2])")
    link = page.locator("#inatCard0 a[data-inat-upload]")
    location = page.locator("#inatCard0").get_by_role("checkbox", name="Location (JPEG and upload link)")
    expect(location).to_be_checked()
    # Run the normal link builder without opening an external tab.
    link.evaluate("el => el.addEventListener('click', event => event.preventDefault())")
    link.click()
    assert "lat=32.7&lng=-117.1" in link.get_attribute("href")
    expect(page.locator("#inatCard0 .inat-hint")).to_have_count(0)
    location.uncheck()
    expect(link).to_have_attribute("href", "https://www.inaturalist.org/observations/upload")
    link.click()
    assert "lat=" not in link.get_attribute("href")
    assert "lng=" not in link.get_attribute("href")
    page.locator("#inatTab1").click()
    expect(page.locator("#inatIncludeLocation1")).to_be_checked()
    page.locator("#inatTab0").click()
    expect(location).not_to_be_checked()
    location.check()
    link.click()
    assert "lat=32.7&lng=-117.1" in link.get_attribute("href")


def test_add_observation_preserves_each_photos_tags_and_coordinates(live_server, page):
    posted = []

    def prepare(route):
        pid = int(route.request.url.rsplit("/", 1)[1])
        route.fulfill(json={**_prepared("direct", OPTIONS), "filename": f"hawk{pid}.jpg",
                            "tag_options": ["Backyard", "In flight", "For <review>"]})

    def submit(route):
        posted.extend(route.request.post_data_json["submissions"])
        complete_job(route, {"results": [
            {"observation_url": f"https://www.inaturalist.org/observations/{item['photo_id']}"}
            for item in posted
        ]})

    page.route("**/api/inat/prepare/*", prepare)
    page.route("**/api/jobs/inat-submit", submit)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    dialog = page.locator("#inatModal")
    first = dialog.locator("#inatCard0")
    tag = first.get_by_role("button", name="Backyard")
    expect(tag).to_have_attribute("aria-pressed", "false")
    tag.click()
    expect(tag).to_have_attribute("aria-pressed", "true")
    tag.click()
    first.get_by_role("button", name="In flight").click()
    first.get_by_label("New tag").fill("  Adult  ")
    first.get_by_label("New tag").press("Enter")
    first.get_by_label("New tag").fill("adult")
    first.get_by_role("button", name="Add", exact=True).click()
    expect(first.get_by_role("button", name="Adult")).to_have_attribute("aria-pressed", "true")
    first.get_by_label("Include coordinates").uncheck()
    first.get_by_label("Notes").fill("First bird")
    dialog.get_by_role("button", name="Add observation").click()
    expect(dialog.locator("#inatSubmitBtn")).to_be_hidden()
    expect(dialog.get_by_role("button", name="hawk1.jpg")).to_be_disabled()
    dialog.get_by_label("Search by filename").fill("hawk2")
    dialog.get_by_label("Search by filename").press("Enter")
    expect(dialog.locator(".inat-library button")).to_have_count(1)
    dialog.get_by_role("button", name="hawk2.jpg").click()
    expect(dialog.locator("#inatStrip img")).to_have_count(2)
    expect(dialog.locator("#inatTab1")).to_have_attribute("aria-current", "true")
    second = dialog.locator("#inatCard1")
    second.get_by_role("button", name="For <review>").click()
    second.get_by_label("Geoprivacy").select_option("private")
    second.get_by_label("Longitude").fill("0")
    dialog.locator("#inatTab0").click()
    expect(first.get_by_label("Notes")).to_have_value("First bird")
    expect(first.get_by_label("Include coordinates")).not_to_be_checked()
    expect(tag).to_have_attribute("aria-pressed", "false")
    dialog.get_by_role("button", name="Send 2 observations").click()
    expect(dialog.locator("#inatProgressText")).to_contain_text("2 / 2 submitted")
    assert [item["photo_id"] for item in posted] == [1, 2]
    assert posted[0]["tags"] == ["In flight", "Adult"]
    assert posted[0]["latitude"] is posted[0]["longitude"] is None
    assert posted[1]["tags"] == ["For <review>"]
    assert (posted[1]["latitude"], posted[1]["longitude"], posted[1]["geoprivacy"]) == (32.7, 0, "private")


def test_add_view_sends_other_photos_of_the_same_animal_as_one_observation(live_server, page):
    posted = []

    def prepare(route):
        pid = int(route.request.url.rsplit("/", 1)[1])
        route.fulfill(json={**_prepared("direct", []), "filename": f"hawk{pid}.jpg", "folder_id": 1})

    def submit(route):
        posted.append(route.request.post_data_json)
        route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"})

    page.route("**/api/inat/prepare/*", prepare)
    page.route("**/api/inat/submit", submit)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    dialog = page.locator("#inatModal")
    card = dialog.locator("#inatCard0")
    with page.expect_request("**/api/photos/query") as query:
        card.get_by_role("button", name="Add view").click()
    body = query.value.post_data_json
    assert (body["folder_id"], body["focus_photo_id"], body["sort"]) == (1, 1, "date")
    picker = dialog.locator("#inatPicker")
    expect(picker.get_by_role("status")).to_contain_text("another photo of the animal in hawk1.jpg")
    expect(picker.locator(".inat-library button")).to_have_count(3)
    expect(picker.get_by_role("button", name="hawk1.jpg")).to_be_disabled()
    picker.get_by_role("button", name="hawk3.jpg").click()
    expect(card.get_by_role("button", name="Add view")).to_be_focused()
    card.get_by_role("button", name="Add view").click()
    expect(picker.get_by_role("button", name="hawk3.jpg")).to_be_disabled()
    picker.get_by_role("button", name="hawk2.jpg").click()
    expect(card).to_contain_text("3 views of one individual")
    expect(dialog.locator("#inatStrip")).to_be_hidden()
    card.get_by_role("button", name="Remove view 2").click()
    expect(card).to_contain_text("2 views of one individual")
    dialog.locator("#inatSubmitBtn").click()
    expect(dialog.locator("#inatProgressText")).to_contain_text("1 succeeded")
    assert [(item["photo_id"], item["additional_photo_ids"]) for item in posted] == [(1, [2])]


def test_removing_observation_keeps_remaining_fields_and_prevents_invalid_batch(live_server, page):
    posted = []

    def submit(route):
        posted.append(route.request.post_data_json)
        route.fulfill(status=502, json={"error": "Photo upload failed"})

    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=_prepared("direct", OPTIONS)))
    page.route("**/api/inat/submit", submit)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInatBatch([1, 2, 3])")
    page.locator("#inatTab1").click()
    page.locator("#inatLat1").fill("91")
    page.locator("#inatTab0").click()
    page.locator("#inatRemove").click()
    page.locator("#inatTab2").click()
    page.locator("#inatDesc2").fill("Last bird")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatCard1")).to_be_visible()
    expect(page.locator("#inatGeoHint1")).to_contain_text("Enter a valid latitude")
    assert not posted
    page.locator("#inatRemove").click()
    expect(page.locator("#inatStrip")).to_be_hidden()
    page.locator("#inatSpecies2").select_option("0")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus2")).to_contain_text("Photo upload failed")
    assert [(s["photo_id"], s["description"], s["taxon_name"]) for s in posted] == [
        (3, "Last bird", "Haemorhous mexicanus"),
    ]


def test_invalid_tags_stop_the_whole_batch_before_upload(live_server, page):
    prepared = {**_prepared("direct", []), "tag_options": ["X" * 257]}
    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=prepared))
    posted = []
    page.route("**/api/jobs/inat-submit", lambda route: posted.append(route.request.post_data_json))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInatBatch([1, 2])")
    page.locator("#inatTab1").click()
    page.locator("#inatCard1 .inat-tag").click()
    page.locator("#inatTab0").click()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatCard1 [role=alert]")).to_be_visible()
    assert not posted
    page.locator("#inatCard1 .inat-tag").click()
    expect(page.locator("#inatCard1 [role=alert]")).to_be_hidden()


def test_back_from_library_discards_late_preparation(live_server, page):
    pending = []
    _open(live_server, page, "direct", [])
    page.route("**/api/inat/prepare/2", lambda route: pending.append(route))
    page.locator("#inatAdd").click()
    with page.expect_request("**/api/inat/prepare/2"):
        page.locator("#inatPicker").get_by_role("button", name="hawk2.jpg").click()
    page.get_by_role("button", name="Back to review").click()
    with page.expect_response("**/api/inat/prepare/2"):
        pending[0].fulfill(json=_prepared("direct", []))
    expect(page.locator("#inatStrip")).to_be_hidden()
    expect(page.locator("#inatSubmitBtn")).to_have_text("Publish now")


def test_ready_species_compares_destinations_and_binds_the_chosen_edit(live_server, page):
    choices = [{"id": 1, "filename": "website.jpg", "timestamp": "2026-03-02T10:13:14"},
               {"id": 2, "filename": "detail.jpg", "timestamp": "2026-03-02T12:15:17"}]
    rec = {"state": "ready", "primary": 1, "inat": 2, "photos": choices}
    entry = {"species": "House Finch", "scientific_name": "Haemorhous mexicanus", "taxon_rank": "species",
             "taxon_id": 99, "inat_id": 100, "photo_count": 20, "best": choices[0], "preparation": rec}
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": [entry]}))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "review"}))
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    panel = page.locator(".preparation")
    expect(panel).to_contain_text("Ready")
    expect(panel.locator(".choice[aria-pressed=true]")).to_contain_text("12:15")
    panel.locator(".choice", has_text="Website").click()
    expect(panel.locator(".choice[aria-pressed=true]")).to_contain_text("10:13")
    result = {"photo_id": 2, "publication_token": "detail-edit",
              "recommendation": {**rec, "photos": [{**p, "token": p["filename"] + "-edit"} for p in choices]}}
    page.evaluate("""result => {window.safeEventSource = (url, cb) =>
        cb.onComplete({status:'completed', result})}""", result)
    page.route("**/api/inat/prepare/1", lambda r: r.fulfill(json={
        **_prepared("direct", []), "filename": "website.jpg",
    }))
    with page.expect_request("**/api/inat/prepare/1") as request:
        panel.get_by_role("button", name="Review observation").click()
    assert request.value.headers["x-vireo-publication"] == "website.jpg-edit"
    expect(page.locator("#inatModal")).to_contain_text("website.jpg")


def test_review_opens_prefilled_page_without_publishing(live_server, page):
    review_url = "https://www.inaturalist.org/observations/new?local_photo_id=87"
    page.context.route(review_url, lambda route: route.fulfill(body="Save observation"))
    page.route("**/api/inat/review", lambda route: route.fulfill(json={"review_url": review_url}))
    published = []
    page.route("**/api/inat/submit", lambda route: published.append(route))
    _open(live_server, page, "direct", OPTIONS)
    page.locator("#inatSpecies0").select_option("0")
    page.locator("#inatDate0").fill("2026-01-02")
    page.locator("#inatDesc0").fill("Down by the creek")
    page.locator("#inatLat0").fill("0")
    expect(page.locator("#inatOpenAfter")).not_to_be_checked()
    with page.expect_popup() as popup, page.expect_request("**/api/inat/review") as request:
        page.get_by_role("button", name="Review on iNaturalist").click()
    expect(popup.value).to_have_url(review_url)
    popup.value.close()
    assert request.value.post_data_json == {
        "photo_id": 1, "taxon_name": "Haemorhous mexicanus", "observed_on": "2026-01-02",
        "view_order": [1], "view_tokens": {},
        "latitude": 0, "longitude": -117.1, "geoprivacy": "open", "description": "Down by the creek",
    }
    expect(page.locator("#inatSubmitBtn")).to_be_hidden()
    expect(page.get_by_role("link", name="Open review page")).to_have_attribute("href", review_url)
    assert not published


def test_review_protects_gps_and_keeps_link_if_popup_blocked(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    page.evaluate("window.open = () => null")
    review_url = "https://www.inaturalist.org/observations/new?local_photo_id=87"
    page.route("**/api/inat/review", lambda route: route.fulfill(json={"review_url": review_url}))
    review = page.locator("#inatReviewBtn")
    page.locator("#inatGeo0").select_option("private")
    expect(review).to_be_disabled()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()
    expect(page.locator("#inatReviewHint")).to_contain_text("Omit coordinates")
    page.locator("#inatIncludeLocation0").uncheck()
    with page.expect_request("**/api/inat/review") as request:
        review.click()
    assert request.value.post_data_json["latitude"] is None
    assert request.value.post_data_json["longitude"] is None
    expect(page.get_by_role("link", name="Open review page")).to_have_attribute("href", review_url)
    page.locator("#inatActions .modal-btn-cancel").click()
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatReviewBtn")).to_be_enabled()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()


def test_browser_can_open_published_observation(live_server, page):
    url = "https://www.inaturalist.org/observations/77"
    page.context.route(url, lambda route: route.fulfill(body="Published"))
    page.route("**/api/inat/submit", lambda route: route.fulfill(json={"observation_url": url}))
    _open(live_server, page, "direct", OPTIONS)
    page.get_by_label("Open after publishing").check()
    with page.expect_popup() as popup:
        page.locator("#inatSubmitBtn").click()
    expect(popup.value).to_have_url(url)
    popup.value.close()
    expect(page.locator("#inatReviewBtn")).to_be_hidden()
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")


def test_review_of_a_closed_dialog_does_not_let_the_next_one_drop_tags(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    page.evaluate("window.open = () => null")
    pending = []
    page.route("**/api/inat/review", lambda route: pending.append(route))
    with page.expect_request("**/api/inat/review"):
        page.locator("#inatReviewBtn").click()
    page.locator("#inatActions .modal-btn-cancel").click()
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatModal")).to_have_class("modal-overlay open")
    page.locator("#inatTag0").fill("Perched")
    page.locator("#inatTag0").press("Enter")
    review = page.locator("#inatReviewBtn")
    expect(review).to_be_disabled()
    expect(page.locator("#inatReviewHint")).to_contain_text("can’t preset tags")
    # Even if the button is forced on, review must not upload without the tag.
    page.evaluate("document.getElementById('inatReviewBtn').disabled = false")
    review.click()
    expect(review).to_be_disabled()
    assert len(pending) == 1
    pending[0].fulfill(json={"review_url": "https://www.inaturalist.org/observations/new?local_photo_id=87"})
    expect(page.get_by_role("link", name="Open review page")).to_have_count(0)
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()


def test_review_failure_keeps_edits_and_allows_retry(live_server, page):
    page.set_viewport_size({"width": 1000, "height": 650})
    _open(live_server, page, "direct", OPTIONS)
    page.evaluate("document.documentElement.setAttribute('data-theme', 'vireo-gold')")
    page.evaluate("window.open = () => null")
    page.route("**/api/inat/review", lambda route: route.fulfill(
        status=502, json={"error": "Photo upload failed."},
    ))
    page.locator("#inatDesc0").fill("Keep these notes")
    review = page.locator("#inatReviewBtn")
    expect(review).to_be_in_viewport(ratio=1)
    expect(page.locator("#inatSubmitBtn")).to_be_in_viewport(ratio=1)
    review.click()
    expect(page.locator("#toastContainer")).to_contain_text("Photo upload failed.")
    expect(page.locator("#inatDesc0")).to_have_value("Keep these notes")
    expect(page.locator("#inatDesc0")).to_be_editable()
    expect(review).to_be_enabled()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()


def test_review_with_a_rejected_token_asks_for_a_new_one_in_the_dialog(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    page.evaluate("window.open = () => null")
    reviews = []
    review_url = "https://www.inaturalist.org/observations/new?local_photo_id=87"

    def review_route(route):
        reviews.append(route.request.post_data_json)
        if len(reviews) == 1:
            route.fulfill(status=401, json={
                "error": "The saved iNaturalist token has expired. Paste a new token.",
                "code": "inat_token_needed",
            })
        else:
            route.fulfill(json={"review_url": review_url})

    page.route("**/api/inat/review", review_route)
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"login": "birder"}))
    page.locator("#inatDesc0").fill("Keep these notes")
    review = page.locator("#inatReviewBtn")
    review.click()
    setup = page.locator("#inatTokenSetup")
    expect(setup).to_contain_text("The saved iNaturalist token has expired. Paste a new token.")
    expect(page.locator("#inatDesc0")).to_have_value("Keep these notes")

    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(setup).to_have_count(0)
    expect(page.locator("#inatDesc0")).to_have_value("Keep these notes")
    expect(review).to_be_enabled()
    review.click()
    expect(page.get_by_role("link", name="Open review page")).to_have_attribute("href", review_url)
    assert len(reviews) == 2
    assert reviews[1]["description"] == "Keep these notes"


def test_replacing_a_token_keeps_a_running_export_locked(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    page.evaluate("window.open = () => null")
    page.route("**/api/inat/review", lambda route: route.fulfill(status=401, json={
        "error": "Paste a new iNaturalist token.", "code": "inat_token_needed",
    }))
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"login": "birder"}))
    exports = []
    page.route("**/api/inat/export", lambda route: exports.append(route))
    page.locator("#inatReviewBtn").click()
    setup = page.locator("#inatTokenSetup")
    expect(setup).to_be_visible()

    export = page.locator("#inatQuickExportBtn")
    export.click()
    page.get_by_label("Export folder path").fill("/exports")
    with page.expect_request("**/api/inat/export"):
        page.get_by_role("button", name="Export", exact=True).click()
    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(setup).to_have_count(0)
    expect(export).to_have_text("Exporting…")
    expect(export).to_be_disabled()
    expect(page.locator("#inatPrepareBatch")).to_be_disabled()

    exports[0].fulfill(status=500, json={"error": "Drive unavailable"})
    expect(page.locator("#inatQuickExportStatus")).to_contain_text("Drive unavailable")
    expect(export).to_be_enabled()
    expect(page.locator("#inatPrepareBatch")).to_be_enabled()
    expect(page.locator("#inatAdd")).to_be_enabled()


def test_a_rejected_token_is_replaced_in_the_dialog_without_losing_the_fields(live_server, page):
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=_prepared("direct", OPTIONS)))
    submissions = []

    def submit(route):
        submissions.append(route.request.post_data_json)
        if len(submissions) == 1:
            route.fulfill(status=403, json={
                "error": "The saved iNaturalist token belongs to someone. Paste a token for birder.",
                "code": "inat_token_needed",
            })
        else:
            route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"})

    tokens = []
    page.route("**/api/inat/submit", submit)
    page.route("**/api/inat/token", lambda route: (
        tokens.append(route.request.post_data_json), route.fulfill(json={"login": "birder"})))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1, {login: 'birder', name: 'Cardinalis cardinalis', id: 5})")
    page.locator("#inatDesc0").fill("Perched on a wire")
    page.locator("#inatSubmitBtn").click()

    setup = page.locator("#inatTokenSetup")
    expect(setup).to_contain_text("The saved iNaturalist token belongs to someone. Paste a token for birder.")
    expect(setup).to_contain_text("while signed in to iNaturalist as birder")
    expect(setup.get_by_role("link", name="Get a token")).to_have_attribute(
        "href", "https://www.inaturalist.org/users/api_token")
    expect(page.locator("#inatSubmitBtn")).to_be_disabled()
    expect(page.locator("#inatQuickToken")).to_be_focused()

    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(setup).to_have_count(0)
    assert tokens == [{"token": "new-token"}]
    expect(page.locator("#inatDesc0")).to_have_value("Perched on a wire")
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()
    expect(page.locator("#inatQuickExportBtn")).to_be_enabled()
    expect(page.locator("#inatPrepareBatch")).to_be_enabled()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")
    assert len(submissions) == 2
    assert submissions[1]["description"] == "Perched on a wire"
    assert submissions[1]["expected_login"] == "birder"


def test_add_view_after_a_token_retry_can_go_back_to_the_review(live_server, page):
    def prepare(route):
        pid = int(route.request.url.rsplit("/", 1)[1])
        route.fulfill(json={**_prepared("direct", []), "filename": f"hawk{pid}.jpg", "folder_id": 1})

    submissions = []

    def submit(route):
        submissions.append(route.request.post_data_json)
        if len(submissions) == 1:
            route.fulfill(status=403, json={
                "error": "Paste a new iNaturalist token.", "code": "inat_token_needed",
            })
        else:
            route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/1"})

    page.route("**/api/inat/prepare/*", prepare)
    page.route("**/api/inat/submit", submit)
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"login": "birder"}))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    dialog = page.locator("#inatModal")
    card = dialog.locator("#inatCard0")
    page.locator("#inatDesc0").fill("Perched on a wire")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatTokenSetup")).to_contain_text("Paste a new iNaturalist token.")
    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()

    card.get_by_role("button", name="Add view").click()
    picker = dialog.locator("#inatPicker")
    expect(picker).to_be_visible()
    back = dialog.get_by_role("button", name="Back to review")
    expect(back).to_be_visible()
    expect(back).to_be_enabled()
    page.keyboard.press("Escape")
    expect(picker).to_have_count(0)
    expect(dialog).to_be_visible()
    expect(page.locator("#inatAdd")).to_be_hidden()
    expect(page.locator("#inatDesc0")).to_have_value("Perched on a wire")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")
    assert [(s["photo_id"], s["additional_photo_ids"]) for s in submissions] == [(1, []), (1, [])]


def test_token_retry_sends_the_later_observation_after_an_earlier_success(live_server, page):
    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=_prepared("direct", OPTIONS)))
    submissions = []

    def submit(route):
        items = route.request.post_data_json["submissions"]
        submissions.extend(items)
        results = [{"observation_url": f"https://www.inaturalist.org/observations/{item['photo_id']}"}
                   for item in items]
        if len(submissions) == 2:
            results[1] = {"error": "Paste a new iNaturalist token.", "code": "inat_token_needed"}
        complete_job(route, {"results": results})

    page.route("**/api/jobs/inat-submit", submit)
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"login": "birder"}))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInatBatch([1, 2])")
    expect(page.locator("#inatTab1")).to_be_visible()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatTokenSetup")).to_contain_text("Paste a new iNaturalist token.")
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")

    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus1")).to_contain_text("Submitted")
    assert [s["photo_id"] for s in submissions] == [1, 2, 2]


@pytest.mark.parametrize("include_location", [True, False])
def test_place_accuracy_is_editable_and_bound_to_the_outgoing_point(live_server, page, include_location):
    data = {**_prepared("direct", OPTIONS), "positional_accuracy": 70}
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=data))
    page.route("**/api/inat/submit", lambda route: route.fulfill(
        json={"observation_url": "https://www.inaturalist.org/observations/1"}))
    page.goto(live_server["url"] + "/library")
    page.evaluate("submitToInat(1)")
    radius = page.locator("#inatRadius0")
    expect(radius).to_have_value("70")
    page.locator("#inatLat0").fill("0")
    expect(radius).to_have_value("")
    radius.fill("0")
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatGeoHint0")).to_contain_text("whole number")
    radius.fill("30")
    include = page.locator("#inatIncludeLocation0")
    include.uncheck()
    expect(radius).to_be_disabled()
    if include_location:
        include.check()
    with page.expect_request("**/api/inat/submit") as request:
        page.locator("#inatSubmitBtn").click()
    body = request.value.post_data_json
    if include_location:
        assert body["positional_accuracy"] == 30
    else:
        assert body["latitude"] is body["longitude"] is None
        assert "positional_accuracy" not in body
