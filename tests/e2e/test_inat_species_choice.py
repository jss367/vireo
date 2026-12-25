"""The iNaturalist dialog for a photo that shows more than one species."""

from playwright.sync_api import expect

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
    page.goto(f"{live_server['url']}/browse")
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
    page.goto(f"{live_server['url']}/browse")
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
    page.goto(f"{live_server['url']}/browse")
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
    page.get_by_role("button", name="Refresh").click()
    expect(page.locator("article")).to_have_count(1)
    expect(page.locator("article")).to_contain_text("House Finch")
    page.get_by_label("Show", exact=True).select_option(label="Already observed")
    expect(page.locator("article h2")).to_have_text(["Northern Cardinal"])
    expect(page.locator("#summary")).to_contain_text("1 of 2 linked species already observed.")
    page.get_by_label("Show", exact=True).select_option(label="Missing species")
    expect(page.locator("article h2")).to_have_text(["House Finch"])
    expect(page.locator("article")).to_contain_text("chosen.jpg")
    page.get_by_role("button", name="Next").click()
    expect(page.locator("article")).to_contain_text("alternate.jpg")
    page.locator(".preview img").click(button="right")
    with page.expect_popup() as browse:
        page.get_by_role("menuitem", name="Open in Browse").click()
    expect(browse.value).to_have_url(f"{live_server['url']}/browse?photo_id=2")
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
    refresh = page.get_by_role("button", name="Refresh")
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
    page.get_by_role("button", name="Refresh").click()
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
    page.get_by_role("button", name="Refresh").click()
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
    submissions = []

    def accept(route):
        submissions.append(route.request.post_data_json)
        route.fulfill(json={"observation_url": "https://www.inaturalist.org/observations/42"})

    page.route("**/api/inat/submit", accept)
    page.goto(f"{live_server['url']}/inaturalist")
    page.get_by_label("Location", exact=True).select_option("5")
    page.get_by_label("Show", exact=True).select_option("places")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh").click()
    expect(page.locator("article")).to_have_count(1)
    expect(page.locator("article h2")).to_have_text("New here")
    page.get_by_text("Select views of the same individual").click()
    page.get_by_label("front.jpg").check()
    page.get_by_label("side.jpg").check()
    page.get_by_role("button", name="Review observation").click()
    expect(page.locator("#inatCards")).to_contain_text("2 views of one individual")
    expect(page.locator("#inatReviewBtn")).to_have_count(0)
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
    page.get_by_role("button", name="Refresh").click()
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
    page.goto(f"{live_server['url']}/browse")
    with page.expect_request("**/api/inat/prepare/1") as request:
        page.evaluate("submitToInat(1)")
    assert request.value.headers["x-vireo-publication"] == "auto"
    page.get_by_label("Use automatic edit").uncheck()
    page.locator("#inatQuickToken").fill("valid-token")
    page.locator("#inatQuickTokenBtn").click()
    expect(page.locator("#inatTaxon0")).to_be_visible()
    expect(page.locator("#inatAuto0")).to_have_count(0)
    with page.expect_request("**/api/inat/submit") as submit:
        page.locator("#inatSubmitBtn").click()
    assert "publication_token" not in submit.value.post_data_json
    assert submit.value.post_data_json["photo_id"] == 1


def test_location_summary_distinguishes_obscuring_from_omission(live_server, page):
    _open(live_server, page, "direct", OPTIONS)
    summary = page.locator("#inatLocationSummary")
    expect(summary).to_contain_text("This photo has GPS")
    page.locator("#inatLat0").fill("12oops")
    expect(summary).not_to_contain_text("still send coordinates")
    expect(summary).to_contain_text("Enter a valid latitude")
    page.locator("#inatLat0").fill("91")
    expect(summary).to_contain_text("Enter a valid latitude")
    page.locator("#inatLat0").fill("0")
    expect(summary).to_contain_text("full coordinates for 1")
    page.locator("#inatGeo0").select_option("obscured")
    expect(summary).to_contain_text("0 set to Open")
    expect(summary).to_contain_text("still send coordinates")
    page.get_by_role("button", name="Omit all coordinates").click()
    expect(page.locator("#inatLat0")).to_have_value("")
    expect(page.locator("#inatLng0")).to_have_value("")
    expect(summary).to_have_text("This photo has GPS coordinates. Vireo will omit coordinates and place keywords.")


def test_quick_dialog_skips_coordinate_warning_for_photo_without_gps(live_server, page):
    prepared = {**_prepared("quick", OPTIONS), "latitude": None, "longitude": None}
    page.route("**/api/inat/prepare/1", lambda route: route.fulfill(json=prepared))
    page.goto(f"{live_server['url']}/browse")
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatLocationSummary")).to_have_text(
        "This photo has no GPS coordinates. Vireo will omit place keywords."
    )


def test_quick_location_omission_updates_summary_and_checkbox(live_server, page):
    _open(live_server, page, "quick", OPTIONS)
    summary = page.locator("#inatLocationSummary")
    expect(summary).to_contain_text("Anyone with the JPEG or upload link can read the coordinates.")
    page.get_by_role("button", name="Omit all coordinates").click()
    location = page.locator("#inatIncludeLocation0")
    expect(location).not_to_be_checked()
    expect(summary).to_have_text("This photo has GPS coordinates. Vireo will omit coordinates and place keywords.")
    location.check()
    expect(summary).to_contain_text("Anyone with the JPEG or upload link can read the coordinates.")


def test_quick_batch_warns_until_last_location_is_unchecked(live_server, page):
    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=_prepared("quick", OPTIONS)))
    page.goto(f"{live_server['url']}/browse")
    page.evaluate("submitToInatBatch([1, 2])")
    summary = page.locator("#inatLocationSummary")
    expect(summary).to_contain_text("Full coordinates will be included for 2 photos.")
    page.locator("#inatIncludeLocation0").uncheck()
    expect(summary).to_contain_text("Full coordinates will be included for 1 photo.")
    expect(summary).to_contain_text("Anyone with the JPEG or upload link")
    page.locator("#inatIncludeLocation1").uncheck()
    expect(summary).to_have_text("2 of 2 photos have GPS coordinates. Vireo will omit coordinates and place keywords.")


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
    page.get_by_role("button", name="Refresh").click()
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
    page.get_by_role("button", name="Omit all coordinates").click()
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
    page.goto(f"{live_server['url']}/browse")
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
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")
    assert len(submissions) == 2
    assert submissions[1]["description"] == "Perched on a wire"
    assert submissions[1]["expected_login"] == "birder"


def test_token_retry_sends_the_later_observation_after_an_earlier_success(live_server, page):
    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(json=_prepared("direct", OPTIONS)))
    submissions = []

    def submit(route):
        submissions.append(route.request.post_data_json)
        if len(submissions) == 2:
            route.fulfill(status=403, json={
                "error": "Paste a new iNaturalist token.", "code": "inat_token_needed",
            })
        else:
            route.fulfill(json={"observation_url": f"https://www.inaturalist.org/observations/{len(submissions)}"})

    page.route("**/api/inat/submit", submit)
    page.route("**/api/inat/token", lambda route: route.fulfill(json={"login": "birder"}))
    page.goto(f"{live_server['url']}/browse")
    page.evaluate("submitToInatBatch([1, 2])")
    expect(page.locator("#inatCard1")).to_be_visible()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatTokenSetup")).to_contain_text("Paste a new iNaturalist token.")
    expect(page.locator("#inatStatus0")).to_contain_text("Submitted")

    page.locator("#inatQuickToken").fill("new-token")
    page.get_by_role("button", name="Validate & Save").click()
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()
    page.locator("#inatSubmitBtn").click()
    expect(page.locator("#inatStatus1")).to_contain_text("Submitted")
    assert [s["photo_id"] for s in submissions] == [1, 2, 2]
