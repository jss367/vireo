import json

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.library_filters import add_rating_filter
from e2e.seeded_species import link_seeded_species


def test_saved_site_restores_custom_and_gallery_only_limits(live_server, page, tmp_path):
    source = {"catalog": live_server["db"].library.catalog(), "view": {"version": 1, "source": {"kind": "library"}}}
    sites = [
        {"destination": str(tmp_path / str(limit)), "source": source, "settings": {
            "include_life_list": checklist, "include_highlights": True, "species_preset": "highlights",
            "photos_per_species": count, "limit_per_bucket": limit,
        }}
        for checklist, count, limit in [(True, 8, 7), (False, 1, 3), (False, 1, 0)]
    ]
    page.route("**/api/website/sites", lambda route: route.fulfill(json={"sites": sites, "collections": []}))
    page.goto(live_server["url"] + "/website")
    for site in sites:
        page.locator("#siteProfiles").select_option(label=site["destination"])
        expect(page.locator("#publishGalleryCount")).to_be_visible()
        options = page.evaluate("async () => (await import('/static/website/publish.js')).publishRequestOptions()")
        for key, value in site["settings"].items():
            assert options[key] == value


def test_website_starts_with_the_browse_refinements(live_server, page):
    db = live_server["db"]
    db.conn.execute("UPDATE photos SET timestamp='2021-02-01' WHERE id=1")
    db.commit()
    page.goto(live_server["url"] + "/library?source=library")
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.locator('#viewAxes button[data-row="2021-02-01"]').click(timeout=5000)
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.locator("#navPhotoView")).to_be_visible()
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")
    page.locator("#navPhotoView").select_option("all")
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")


def test_summary_lists_replaced_photos_and_labels_to_check(live_server, page):
    page.route("**/api/jobs/publish-site/preflight", lambda route: route.fulfill(json={
        "life_list_species": 3, "highlight_buckets": 3, "gps_count": 0, "image_count": 3,
        "data_file_count": 3, "page_count": 5,
        "label_checks": {"changed": ["Redhead — a.jpg → b.jpg (reason)"],
                         "kept": ["Wren — c.jpg: reason", "Kestrel — d.jpg: reason"]},
        "unmeasured": ["Osprey — e.jpg"],
    }))
    page.goto(f"{live_server['url']}/website")
    lists = page.locator("#publishPreflight details")
    expect(lists.locator("summary")).to_have_text([
        "Photos replaced because their labels are disputed (1)", "Labels to check, published as they are (2)",
        "Species whose photo was picked before Vireo measured its sharpness (1)"])
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    lists.nth(1).locator("summary").click()
    expect(lists.nth(1).get_by_text("Kestrel — d.jpg: reason")).to_be_visible()


def test_measuring_unmeasured_species_asks_first_and_starts_the_planned_run(live_server, page):
    sent = {}

    def answer(name, reply):
        def handle(route):
            sent[name] = json.loads(route.request.post_data)
            route.fulfill(json=reply)
        return handle

    page.route("**/api/jobs/publish-site/preflight", lambda route: route.fulfill(json={
        "life_list_species": 2, "highlight_buckets": 2, "gps_count": 0, "image_count": 2,
        "data_file_count": 3, "page_count": 5, "unmeasured": ["Osprey — e.jpg", "Heron — f.jpg"],
    }))
    page.route("**/api/website/contenders", answer("contenders", {
        "photo_ids": [5, 3], "species": 1, "no_animal": ["Heron"], "offline": [],
        "process": {"skip_classify": True, "skip_regroup": True},
    }))
    page.route("**/api/pipeline/plan", answer("plan", {"run": {"photo_count": 2}, "time_hint": "About 20 seconds."}))
    page.route("**/api/jobs/pipeline", answer("job", {"job_id": "pipeline-1"}))
    page.goto(f"{live_server['url']}/website")

    button = page.get_by_role("button", name="Measure their best photos…")
    button.click()
    question = page.get_by_role("dialog", name="Measure 2 photos?")
    expect(question).to_contain_text("Species names, flags and edits stay as they are.")
    expect(question).to_contain_text("About 20 seconds.")
    expect(question).to_contain_text("1 species left out: Vireo has not located an animal")
    expect(question).to_contain_text("(Heron)")
    question.get_by_role("button", name="Cancel").click()
    expect(question).to_be_hidden()
    assert sent["contenders"]["species_preset"] and "library_source" in sent["contenders"]
    assert "job" not in sent

    button.click()
    question.get_by_role("button", name="Measure photos").click()
    expect(page.locator("#publishPreflight [role=status]")).to_contain_text("Measuring 2 photos.")
    expect(page.locator("#publishCheckJob")).to_have_attribute("href", "/jobs?job=pipeline-1")
    assert sent["job"] == {"skip_classify": True, "skip_regroup": True, "photo_ids": [5, 3],
                           "expected_run": {"photo_count": 2}}


def test_publish_site_defaults_and_preflight_summary(live_server, page):
    requests = []

    def preflight(route):
        body = json.loads(route.request.post_data or "{}")
        requests.append(body)
        include_highlights = body.get("include_highlights", False)
        route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps({
                "life_list_species": 2,
                "highlight_buckets": 2 if include_highlights else 0,
                "checklist_photos": 2,
                "gallery_photos": 5 if include_highlights else 0,
                "unidentified_photos": 1 if include_highlights else 0,
                "gps_count": 1,
                "image_count": 5 if include_highlights else 2,
                "data_file_count": 3,
                "page_count": 5 if include_highlights else 4,
            }),
        )

    page.route("**/api/jobs/publish-site/preflight", preflight)
    page.set_viewport_size({"width": 1600, "height": 900})
    page.goto(f"{live_server['url']}/highlights")
    # Activate the link itself, even when the tab strip is still resizing
    # and the close control briefly occupies the click target.
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.get_by_role("heading", name="Website", exact=True)).to_be_visible()
    # Website shares the Library sidebar but has no resize handle between columns.
    sidebar = page.locator("#library > aside").bounding_box()
    form = page.locator("#library > main").bounding_box()
    assert form["x"] >= sidebar["x"] + sidebar["width"]
    assert form["width"] > sidebar["width"]

    expect(page.locator("#publishLifeList")).to_be_checked()
    expect(page.locator("#publishPrepare")).to_be_checked()
    expect(page.locator("#publishSpeciesPreset")).to_have_value("life")
    expect(page.locator("#publishSpeciesCount")).to_have_value("1")
    # A gallery of the same photos would repeat the checklist.
    expect(page.locator("#publishHighlights")).not_to_be_checked()
    page.locator("#publishHighlights").check()
    expect(page.locator("#publishPreflight")).to_have_text(
        "Will publish 2 confirmed species · 2 gallery groups · "
        "1 unidentified photo · 2 checklist photos · 5 gallery photos · "
        "5 unique photos · 5 pages · 3 data files."
    )
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    assert requests[-1]["auto_prepare"] is True
    assert requests[-1]["species_preset"] == "life"
    assert requests[-1]["photos_per_species"] == requests[-1]["limit_per_bucket"] == 1
    assert requests[-1]["include_highlights"] is True
    assert requests[-1]["include_pages"] is True

    page.locator("#publishSeparate").check()
    page.locator("#publishGalleryCount").select_option("12")
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    assert requests[-1]["photos_per_species"] == 1
    assert requests[-1]["limit_per_bucket"] == 12
    page.locator("#publishSeparate").uncheck()
    expect(page.locator("#publishGalleryRow")).to_be_hidden()

    page.locator("#publishHighlights").uncheck()
    expect(page.locator("#publishPreflight")).to_have_text(
        "Will publish 2 confirmed species · 2 unique photos · 4 pages · 3 data files."
    )
    assert requests[-1]["include_highlights"] is False

    # Another photo selection sets one shared count for both pages.
    page.locator("#publishSpeciesPreset").select_option("highlights")
    expect(page.locator("#publishHighlights")).to_be_checked()
    expect(page.locator("#publishSpeciesCount")).to_have_value("5")
    # Publish stays disabled until the summary for this selection arrives.
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    expect(page.locator("#publishPreflight")).to_contain_text("2 gallery groups")
    assert requests[-1]["species_preset"] == "highlights"
    assert requests[-1]["photos_per_species"] == requests[-1]["limit_per_bucket"] == 5

    privacy = page.locator("#publishPrivacy")
    expect(privacy).to_contain_text("1 photo has GPS")
    expect(privacy).to_contain_text("GPS omitted")
    page.locator("#publishMap").check()
    expect(privacy).to_contain_text("rounded to 0.1°")
    expect(privacy).to_contain_text("Place keywords omitted")
    page.locator("#publishLocations").check()
    expect(privacy).to_contain_text("Includes place keywords")
    page.locator("#publishPages").uncheck()
    expect(privacy).to_contain_text("GPS omitted")
    expect(page.locator("#publishPreflight")).not_to_contain_text("pages")
    assert requests[-1]["include_pages"] is False


@pytest.mark.parametrize("toggled, summary", [
    (["#publishHighlights"], "Will publish"),
    (["#publishLifeList"], "Select the species checklist, photo gallery, or both."),
])
def test_changing_an_option_cancels_the_running_estimate(live_server, page, toggled, summary):
    held = []
    page.route("**/api/jobs/publish-site/preflight", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/jobs/publish-site/preflight"):
        page.goto(f"{live_server['url']}/website")
    with page.expect_event("requestfailed", lambda request: request.url.endswith("/publish-site/preflight")):
        # The box changes before the page's short wait to estimate again.
        page.evaluate("ids => ids.forEach(id => document.querySelector(id).click())", toggled)
    expect(page.locator("#publishPreflight")).to_contain_text(summary)
    assert len(held) == 1


def test_home_page_photos_come_from_a_chosen_collection(live_server, page, tmp_path):
    db = live_server["db"]
    _write_publish_sources(live_server, tmp_path)
    link_seeded_species(db)
    ids = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id")]
    with db.transaction():
        db.collections.add("Favorites", json.dumps([{"field": "photo_ids", "value": ids}]))
    page.goto(f"{live_server['url']}/website")
    summary = page.locator("#publishPreflight")
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    expect(summary).not_to_contain_text("Home page")
    picker = page.get_by_label("Home page photos")
    picker.select_option("Favorites")
    expect(summary).to_contain_text("from Favorites.")

    page.locator("#publishPrepare").uncheck()
    page.locator("#publishDest").fill(str(tmp_path / "site"))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()
    expect(page.locator("#publishDone")).to_be_visible(timeout=30_000)
    page.goto((tmp_path / "site" / "index.html").as_uri())
    expect(page.get_by_role("heading", name="Favorites")).to_be_visible()

    # The saved site remembers the collection, and says so once it is gone.
    with db.transaction():
        db.conn.execute("DELETE FROM collections WHERE name = 'Favorites'")
    page.goto(f"{live_server['url']}/website")
    page.locator("#siteProfiles").select_option(label=str(tmp_path / "site"))
    expect(summary).to_contain_text("The front page collection no longer exists")
    expect(picker.locator("option:checked")).to_have_text("Collection no longer available")
    expect(page.locator("#publishSubmitBtn")).to_be_disabled()
    picker.select_option("")
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()


def test_tab_accepts_only_the_empty_site_title(live_server, page):
    page.goto(f"{live_server['url']}/website")
    title = page.get_by_label("Site title")
    title.click()
    expect(page.locator("#publishTitleHint")).to_be_visible()
    title.press("Shift+Tab")
    expect(title).to_have_value("")
    title.press("Tab")
    expect(title).to_have_value("Wildlife Photos")
    expect(page.locator("#publishDest")).to_be_focused()
    title.fill("Backyard Birds")
    expect(page.locator("#publishTitleHint")).to_be_hidden()
    title.press("Tab")
    expect(title).to_have_value("Backyard Birds")
    expect(page.locator("#publishDest")).to_be_focused()


def test_publish_remembers_typed_and_picked_folders(live_server, page, tmp_path):
    site = tmp_path / "My website"
    site.mkdir()
    page.goto(f"{live_server['url']}/website")
    folder = page.locator("#publishDest")
    browse = page.get_by_role("button", name="Browse", exact=True)

    def saved(response):
        return response.url.endswith("/api/website/destination") and response.request.method == "PUT"

    folder.fill(str(tmp_path))
    with page.expect_response(saved):
        folder.press("Tab")
    page.reload()
    expect(folder).to_have_value(str(tmp_path))
    expect(page.locator("#publishPrivacy")).to_contain_text(str(tmp_path))
    expect(page.locator("#siteExportDest")).to_have_value("")

    browse.click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(tmp_path))
    page.locator("#folderBrowserList").get_by_text(site.name).click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(site))
    with page.expect_response(saved):
        page.locator("#folderBrowserSelectBtn").click()
    page.reload()
    expect(folder).to_have_value(str(site))

    native = str(tmp_path / "Another site")
    page.evaluate("""path => {
      window.pickDirectory = async (_, options) => {
        window.startPath = options.defaultPath;
        return [path];
      };
    }""", native)
    with page.expect_response(saved):
        browse.click()
    assert page.evaluate("window.startPath") == str(site)
    page.reload()
    expect(folder).to_have_value(native)


def test_publish_late_destination_does_not_undo_a_clear(live_server, page, tmp_path):
    pending = []
    page.route("**/api/website/destination", lambda route: pending.append(route), times=1)
    page.goto(f"{live_server['url']}/website")
    folder = page.locator("#publishDest")
    folder.fill(str(tmp_path))
    folder.clear()
    with page.expect_response("**/api/website/destination"):
        pending[0].fulfill(json={"workspace_id": 1, "destination": str(tmp_path)})
    expect(page.locator("#publishPrivacy")).to_contain_text("Choose a folder")
    expect(folder).to_have_value("")


def test_publish_site_requires_some_content(live_server, page):
    link_seeded_species(live_server["db"])
    page.goto(f"{live_server['url']}/website")
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()

    page.locator("#publishHighlights").check()
    page.locator("#publishLifeList").uncheck()
    expect(page.locator("#publishLocations")).to_be_disabled()
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishHighlights").uncheck()

    expect(page.locator("#publishPreflight")).to_have_text(
        "Select the species checklist, photo gallery, or both."
    )
    expect(page.locator("#publishSubmitBtn")).to_be_disabled()


def test_publish_shows_job_error_without_result(live_server, page, tmp_path, monkeypatch):
    import site_publish

    def fail_publish(**kwargs):
        raise OSError("No space left on device")

    monkeypatch.setattr(site_publish, "publish_site", fail_publish)
    link_seeded_species(live_server["db"])
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishPrepare").uncheck()
    page.locator("#publishDest").fill(str(tmp_path / "site"))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()

    expect(page.locator("#publishStatus")).to_have_text("Publishing failed: No space left on device")
    expect(page.locator("#publishDone")).to_be_hidden()


def _write_publish_sources(live_server, tmp_path):
    db = live_server["db"]
    paths = {}
    for folder_id in live_server["data"]["folders"]:
        source = tmp_path / str(folder_id)
        source.mkdir()
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(source), folder_id))
        for row in db.conn.execute("SELECT filename FROM photos WHERE folder_id=?", (folder_id,)):
            paths[row["filename"]] = source / row["filename"]
            Image.effect_noise((300, 200), 40).convert("RGB").save(paths[row["filename"]])
    db.conn.commit()
    return paths


def test_publish_reports_skipped_photos_and_keeps_previous_site(live_server, page, tmp_path):
    sources = _write_publish_sources(live_server, tmp_path)
    link_seeded_species(live_server["db"])
    sources["hawk1.jpg"].unlink()
    destination = tmp_path / "site"
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishPrepare").uncheck()
    page.locator("#publishDest").fill(str(destination))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()
    status = page.locator("#publishStatus")
    expect(status).to_contain_text("Published 1 of 2 photos")
    expect(status).to_contain_text("hawk1.jpg: source file missing")
    expect(page.locator("#publishDone")).to_be_visible()
    previous = (destination / "index.html").read_bytes()

    sources["robin1.jpg"].unlink()
    page.locator("#publishSubmitBtn").click()
    expect(status).to_contain_text("Published 0 of 2 photos. The folder was left unchanged.")
    expect(page.locator("#publishDone")).to_be_hidden()
    status.locator("summary").click()
    expect(status).to_contain_text("robin1.jpg: source file missing")
    assert (destination / "index.html").read_bytes() == previous


def test_publish_without_automatic_edits_still_lists_labels_to_check(live_server, page, tmp_path):
    _write_publish_sources(live_server, tmp_path)
    db = live_server["db"]
    link_seeded_species(db)
    hawk = db.conn.execute("SELECT id FROM photos WHERE filename='hawk1.jpg'").fetchone()[0]
    db.conn.execute("DELETE FROM predictions WHERE detection_id IN (SELECT id FROM detections WHERE photo_id=?)", (hawk,))
    db.conn.execute("DELETE FROM detections WHERE photo_id=?", (hawk,))
    [region] = db.detections.save(hawk, [{"box": {"x": .3, "y": .3, "w": .3, "h": .3}, "confidence": .9,
                                          "category": "animal"}], "megadetector-v6")
    for model in ("one", "two"):
        db.predictions.add(region, "Mallard", .95, model)
    db.commit()
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishPrepare").uncheck()
    page.locator("#publishDest").fill(str(tmp_path / "site"))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()
    status = page.locator("#publishStatus")
    expect(status).to_contain_text("Review 1 issue below.", timeout=20_000)
    expect(status.locator("summary")).to_have_text("Labels to check, published as they are (1)")


def test_publish_website_end_to_end(live_server, page, tmp_path):
    """Publish for real, follow the job on the page, then open the site."""
    _write_publish_sources(live_server, tmp_path)
    link_seeded_species(live_server["db"])
    opened = []

    def site_action(route):
        opened.append(json.loads(route.request.post_data or "{}"))
        route.fulfill(status=200, content_type="application/json",
                      body=json.dumps({"ok": True, "path": "index.html"}))

    # Opening a browser or Finder is the OS's job; record the request instead.
    page.route("**/published-site", site_action)
    destination = tmp_path / "site"
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishTitle").fill("Test Birds")
    page.locator("#publishDest").fill(str(destination))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()

    expect(page.locator("#publishStatus")).to_contain_text("Published", timeout=60_000)
    expect(page.locator("#publishStatus")).to_contain_text(str(destination / "index.html"))
    expect(page.locator("#publishStatus")).to_contain_text("candidates checked")
    expect(page.locator("#publishDone")).to_be_visible()
    # Publishing again replaces the site with the same two chosen photos.
    with page.expect_response("**/api/jobs/publish-site"):
        page.locator("#publishSubmitBtn").click()
    expect(page.locator("#publishStatus")).to_contain_text("Published 2 photos", timeout=60_000)
    expect(page.locator("#publishDone")).to_be_visible()
    with page.expect_request("**/published-site"):
        page.get_by_role("button", name="Open website").click()
    with page.expect_request("**/published-site"):
        page.get_by_role("button", name="Show folder").click()
    assert [body.get("action") for body in opened] == ["open", "reveal"]
    assert (destination / "index.html").is_file()

    # The published site itself: opened from disk, its Life List links work.
    page.goto((destination / "index.html").as_uri())
    expect(page).to_have_title("Test Birds")
    page.get_by_role("link", name="Life List").first.click()
    card = page.locator("a.card").first
    expect(card).to_be_visible()
    card.click()
    expect(page.locator("h1")).to_be_visible()
    assert page.url.startswith((destination / "species").as_uri())


def test_published_field_guide_from_disk(live_server, page, tmp_path):
    db = live_server["db"]
    _write_publish_sources(live_server, tmp_path)
    parent = None
    for rank, name, common in [
        ("class", "Aves", "Birds"), ("order", "Accipitriformes", "Hawks and Allies"),
        ("family", "Accipitridae", "Hawks"), ("genus", "Buteo", None),
        ("species", "Buteo jamaicensis", "Red-tailed Hawk"),
    ]:
        parent = db.conn.execute(
            "INSERT INTO taxa (rank, name, common_name, parent_id) VALUES (?, ?, ?, ?)",
            (rank, name, common, parent),
        ).lastrowid
    db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name='Red-tailed Hawk'", (parent,))
    db.conn.execute("UPDATE photos SET latitude=10, longitude=20")
    db.conn.commit()
    destination = tmp_path / "guide"
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishDest").fill(str(destination))
    expect(page.locator("#publishMap")).not_to_be_checked()
    page.locator("#publishMap").check()
    expect(page.locator("#publishPreflight")).to_contain_text("mapped photo")
    cover = page.locator("#publishCover")
    choice = cover.locator("option").filter(has_text="Red-tailed Hawk").first.get_attribute("value")
    cover.select_option(choice)
    family_home = page.get_by_label("Open on family covers")
    family_home.check()
    expect(cover).to_be_disabled()
    family_home.uncheck()
    expect(page.locator("#publishCoverPreview")).to_be_visible()
    page.locator("#publishSubmitBtn").click()
    expect(page.locator("#publishStatus")).to_contain_text("Published", timeout=60_000)
    page.goto((destination / "index.html").as_uri())
    expect(page.locator(".hero img")).to_have_attribute("alt", "Red-tailed Hawk")
    page.locator(".section-card").filter(has_text="Birds").click()
    expect(page.locator("h1")).to_have_text("Birds")
    page.locator(".site-nav").get_by_text("Families").click()
    page.locator("#find").fill("Accipitridae")
    page.locator(".card").filter(has_text="Hawks").click()
    expect(page.locator("article .genus h3")).to_contain_text("Buteo")
    expect(page.locator("article .genus .count")).to_have_text("1 species")
    page.locator("article .tile").filter(has_text="Red-tailed Hawk").click()
    page.locator("dialog .species-link").click()
    # The species page opens its own viewer once its script has run. Escape
    # pressed before that closes nothing.
    expect(page.locator(".viewer-caption")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator("dialog.viewer")).to_be_hidden()
    expect(page.locator(".portfolio img").first).to_be_visible()
    page.locator(".crumbs").get_by_text("Birds").click()
    expect(page.locator("h1")).to_have_text("Birds")
    page.locator(".card:visible").filter(has_text="Hawks and Allies").click()
    page.locator(".card:visible").filter(has_text="Hawks").click()
    expect(page.locator("article h2")).to_contain_text("Hawks")
    expect(page.locator("article .tile")).to_contain_text("Red-tailed Hawk")
    page.locator("article h3 a").click()
    expect(page.locator("h1")).to_have_text("Buteo")
    page.locator(".card:visible").filter(has_text="Red-tailed Hawk").click()
    expect(page.locator("h1")).to_have_text("Red-tailed Hawk")
    page.locator(".site-nav").get_by_text("Life List").click()
    page.locator("#find").fill("Buteo")
    expect(page.locator(".card:visible")).to_have_count(1)
    page.locator("#find").fill("")
    for key in ("name", "number", "taxonomy"):
        page.locator("#sort").select_option(key)
        expect(page.locator(".card").first).to_be_visible()
    page.locator(".site-nav").get_by_text("Map").click()
    page.get_by_role("button", name="Zoom in").click()
    assert page.locator(".viewport").evaluate("el => el.scrollWidth > el.clientWidth")
    page.get_by_role("button", name="Zoom out").click()
    page.locator(".pin").first.click()
    expect(page.locator(".place:visible")).to_have_count(1)


def test_publish_site_offers_folder_browser(live_server, page):
    """Publish destination remains browsable outside the native webview."""
    page.goto(f"{live_server['url']}/website")

    page.get_by_role("button", name="Browse", exact=True).click()
    expect(page.locator("#folderBrowser")).to_have_class(
        "folder-browser-overlay open"
    )
    expect(page.locator("#folderBrowserTitle")).to_have_text(
        "Select Website Publish Folder"
    )

    page.keyboard.press("Escape")
    expect(page.locator("#folderBrowser")).not_to_have_class(
        "folder-browser-overlay open"
    )


def test_chosen_photos_publish_when_automatic_edits_cannot_measure_them(live_server, page, tmp_path, monkeypatch):
    import publication

    _write_publish_sources(live_server, tmp_path)
    link_seeded_species(live_server["db"])
    monkeypatch.setattr(publication.detection_store, "get_detections_for_photos", lambda *args: {})
    monkeypatch.setattr(publication.detection_store, "get_detections", lambda *args, **kwargs: [])
    monkeypatch.setattr(publication.detector, "MEGADETECTOR_ONNX_PATH", __file__)
    monkeypatch.setattr(publication.detector, "preview_animals", lambda *args: [])
    monkeypatch.setattr(publication.detector, "retry_preview_animals", lambda *args, **kwargs: [])
    destination = tmp_path / "site"
    page.goto(f"{live_server['url']}/website")
    page.locator("#publishDest").fill(str(destination))
    page.locator("#publishSubmitBtn").click()
    status = page.locator("#publishStatus")
    expect(status).to_contain_text("Measured 0 of 2 on a second look")
    expect(status).to_contain_text("Could not locate the animal reliably (2)")
    # Automatic edits never decide which chosen photos reach the site.
    expect(status).to_contain_text("Published 2 photos")
    expect(status).to_contain_text("0 automatic edits")
    assert (destination / "index.html").is_file()


def test_published_family_viewer_from_disk(page, tmp_path):
    from site_render import build_pages

    family = {"id": 3, "name": "Hirundinidae", "common_name": "Swallows and Martins"}
    entries = []
    for name, genus, ids in [
        ("Barn Swallow", "Hirundo", [1]),
        ("Gray-breasted Martin", "Progne", [2, 3]),
        ("Tree Swallow", "Tachycineta", [4]),
    ]:
        photos = []
        for pid in ids:
            path = tmp_path / f"{pid}.jpg"
            Image.new("RGB", (800, 600), color="green").save(path)
            photos.append({"id": pid, "image": path.name})
        entries.append({
            "species": name, "photos": photos,
            "lineage": {"family": family, "genus": {"id": ids[0] + 10, "name": genus}},
        })
    for file in build_pages({"species": entries}, {}):
        target = tmp_path / file.path
        target.parent.mkdir(exist_ok=True)
        target.write_text(file.content, encoding="utf-8")

    page.goto((tmp_path / "families.html").as_uri())
    page.get_by_text("Swallows and Martins").click()
    page.get_by_text("Barn Swallow").click()
    expect(page.locator(".picture img")).to_have_attribute("alt", "Barn Swallow")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".picture img")).to_have_attribute("src", "../2.jpg")
    page.keyboard.press("ArrowLeft")
    page.locator("dialog .species-link").click()
    expect(page.locator(".site-footer a")).to_have_attribute("href", "https://vireo.photo/")
    viewer = page.get_by_role("dialog")
    page.keyboard.press("ArrowRight")
    expect(viewer.locator("img")).to_have_attribute("alt", "Gray-breasted Martin")
    expect(viewer.locator("img")).to_have_attribute("src", "../2.jpg")
    viewer.get_by_role("button", name="Photo link").click()
    expect(viewer.get_by_role("textbox")).to_have_value("species/gray-breasted-martin.html#photo-2")
    page.keyboard.press("Escape")
    page.keyboard.press("f")
    page.wait_for_function("!!document.fullscreenElement")
    page.keyboard.press("ArrowRight")
    expect(viewer.locator("img")).to_have_attribute("src", "../3.jpg")
    viewer.get_by_role("button", name="Next photo").click()
    expect(viewer.locator("img")).to_have_attribute("alt", "Tree Swallow")
    expect(viewer.locator(".next")).to_be_disabled()
    assert viewer.evaluate("dialog => dialog.contains(document.fullscreenElement)")
    assert viewer.locator("img").evaluate("img => img.clientHeight === innerHeight")
    page.keyboard.press("ArrowLeft")
    page.keyboard.press("f")
    page.wait_for_function("!document.fullscreenElement")
    page.keyboard.press("Escape")
    expect(viewer).not_to_be_visible()
    page.keyboard.press("f")
    page.wait_for_function("!!document.fullscreenElement")
    expect(viewer.locator("img")).to_have_attribute("alt", "Barn Swallow")
    viewer.get_by_role("button", name="Close").click()
    page.wait_for_function("!document.fullscreenElement")
    page.locator(".tile").click()
    page.wait_for_function("!!document.fullscreenElement")
    expect(viewer.locator("img")).to_be_visible()

    # A host can block native fullscreen. The viewer still fills the available
    # space, and Escape returns to the caption, then the original page.
    page.goto((tmp_path / "species/gray-breasted-martin.html").as_uri())
    page.evaluate("() => { Element.prototype.requestFullscreen = async () => { throw new Error('blocked'); }; }")
    page.locator(".tile").last.focus()
    page.keyboard.press("f")
    expect(viewer.locator("img")).to_have_attribute("src", "../3.jpg")
    expect(viewer.get_by_role("button", name="Exit full screen")).to_be_visible()
    assert viewer.locator("img").evaluate("img => img.clientHeight === innerHeight")
    page.keyboard.press("Escape")
    expect(viewer.get_by_role("button", name="Full screen", exact=True)).to_be_visible()
    page.keyboard.press("Escape")
    expect(viewer).not_to_be_visible()


def test_photo_links_follow_the_photo_across_species_and_republishing(page, tmp_path):
    from site_render import build_pages

    base = "https://photos.example.test/field-guide/"
    family = {"family": {"id": 1, "name": "Hirundinidae"}}
    for pid in [11, 22, 33, 44]:
        Image.new("RGB", (800, 600), color="green").save(tmp_path / f"{pid}.jpg")

    def photo(pid):
        return {"id": pid, "image": f"{pid}.jpg"}

    def publish(ids):
        life = {"species": [
            {"species": "Barn Swallow", "photos": [photo(11)], "lineage": family},
            {"species": "Tree Swallow", "photos": [photo(pid) for pid in ids], "lineage": family},
        ]}
        highlights = {"unidentified": {"photos": [photo(44)]}}
        for file in build_pages(life, highlights, points={33: (10, 20)}):
            target = tmp_path / file.path
            target.parent.mkdir(exist_ok=True)
            target.write_text(file.content, encoding="utf-8")

    publish([22, 33])
    page.route(base + "**", lambda route: route.fulfill(
        path=tmp_path / route.request.url.removeprefix(base).split("?")[0]
    ))
    page.add_init_script("""Object.defineProperty(navigator, 'clipboard', {
      value: {writeText: async link => { window.copiedLink = link; }}
    })""")
    page.goto(base + "species/barn-swallow.html?preview=1")
    page.keyboard.press("ArrowRight")
    page.keyboard.press("ArrowRight")
    viewer = page.get_by_role("dialog")
    copy = viewer.get_by_role("button", name="Copy link")
    copy.click()
    expect(viewer.get_by_role("status")).to_have_text("Link copied")
    link = page.evaluate("window.copiedLink")
    assert link == base + "species/tree-swallow.html#photo-33"
    assert page.url.endswith("barn-swallow.html?preview=1#photo-33")
    page.reload()
    expect(viewer.locator("img")).to_have_attribute("src", "../33.jpg")

    publish([33, 22])
    page.goto(link)
    expect(viewer.locator("img")).to_have_attribute("src", "../33.jpg")
    page.keyboard.press("ArrowRight")
    expect(page).to_have_url(base + "species/tree-swallow.html#photo-22")
    page.keyboard.press("Escape")
    expect(page).to_have_url(base + "species/tree-swallow.html")

    page.goto(base + "map.html")
    page.locator(".pin").click()
    page.locator(".tile").click()
    copy.click()
    assert page.evaluate("window.copiedLink") == link
    page.keyboard.press("Escape")
    expect(page).to_have_url(base + "map.html#place-1")

    page.goto(base + "highlights.html")
    page.evaluate("() => { navigator.clipboard.writeText = async () => { throw new Error('denied'); }; }")
    page.locator(".tile").click()
    copy.click()
    unknown = base + "highlights.html#photo-44"
    expect(viewer.get_by_role("textbox")).to_have_value(unknown)
    page.reload()
    expect(viewer.locator("img")).to_have_attribute("src", "44.jpg")

    page.goto(base + "species/tree-swallow.html#photo-999")
    expect(viewer).not_to_be_visible()
    expect(page.get_by_text("This photo is no longer available here.")).to_be_visible()

    # Without the viewer script the same shared link opens the CSS overlay.
    page.route(base + "assets/viewer.js", lambda route: route.abort())
    page.goto(link)
    page.reload()  # Changing only the fragment keeps the existing script running.
    expect(page.locator(".lightbox:visible img")).to_have_attribute("src", "../33.jpg")


def test_reopen_site_from_a_different_browse_view(live_server, page, tmp_path):
    _write_publish_sources(live_server, tmp_path)
    db = live_server["db"]
    link_seeded_species(db)
    db.conn.execute("UPDATE photos SET timestamp='2021-02-01' WHERE id=1")
    db.commit()
    site = str(tmp_path / "published")
    page.goto(live_server["url"] + "/website")
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")
    page.locator("#publishTitle").fill("My field guide")
    page.locator("#publishLocations").check()
    page.locator("#publishDest").fill(site)
    page.locator("#publishSubmitBtn").click()
    expect(page.locator("#publishStatus")).to_contain_text("Published", timeout=60000)
    page.goto(live_server["url"] + "/library?source=library")
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.locator('#viewAxes button[data-row="2021-02-01"]').click(timeout=5000)
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")
    expect(page.locator("#publishDest")).to_have_value("")
    page.locator("#siteProfiles").select_option(label=site)
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")
    expect(page.locator("#publishDest")).to_have_value(site)
    expect(page.locator("#publishTitle")).to_have_value("My field guide")
    expect(page.locator("#publishLocations")).to_be_checked()
    page.locator("#siteProfiles").select_option(value="")
    expect(page.locator("#publishDest")).to_have_value("")
    expect(page.locator("#publishLocations")).not_to_be_checked()
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")


def test_site_after_narrowing_a_saved_view(live_server, page, tmp_path):
    _write_publish_sources(live_server, tmp_path)
    link_seeded_species(live_server["db"])
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Public")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Public")
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")
    site = str(tmp_path / "published")
    page.locator("#publishPrepare").uncheck()
    page.locator("#publishDest").fill(site)
    page.locator("#publishSubmitBtn").click()
    expect(page.locator("#publishStatus")).to_contain_text("Published", timeout=20000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Public")
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    page.locator("#saveView").click()
    with page.expect_response(lambda r: r.url.endswith("/api/library/views") and r.request.method == "POST") as update:
        page.get_by_text("Update Public").click()
    assert update.value.ok
    expect(page.locator("#dialogBody")).not_to_be_visible()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Public")
    expect(page.locator(".lv-card")).to_have_count(1)
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")
    page.locator("#siteProfiles").select_option(label=site)
    expect(page.locator("#siteScope")).to_contain_text("Saved site")
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")


def test_website_sidebar_filters_the_site_without_changing_browse(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2021-02-01' WHERE id=1")
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("All sightings")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All sightings")
    page.get_by_test_id("nav-website").click()
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")
    page.locator("#savedViews").get_by_text("All sightings").click()
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.locator('#viewAxes button[data-row="2021-02-01"]').click()
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Modified")
    with page.expect_request("**/api/jobs/export-site/preflight") as preview:
        page.locator("#exportView").click()
    source = preview.value.post_data_json["library_source"]
    assert source["saved_id"] and source["view"]["choices"]["dates"]["id"] == "2021-02-01"
    page.locator("#siteExportModal").get_by_text("Cancel", exact=True).click()
    page.locator("#refinements button").first.click()
    expect(page.locator("#siteScope")).to_contain_text("5 source photos")
    page.locator('#viewAxes button[data-row="2021-02-01"]').click()
    expect(page.locator("#siteScope")).to_contain_text("1 source photo")
    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All sightings")


def test_family_home_search_and_continuous_viewer_from_disk(page, tmp_path):
    from site_render import FamilyGuide, FrontPage, build_pages

    family = {"id": 1, "name": "Ramphastidae", "common_name": "Toucans"}
    egret = {"id": 2, "name": "Ardeidae", "common_name": "Herons"}
    entries = []
    for name, group, genus, ids in [
        ("Keel-billed Toucan", family, "Ramphastos", [1, 2]),
        ("Toco Toucan", family, "Ramphastos", [3]),
        ("Snowy Egret", egret, "Egretta", [4]),
    ]:
        photos = []
        for pid in ids:
            image = tmp_path / f"{pid}.jpg"
            Image.new("RGB", (300, 200), color="blue").save(image)
            photos.append({"id": pid, "image": image.name})
        entries.append({
            "species": name, "photos": photos,
            "lineage": {"family": group, "genus": {"id": group["id"] + 10, "name": genus}},
        })
    files = build_pages(
        {"species": entries}, {}, family_guide=FamilyGuide(home=True, order=("Ramphastidae",)),
        front_page=FrontPage("Favorites", (4, 2)),
    )
    for file in files:
        target = tmp_path / file.path
        target.parent.mkdir(exist_ok=True)
        target.write_text(file.content, encoding="utf-8")

    page.goto((tmp_path / "index.html").as_uri())
    expect(page.locator(".card .common")).to_have_text(["Toucans", "Herons"])
    page.locator("#sort").select_option("name")
    expect(page.locator(".card .common")).to_have_text(["Herons", "Toucans"])
    page.locator("#find").fill("Keel billed")
    expect(page.locator(".card")).to_have_count(1)
    page.locator("#split").click()
    expect(page.locator("#find")).to_have_value("Keel billed")
    expect(page.locator("article .genus")).to_have_count(1)
    expect(page.locator("article .tile")).to_have_count(2)
    page.locator("article .tile").first.click()
    expect(page.locator(".position")).to_have_text("1 of 3")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".picture img")).to_have_attribute("src", "../2.jpg")
    page.go_back()
    expect(page.get_by_role("dialog")).not_to_be_visible()
    expect(page.locator("#find")).to_have_value("Keel billed")
    page.locator("#clear").click()
    page.locator("#sort").select_option("guide")
    page.locator("#start").click()
    expect(page.locator(".position")).to_have_text("3 of 4")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".species-link")).to_have_text("Snowy Egret")
    expect(page.locator(".next")).to_be_disabled()
    page.keyboard.press("Escape")
    page.get_by_role("link", name="Favorites").click()
    page.locator("#featured .tile").first.click()
    page.reload()
    expect(page.locator(".position")).to_have_text("1 of 2")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".picture img")).to_have_attribute("src", "2.jpg")
    page.keyboard.press("Escape")
    expect(page.get_by_role("dialog")).not_to_be_visible()
    page.locator("#find").fill("missing")
    expect(page.locator(".empty")).to_be_visible()
    expect(page.locator("#split")).to_be_disabled()


def test_queue_website_waits_for_inspection_before_library_review(live_server, page, tmp_path):
    import threading

    from testing.waits import synchronization_timeout

    _write_publish_sources(live_server, tmp_path)
    db = live_server["db"]
    link_seeded_species(db)
    runner = live_server["app"]._job_runner
    release = threading.Event()

    def work(job):
        assert release.wait(synchronization_timeout(60))
        return {"ok": True}

    parent = runner.start("scan", work, workspace_id=db.catalog_key)
    destination = tmp_path / "site"
    try:
        page.goto(live_server["url"] + "/website")
        page.locator("#publishDest").fill(str(destination))
        page.locator("#publishAfter").select_option(parent)
        page.locator("#publishReview").check()
        page.get_by_role("button", name="Queue website export").click()
        page.get_by_role("link", name="Open queue").click(timeout=10000)
        expect(page.locator("#queueHeader")).to_have_text("Queue (2)")
        page.get_by_role("button", name="When to start").click()
        page.locator("#jobTimingChoice").select_option("hold")
        page.locator("#jobTiming").get_by_role("button", name="Save").click()
        expect(page.locator("#queueList")).to_contain_text("On hold")
        release.set()
        assert not destination.exists()
        page.get_by_role("button", name="When to start").click()
        page.locator("#jobTimingChoice").select_option("")
        page.locator("#jobTiming").get_by_role("button", name="Save").click()
        expect(page.get_by_role("button", name="Open website")).to_be_visible(timeout=60000)
        assert (destination / "index.html").is_file()
        assert not any(job["type"] == "representatives" for job in runner.list_jobs())
        page.get_by_role("button", name="Remove review").click()
        expect(page.locator("#queueList")).to_contain_text("Nothing queued.")
    finally:
        release.set()
