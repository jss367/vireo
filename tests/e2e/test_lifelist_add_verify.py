"""E2E verification for the top-highlight surfaces (lightbox + browse menu).

Seed (from conftest.seed_e2e_data): photos[0]=hawk1 tagged "Red-tailed Hawk",
photos[3]=robin1 tagged "American Robin"; the other three carry predictions but
no accepted species keyword, so they are the zero-species cases.
"""
import json
import re

import pytest
from playwright.sync_api import expect
from services import keyword_tagging, photo_ingest

from e2e.in_page_dialogs import ACCEPT, INPUT
from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Life List page's modules as ``pageModules.<file>`` and its state as
    ``lifeListState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "life-list", "lifeListState")


def _seed_large_hawk_life_list(live_server, count=101):
    db = live_server["db"]
    folder_id = live_server["data"]["folders"][0]
    keyword_id = db.keywords.add("Red-tailed Hawk", is_species=True)
    db.commit()
    for i in range(count):
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename=f"hawk-extra-{i}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=100.0 + i,
            timestamp=f"2024-03-10T09:{i // 60:02d}:{i % 60:02d}",
        )
        keyword_tagging.tag_photo(db, photo_id, keyword_id)
        db.commit()


def test_browse_menu_makes_top_highlight(live_server, page):
    url = live_server["url"]
    hawk = live_server["data"]["photos"][0]
    page.goto(f"{url}/browse")

    card = page.locator(f'.grid-card[data-id="{hawk}"]')
    card.wait_for(state="visible")
    card.click(button="right")

    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    item = menu.locator(".vireo-ctx-item", has_text="Make best of all time — Red-tailed Hawk")
    expect(item).to_be_visible()

    # The menu handler is fire-and-forget (safeFetch(...).then(...)); wait for
    # the POST to settle before reading state, or the /api/photos read races
    # the write and intermittently sees is_current_photo: false.
    with page.expect_response(
        lambda r: "/api/photo-preferences" in r.url and r.status == 200
    ):
        item.click()

    # End-to-end: the click hit the real API and made THIS photo the top highlight.
    life_list = page.evaluate(
        """async (pid) => {
            const r = await fetch('/api/photos/' + pid);
            const d = await r.json();
            return d.life_list;
        }""",
        hawk,
    )
    assert life_list == [{
        "species": "Red-tailed Hawk",
        "is_current_photo": True,
        "is_species_representative": True,
    }], life_list

    expect(card.locator(".representative-badge")).to_have_text("Best of all time")
    card.click(button="right")
    item = page.locator(".vireo-ctx-menu .vireo-ctx-item", has_text="Make best of all time — Red-tailed Hawk")
    # The displayed leader can still be tied with another year.
    expect(item).to_be_visible()


def test_browse_menu_hidden_for_photo_without_species(live_server, page):
    url = live_server["url"]
    no_species = live_server["data"]["photos"][1]  # hawk2 — no accepted keyword
    page.goto(f"{url}/browse")

    card = page.locator(f'.grid-card[data-id="{no_species}"]')
    card.wait_for(state="visible")
    card.click(button="right")

    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    expect(menu.locator(".vireo-ctx-item", has_text="Make best of")).to_have_count(0)


def test_browse_menu_hidden_for_rejected_photo(live_server, page):
    """A species-tagged photo that has been rejected must not surface a
    "Make best of all time" menu item — the server backstop
    (_photo_can_be_life_list_preference) rejects flag='rejected', so offering
    it in the menu would only ever produce an error toast."""
    url = live_server["url"]
    hawk = live_server["data"]["photos"][0]
    page.goto(f"{url}/browse")

    # Flag the species-tagged hawk photo as rejected via the same API the
    # browse UI uses, then reload so the local `photos` array reflects it.
    page.evaluate(
        """async (pid) => {
            await fetch('/api/batch/flag', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ photo_ids: [pid], flag: 'rejected' }),
            });
        }""",
        hawk,
    )
    page.reload()

    card = page.locator(f'.grid-card[data-id="{hawk}"]')
    card.wait_for(state="visible")
    card.click(button="right")

    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    expect(menu.locator(".vireo-ctx-item", has_text="Make best of")).to_have_count(0)


def test_browse_menu_hides_top_highlight_for_multi_select(live_server, page):
    url = live_server["url"]
    hawk = live_server["data"]["photos"][0]
    other = live_server["data"]["photos"][1]
    page.goto(f"{url}/browse")

    hawk_card = page.locator(f'.grid-card[data-id="{hawk}"]')
    hawk_card.wait_for(state="visible")
    hawk_card.click(modifiers=["Meta"])
    page.locator(f'.grid-card[data-id="{other}"]').click(modifiers=["Meta"])
    assert page.evaluate("pageModules.selectionState.selection.batchIds.size") == 2

    hawk_card.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    item = menu.locator(".vireo-ctx-item", has_text="Make best of")
    expect(item).to_have_count(0)


def test_lightbox_panel_add_and_flip_to_selected(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/life-list?classic=1")

    card = page.locator(".species-card").first
    card.wait_for(state="visible")
    card.click()

    panel = page.locator("#lifeListLightboxPanel")
    expect(panel).to_be_visible()
    add_btn = panel.locator("button", has_text="Make best of all time")
    expect(add_btn).to_be_visible()
    add_btn.click()

    selected = panel.locator("button.primary")
    expect(selected).to_have_text("Best of all time")
    assert re.search(r"\bprimary\b", selected.get_attribute("class") or "")


def test_lightbox_panel_hides_after_current_photo_rejected(live_server, page):
    """When the currently-open photo is rejected via lightbox flag controls,
    _photo_can_be_life_list_preference stops accepting it on the server. The
    panel must refresh so "Make best of all time" stops offering clicks that would
    be guaranteed 4xxs."""
    url = live_server["url"]
    page.goto(f"{url}/life-list?classic=1")

    card = page.locator(".species-card").first
    card.wait_for(state="visible")
    card.click()

    panel = page.locator("#lifeListLightboxPanel")
    expect(panel).to_be_visible()
    expect(panel.locator("button", has_text="Make best of all time")).to_be_visible()

    # Reject via the same code path the lightbox flag chips call.
    page.evaluate("() => _lbApplyFlag(vireoLightboxSession.requestedPhotoId(), 'rejected')")

    # After the flag write settles and the listener refetches, the panel
    # should hide (backend returns empty life_list for rejected photos).
    expect(panel).to_be_hidden()


def test_life_list_pick_badge_and_live_promotion(live_server, page):
    db = live_server["db"]
    hawk1, hawk2 = live_server["data"]["photos"][:2]
    hawk_keyword = db.conn.execute(
        "SELECT id FROM keywords WHERE name = 'Red-tailed Hawk'"
    ).fetchone()["id"]
    keyword_tagging.tag_photo(db, hawk2, hawk_keyword)
    db.commit()
    db.conn.execute(
        "UPDATE photos SET quality_score = CASE id WHEN ? THEN 0.9 ELSE 0.1 END "
        "WHERE id IN (?, ?)",
        (hawk1, hawk1, hawk2),
    )
    db.conn.commit()

    page.goto(f"{live_server['url']}/life-list?classic=1")
    card = page.locator('.species-card[data-species="Red-tailed Hawk"]')
    expect(card.locator("img")).to_have_attribute("data-photo-id", str(hawk1))
    expect(card.locator(".lifelist-pick-badge")).to_have_count(0)

    # Open the lower-scored second photo and use the real P shortcut. Once the
    # persisted flag event fires, Life List refetches its authoritative order.
    page.evaluate(
        """(pid) => {
          const entry = lifeListState.currentData.species.find(e => e.species === 'Red-tailed Hawk');
          const photo = entry.photos.find(p => p.id === pid);
          lifeListState.lifeListLightboxSpecies = entry.species;
          openLightbox(photo.id, photo.filename, entry.photos);
        }""",
        hawk2,
    )
    page.wait_for_function("(pid) => vireoLightboxSession.requestedPhotoId() === pid", arg=hawk2)
    with page.expect_response(
        lambda response: f"/api/photos/{hawk2}/flag" in response.url
        and response.status == 200
    ):
        page.keyboard.press("p")

    expect(card.locator("img")).to_have_attribute("data-photo-id", str(hawk2))
    expect(card.locator(".lifelist-pick-badge")).to_have_text("Pick")


def test_default_sort_and_numbering_preferences_persist(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/life-list?classic=1")
    page.locator(".species-card").first.wait_for(state="visible")

    expect(page.locator("#sortSelect")).to_have_value("alpha")
    expect(page.locator(".species-name").first).to_have_text("American Robin")

    # Fixed numbering preserves the chronological lifer number even though
    # alphabetical order puts the newer robin first.
    expect(page.locator(".lifer-number").first).to_have_text("#2")
    page.locator("#renumberView").check()
    expect(page.locator(".lifer-number").first).to_have_text("#1")
    page.locator("#sortSelect").select_option("life-order")
    expect(page.locator(".species-name").first).to_have_text("Red-tailed Hawk")

    page.reload()
    page.locator(".species-card").first.wait_for(state="visible")
    expect(page.locator("#sortSelect")).to_have_value("life-order")
    expect(page.locator("#renumberView")).to_be_checked()
    expect(page.locator(".species-name").first).to_have_text("Red-tailed Hawk")
    expect(page.locator(".lifer-number").first).to_have_text("#1")


def test_alphabetical_sort_ignores_leading_okina(live_server, page):
    db = live_server["db"]
    folder_id = live_server["data"]["folders"][0]

    for i, species in enumerate(("Hutton's vireo", "\u02bbapapane", "Java sparrow")):
        keyword_id = db.keywords.add(species, is_species=True)
        db.commit()
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename=f"okina-sort-{i}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=200.0 + i,
            timestamp=f"2024-07-{i + 1:02d}T09:00:00",
        )
        keyword_tagging.tag_photo(db, photo_id, keyword_id)
        db.commit()

    page.goto(f"{live_server['url']}/life-list?classic=1")
    page.locator(".species-card").first.wait_for(state="visible")
    page.locator("#sortSelect").select_option("alpha")

    expect(page.locator(".species-name")).to_have_text([
        "American Robin",
        "\u02bbApapane",
        "Hutton's vireo",
        "Java Sparrow",
        "Red-tailed Hawk",
    ])


def test_taxonomic_group_and_identification_level_filters(live_server, page):
    db = live_server["db"]
    folder_id = live_server["data"]["folders"][0]

    aves = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Aves", "Birds", "class"),
    ).lastrowid
    mammalia = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Mammalia", "Mammals", "class"),
    ).lastrowid
    hawk_taxon = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank, parent_id) "
        "VALUES (?, ?, ?, ?)",
        ("Buteo jamaicensis", "Red-tailed Hawk", "species", aves),
    ).lastrowid
    accipiter_taxon = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank, parent_id) "
        "VALUES (?, ?, ?, ?)",
        ("Accipiter", None, "genus", aves),
    ).lastrowid
    fox_taxon = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank, parent_id) "
        "VALUES (?, ?, ?, ?)",
        ("Vulpes vulpes", "Red Fox", "species", mammalia),
    ).lastrowid
    db.conn.execute(
        "UPDATE keywords SET taxon_id = ?, type = 'taxonomy' WHERE name = ?",
        (hawk_taxon, "Red-tailed Hawk"),
    )

    for name, taxon_id in (("Accipiter", accipiter_taxon),
                           ("Red Fox", fox_taxon)):
        keyword_id = db.keywords.add(name, kw_type="taxonomy")
        db.commit()
        db.conn.execute(
            "UPDATE keywords SET taxon_id = ? WHERE id = ?",
            (taxon_id, keyword_id),
        )
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename=f"{name.lower().replace(' ', '-')}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=500.0 + taxon_id,
            timestamp="2024-06-01T12:00:00",
        )
        keyword_tagging.tag_photo(db, photo_id, keyword_id)
        db.commit()
    db.conn.commit()

    page.goto(f"{live_server['url']}/life-list?classic=1")
    page.locator(".species-card").first.wait_for(state="visible")

    group = page.locator("#taxonomicGroupSelect")
    rank = page.locator("#identificationRankSelect")
    expect(group.locator("option", has_text="Birds")).to_have_count(1)
    expect(group.locator("option", has_text="Mammals")).to_have_count(1)

    group.select_option(str(aves))
    expect(page.locator(".species-name")).to_have_count(2)
    expect(page.locator(".species-name")).to_contain_text([
        "Accipiter", "Red-tailed Hawk",
    ])

    rank.select_option("species")
    expect(page.locator(".species-name")).to_have_count(1)
    expect(page.locator(".species-name")).to_have_text(["Red-tailed Hawk"])
    expect(page.locator("#meta")).to_contain_text("1 shown")
    page.locator('[data-life-on="click:openExportModal"]').click()
    assert _download_matching_species(page) == ["Red-tailed Hawk"]

    group.select_option(str(mammalia))
    expect(page.locator(".species-name")).to_have_text(["Red Fox"])

    rank.select_option("all")
    group.select_option("unknown")
    expect(page.locator(".species-name")).to_have_text(["American Robin"])


def test_life_list_loads_more_than_initial_100(live_server, page):
    _seed_large_hawk_life_list(live_server)
    page.goto(f"{live_server['url']}/life-list?classic=1")

    hawk_card = page.locator('.species-card[data-species="Red-tailed Hawk"]')
    hawk_card.wait_for(state="visible")
    load_more = hawk_card.locator(".lifelist-load-more")
    expect(load_more).to_have_text("Load 2 more photos")

    with page.expect_response(
        lambda response: "/api/life-list/species" in response.url
        and response.status == 200
    ):
        load_more.click()

    page.wait_for_function(
        """() => {
          const entry = lifeListState.currentData.species.find(e => e.species === 'Red-tailed Hawk');
          return entry && entry.photos.length === 102 && entry.has_more === false;
        }"""
    )
    expect(hawk_card.locator(".lifelist-load-more")).to_have_count(0)


def test_life_list_lightbox_continues_across_page_boundary(live_server, page):
    _seed_large_hawk_life_list(live_server)
    page.goto(f"{live_server['url']}/life-list?classic=1")
    page.locator('.species-card[data-species="Red-tailed Hawk"]').wait_for(
        state="visible"
    )

    initial_last_id = page.evaluate(
        """() => {
          const entry = lifeListState.currentData.species.find(e => e.species === 'Red-tailed Hawk');
          const last = entry.photos[entry.photos.length - 1];
          lifeListState.lifeListLightboxSpecies = entry.species;
          openLightbox(last.id, last.filename, entry.photos);
          lightboxNav(1);
          return last.id;
        }"""
    )

    page.wait_for_function(
        """(oldId) => {
          const entry = lifeListState.currentData.species.find(e => e.species === 'Red-tailed Hawk');
          return entry && entry.photos.length === 102 && !entry.has_more
            && vireoLightboxSession.requestedPhotoId() !== oldId;
        }""",
        arg=initial_last_id,
    )
    assert page.evaluate("window._lightboxPhotoList.length") == 102


def test_life_list_merges_aliases_and_opens_same_named_taxa_independently(live_server, page):
    db = live_server["db"]
    photos = live_server["data"]["photos"][:3]
    taxon_ids = [db.conn.execute(
        "INSERT INTO taxa (name, rank) VALUES (?, 'species')", (name,),
    ).lastrowid for name in ("Ardea ibis", "Distinctus species")]
    parent = db.keywords.add("Other taxon")
    db.commit()
    for photo, name, taxon, parent_id in zip(
        photos,
        ("Western Cattle-Egret", "Western Cattle Egret", "Western Cattle-Egret"),
        (taxon_ids[0], taxon_ids[0], taxon_ids[1]),
        (None, None, parent), strict=True,
    ):
        keyword = db.keywords.add(name, parent_id=parent_id, is_species=True)
        db.commit()
        db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, keyword))
        keyword_tagging.tag_photo(db, photo, keyword)
    db.commit()

    page.goto(f"{live_server['url']}/life-list?classic=1")
    egret = page.locator(f'.species-card[data-taxon-id="{taxon_ids[0]}"]')
    expect(egret).to_have_count(1)
    expect(egret.locator(".species-meta")).to_contain_text("2 photos")
    other = page.locator(f'.species-card[data-taxon-id="{taxon_ids[1]}"]')
    expect(other).to_have_count(1)
    other.click()
    page.wait_for_function(
        "pid => vireoLightboxSession.requestedPhotoId() === pid", arg=photos[2],
    )


def test_unlinked_life_list_card_pages_its_own_same_named_photos(live_server, page):
    db = live_server["db"]
    linked = db.keywords.add("Shared Bird", is_species=True)
    unlinked = db.keywords.add(
        "Shared Bird", parent_id=db.keywords.add("Unlinked hierarchy"), is_species=True,
    )
    db.commit()
    taxon = db.conn.execute(
        "INSERT INTO taxa (name, rank) VALUES ('Linkedus bird', 'species')",
    ).lastrowid
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, linked))
    db.conn.execute("UPDATE keywords SET taxon_id = NULL WHERE id = ?", (unlinked,))
    expected = []
    for keyword, year in ((linked, 2024), (unlinked, 2025)):
        for i in range(102):
            photo = photo_ingest.add_photo(
                db, folder_id=live_server["data"]["folders"][0],
                filename=f"same-name-{keyword}-{i}.jpg", extension=".jpg",
                file_size=1000, file_mtime=1000.0 + keyword * 200 + i,
                timestamp=f"{year}-01-01T08:{i // 60:02d}:{i % 60:02d}",
            )
            keyword_tagging.tag_photo(db, photo, keyword)
            db.commit()
            if keyword == unlinked:
                expected.append(photo)
    db.commit()
    page.goto(f"{live_server['url']}/life-list?classic=1")
    card = page.locator('.species-card[data-species="Shared Bird"][data-taxon-id=""]')
    expect(card).to_have_count(1)
    with page.expect_response(lambda response: "/api/life-list/species?" in response.url) as response:
        card.locator(".lifelist-load-more").click()
    assert "taxon_id=none" in response.value.url
    assert response.value.json()["photo_count"] == 102
    page.wait_for_function("""() => lifeListState.currentData.species.some(
        entry => entry.species === 'Shared Bird' && entry.taxon_id === null
            && entry.photos.length === 102 && !entry.has_more)""")
    loaded = page.evaluate("""() => lifeListState.currentData.species.find(
        entry => entry.species === 'Shared Bird' && entry.taxon_id === null
    ).photos.map(photo => photo.id)""")
    assert set(loaded) == set(expected)


def test_ebird_names_keep_the_confirmed_photo_and_split_identification(live_server, page):
    db = live_server["db"]
    birds = db.conn.execute("INSERT INTO taxa (name, rank) VALUES ('Aves', 'class')").lastrowid
    photos = live_server["data"]["photos"]
    for label, scientific, inat_id, photo in [
        ("Common Starling", "Sturnus vulgaris", 14850, photos[1]),
        ("Marsh Wren", "Cistothorus palustris", 7601, photos[2]),
    ]:
        taxon = db.conn.execute(
            "INSERT INTO taxa (name, common_name, rank, inat_id, parent_id) VALUES (?, ?, 'species', ?, ?)",
            (scientific, label, inat_id, birds),
        ).lastrowid
        keyword = db.keywords.add(label, is_species=True)
        db.conn.execute("UPDATE keywords SET taxon_id=? WHERE id=?", (taxon, keyword))
        keyword_tagging.tag_photo(db, photo, keyword)
        db.commit()

    page.goto(live_server["url"] + "/life-list?classic=1")
    starling = page.locator('.species-card[data-species="Common Starling"]')
    expect(starling.locator(".species-name")).to_have_text("Common Starling")
    count = page.locator(".species-card").count()
    page.get_by_label("Bird names").select_option("ebird")
    expect(starling.locator(".species-name")).to_have_text("European Starling")
    expect(page.locator('.species-card[data-species="Marsh Wren"] .species-name')).to_have_text("Marsh Wren")
    expect(page.locator(".species-card")).to_have_count(count)
    page.reload()
    expect(starling.locator(".species-name")).to_have_text("European Starling")
    for name in ("Common Starling", "European Starling"):
        page.locator("#speciesSearch").fill(name)
        expect(page.locator(".species-card")).to_have_count(1)
        expect(starling.locator("img")).to_have_attribute("data-photo-id", str(photos[1]))
    starling.click()
    expect(page.locator("#lightboxOverlay")).to_be_visible()
    assert page.evaluate("vireoLightboxSession.requestedPhotoId()") == photos[1]


def _download_matching_species(page):
    page.locator("#exportScope").select_option("matching")
    with page.expect_download() as download:
        page.locator("#exportSubmitBtn").click()
    payload = json.loads(download.value.path().read_text())
    return [entry["species"] for entry in payload["species"]]


def test_life_list_filtered_download_and_empty_scope(live_server, page):
    page.goto(live_server["url"] + "/life-list?classic=1")
    expect(page.locator(".species-card")).to_have_count(2)
    page.locator("#speciesSearch").fill("Robin")
    expect(page.locator(".species-card")).to_have_count(1)
    button = page.locator('[data-life-on="click:openExportModal"]')
    button.click()
    expect(page.locator("#exportScope option:checked")).to_have_text("Entire Life List (2 species)")
    expect(page.locator("#exportPrivacy")).to_contain_text("Omits place keywords")
    page.locator("#exportLocations").check()
    expect(page.locator("#exportPrivacy")).to_contain_text("Includes place keywords")
    expect(page.locator("#exportPrivacy")).to_contain_text("No GPS")
    assert _download_matching_species(page) == ["American Robin"]
    page.locator("#speciesSearch").fill("No matching species")
    expect(page.locator(".species-card")).to_have_count(0)
    button.click()
    expect(page.locator("#exportScope option[value=matching]")).to_be_disabled()
    expect(page.locator("#exportScopeNote")).to_contain_text("No species match")


def test_undated_photo_offers_all_time_and_highlight_for_each_species(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    db.conn.execute("UPDATE photos SET timestamp = NULL WHERE id = ?", (pid,))
    keyword_tagging.tag_photo(db, pid, db.keywords.add("American Robin", is_species=True))
    db.commit()
    page.goto(f"{live_server['url']}/browse")
    page.locator(f'.grid-card[data-id="{pid}"]').click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    for species in ("Red-tailed Hawk", "American Robin"):
        expect(menu.get_by_text(f"Make best of all time — {species}", exact=True)).to_be_visible()
    expect(menu.get_by_text(re.compile(r"Make best of [0-9]"))).to_have_count(0)
    menu.get_by_text("Add to Highlights…", exact=True).click()
    chooser = page.locator(INPUT)
    expect(chooser).to_be_visible()
    assert sorted(chooser.locator("option").all_text_contents()) == ["American Robin", "Red-tailed Hawk"]
    chooser.select_option("American Robin")
    with page.expect_response("**/api/species-highlights") as saved:
        page.locator(ACCEPT).click()
    assert saved.value.ok
    assert saved.value.request.post_data_json == {"species": "American Robin", "photo_id": pid}
