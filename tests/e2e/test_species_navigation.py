"""Species changes the photo set. Tree, List and search only change the sidebar."""

from playwright.sync_api import expect

from e2e.test_library_navigation import _library_section


def test_species_round_trip(live_server, page):
    page.goto(live_server["url"] + "/library")
    grid = page.locator(".lv-card")
    expect(grid).to_have_count(5)
    taxa = _library_section(page, "Taxa")
    taxa.get_by_label("Taxa display").select_option("list")
    taxa.get_by_role("searchbox").fill("hawk")
    choices = taxa.locator(".lv-grow[data-row]")
    expect(choices).to_have_count(1)
    expect(grid).to_have_count(5)
    choices.first.press("Enter")
    expect(grid).to_have_count(1)
    page.reload()
    expect(grid).to_have_count(1)
    page.locator("#filterChips button", has_text="Red-tailed Hawk").click()
    expect(grid).to_have_count(5)
    page.go_back()
    expect(grid).to_have_count(1)


def test_filter_deep_link_replaces_saved_species(live_server, page):
    ids = live_server["data"]["photos"]
    page.goto(live_server["url"] + "/library")
    taxa = _library_section(page, "Taxa")
    taxa.get_by_label("Taxa display").select_option("list")
    taxa.locator(".lv-grow", has_text="American Robin").first.click()
    grid = page.locator(".lv-card")
    expect(grid).to_have_count(1)
    expect(grid).to_have_attribute("data-photo", str(ids[3]))
    page.goto(live_server["url"] + "/browse?rating_min=4")
    expect(grid).to_have_count(1)
    expect(grid).to_have_attribute("data-photo", str(ids[0]))
    expect(page.locator("#filterChips")).not_to_contain_text("American Robin")


def test_tree_search_and_intersection(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(800, 800, "Aves", "Birds", "class", None),
         (801, 801, "Alcedinidae", "Kingfishers", "family", 800),
         (802, 802, "Megaceryle", None, "genus", 801),
         (803, 803, "Megaceryle alcyon", "Belted Kingfisher", "species", 802),
         (804, 804, "Megaceryle torquata", "Ringed Kingfisher", "species", 802)],
    )
    db.conn.execute("UPDATE photos SET quality_score = 0.9")
    db.conn.execute("DELETE FROM photo_keywords")
    for taxon, pid in zip([803, 804, 801], ids[:3], strict=True):
        kid = db.keywords.add(f"Bird {taxon}", is_species=True)
        db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, kid))
        db.conn.execute("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)", (pid, kid))
    db.commit()
    url = live_server["url"]
    page.goto(url + "/library")
    grid = page.locator(".lv-card")
    expect(grid).to_have_count(5)
    taxa = _library_section(page, "Taxa")
    taxa.get_by_role("searchbox").fill("alcyon")
    taxa.locator(".lv-grow", has_text="Belted Kingfisher").first.click()
    expect(grid).to_have_count(1)
    expect(grid).to_have_attribute("data-photo", str(ids[0]))
    page.locator("#allPhotos").click()
    expect(grid).to_have_count(5)
    taxa.get_by_role("searchbox").fill("")
    taxa.locator(".lv-grow", has_text="Kingfishers").first.click()
    expect(grid).to_have_count(3)
