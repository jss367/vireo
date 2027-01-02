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


def _mixed_taxa(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.executemany(
            "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
            [(800, 800, "Aves", "Birds", "class", None),
             (801, 801, "Coraciiformes", None, "order", 800),
             (802, 802, "Alcedinidae", "Kingfishers", "family", 801),
             (803, 803, "Megaceryle", None, "genus", 802),
             (804, 804, "Megaceryle alcyon", "Belted Kingfisher", "species", 803),
             (805, 805, "Megaceryle torquata", "Ringed Kingfisher", "species", 803),
             (806, 806, "Mammalia", "Mammals", "class", None),
             (807, 807, "Cebidae", "Capuchins", "family", 806),
             (808, 808, "Sapajus nigritus", "Black capuchin", "species", 807)],
        )
        db.conn.execute("DELETE FROM photo_keywords")
        for pid, taxon in zip(live_server["data"]["photos"][:4], [803, 804, 805, 808], strict=True):
            kid = db.keywords.add(f"Taxon {taxon}", is_species=True)
            db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, kid))
            db.conn.execute("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)", (pid, kid))
    page.goto(live_server["url"] + "/library?source=library")
    return _library_section(page, "Taxa")


def test_taxa_tabs_and_global_search(live_server, page):
    taxa = _mixed_taxa(live_server, page)
    cards = page.locator(".lv-card")
    expect(taxa.get_by_role("tab")).to_have_text(["Birds", "Mammals"])
    birds = taxa.get_by_role("tab", name="Birds")
    expect(birds).to_have_attribute("aria-selected", "true")
    expect(taxa.get_by_role("button", name="Expand Kingfishers")).to_be_visible()
    birds.press("ArrowRight")
    taxa.get_by_role("button", name="Expand Capuchins").click()
    expect(taxa.get_by_role("button", name="Black capuchin")).to_be_visible()
    expect(cards).to_have_count(5)
    page.reload()
    expect(taxa.get_by_role("tab", name="Mammals")).to_have_attribute("aria-selected", "true")
    expect(taxa.get_by_role("button", name="Black capuchin")).to_be_visible()

    find = taxa.get_by_label("Find taxa")
    find.fill("Coraciiformes")
    expect(taxa.get_by_role("tablist")).to_be_hidden()
    expect(taxa.get_by_role("button", name="Coraciiformes")).to_be_visible()
    find.fill("alcyon")
    taxa.get_by_role("button", name="Belted Kingfisher").click()
    expect(cards).to_have_count(1)
    find.fill("")
    expect(birds).to_have_attribute("aria-selected", "true")
    expect(taxa.get_by_role("button", name="Belted Kingfisher")).to_have_attribute("aria-pressed", "true")
    taxa.get_by_role("button", name="All birds").click()
    expect(cards).to_have_count(3)
    expect(page.locator("#filterChips")).to_contain_text("Taxon: Birds")
    taxa.get_by_role("tab", name="Mammals").click()
    expect(cards).to_have_count(3)
    page.reload()
    expect(taxa.get_by_role("tab", name="Mammals")).to_have_attribute("aria-selected", "true")
    expect(cards).to_have_count(3)
    taxa.get_by_role("button", name="No identification").click()
    expect(cards).to_have_count(1)
    expect(cards).to_have_attribute("data-photo", str(live_server["data"]["photos"][4]))


def test_taxa_custom_ranks_and_partial_identifications(live_server, page):
    taxa = _mixed_taxa(live_server, page)
    taxa.get_by_role("button", name="Expand Kingfishers").click()
    expect(taxa.get_by_role("button", name="Ringed Kingfisher")).to_be_visible()
    expect(taxa.get_by_role("button", name="Expand Megaceryle")).to_have_count(0)
    taxa.get_by_role("button", name="Identified to genus only").click()
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(1)
    expect(cards).to_have_attribute("data-photo", str(live_server["data"]["photos"][0]))
    page.locator("#filterChips button", has_text="Megaceryle").click()
    expect(cards).to_have_count(5)
    taxa.get_by_role("button", name="Ranks").click()
    expect(taxa.get_by_label("Order", exact=True)).not_to_be_checked()
    expect(taxa.get_by_label("Family", exact=True)).to_be_checked()
    expect(taxa.get_by_label("Genus", exact=True)).not_to_be_checked()
    taxa.get_by_label("Genus", exact=True).check()
    expect(taxa.get_by_role("button", name="Collapse Megaceryle")).to_be_visible()
    taxa.get_by_label("Family", exact=True).uncheck()
    taxa.get_by_label("Order", exact=True).check()
    expect(taxa.get_by_role("button", name="Collapse Coraciiformes")).to_be_visible()
    expect(taxa.get_by_role("button", name="Collapse Kingfishers")).to_have_count(0)
    expect(cards).to_have_count(5)
    page.reload()
    taxa.get_by_role("button", name="Expand Coraciiformes").click()
    taxa.get_by_role("button", name="Expand Megaceryle").click()
    expect(taxa.get_by_role("button", name="Ringed Kingfisher")).to_be_visible()
    page.get_by_test_id("nav-website").press("Enter")
    page.wait_for_url("**/website*")
    expect(taxa.get_by_role("button", name="Collapse Coraciiformes")).to_be_visible()
    expect(taxa.get_by_role("button", name="Collapse Megaceryle")).to_be_visible()
