"""Species changes the photo set. Tree, List and search only change the sidebar."""

from playwright.sync_api import expect


def test_species_round_trip(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    db.conn.execute("UPDATE photos SET quality_score = 0.9")
    db.conn.execute("UPDATE keywords SET is_species = 1 WHERE name IN ('Red-tailed Hawk', 'American Robin')")
    db.conn.commit()
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(f"{url}/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    find = page.locator("#speciesFind")
    find.fill("hawk")
    page.locator("#speciesList").click()
    expect(page.locator("#speciesRows .species-target")).to_have_count(1)
    expect(grid).to_have_count(5)
    page.locator("#speciesRows .species-target").press("Enter")
    expect(grid).to_have_count(1)
    expect(page.locator("#speciesView")).to_contain_text("Red-tailed Hawk")
    page.goto(f"{url}/highlights")
    expect(page.locator(".bucket-title").first).to_contain_text("Red-tailed Hawk")
    expect(page.locator(".highlights-card")).to_have_count(1)
    page.locator("#speciesNavigation summary").click()
    expect(page.locator("#speciesList")).to_have_attribute("aria-pressed", "true")
    page.locator("#speciesRows .species-target", has_text="American Robin").click()
    expect(page.locator(".bucket-title").first).to_contain_text("American Robin")
    page.reload()
    expect(page.locator(".bucket-title").first).to_contain_text("American Robin")
    page.goto(f"{url}/browse")
    expect(grid).to_have_count(1)
    expect(page.locator("#speciesView")).to_contain_text("American Robin")
    page.locator("#clearSpecies").click()
    expect(grid).to_have_count(5)
    page.go_back()
    expect(grid).to_have_count(1)
    expect(page.locator("#speciesView")).to_contain_text("American Robin")
    assert not errors


def test_filter_deep_link_replaces_saved_species(live_server, page):
    url = live_server["url"]
    ids = live_server["data"]["photos"]
    page.goto(f"{url}/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    page.locator("#speciesRows .species-target", has_text="American Robin").click()
    expect(grid).to_have_attribute("data-id", str(ids[3]))
    page.goto(f"{url}/browse?rating_min=4")
    expect(grid).to_have_count(1)
    expect(grid).to_have_attribute("data-id", str(ids[0]))
    expect(page.locator("#speciesView")).to_be_hidden()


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
    page.goto(url + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    page.get_by_role("button", name="Expand Kingfishers").click()
    expect(page.locator("#speciesRows")).to_contain_text("Identified to family only")
    expect(grid).to_have_count(5)
    page.locator("#speciesFind").fill("alcyon")
    page.locator("#speciesRows .species-target").click()
    expect(grid).to_have_attribute("data-id", str(ids[0]))
    page.locator("#speciesPath button", has_text="Kingfishers").click()
    expect(grid).to_have_count(3)
    page.locator("#speciesList").click()
    page.locator("#speciesFind").fill("")
    expect(grid).to_have_count(3)
    page.evaluate("""ids => VireoFilter.loadExpression({mode:'any', rules: [
        {field:'photo_ids', value: [ids[0]]}, {field:'photo_ids', value:[ids[2], ids[3]]}
    ]})""", ids)
    expect(grid).to_have_count(2)
    expect(page.locator("#speciesTotal")).to_have_text("2 photos")
    page.goto(url + "/highlights")
    expect(page.locator("#speciesTotal")).to_have_text("2 photos")
    expect(page.locator(".highlights-card")).to_have_count(2)
    page.locator("#clearSpecies").click()
    expect(page.locator(".highlights-card")).to_have_count(3)
    page.locator("#clearSpecies").click()
    expect(page.locator(".highlights-card")).to_have_count(5)


def test_old_species_response_cannot_replace_filtered_choices(live_server, page):
    pending = []
    page.route("**/api/browse/species", lambda route: pending.append(route))
    page.goto(live_server["url"] + "/browse")
    expect(page.locator("#speciesStatus")).to_have_text("Loading species…")
    page.evaluate("VireoFilter.addRule('rating', 'equals', 4)")
    expect(page.locator("#grid .grid-card")).to_have_count(1)
    assert len(pending) == 2
    pending[1].continue_()
    expect(page.locator("#speciesStatus")).to_contain_text("1 photo")
    with page.expect_response("**/api/browse/species"):
        pending[0].continue_()
    expect(page.locator("#speciesStatus")).to_contain_text("1 photo")
    expect(page.locator("#speciesRows")).not_to_contain_text("Robin")


def test_rejecting_prediction_refreshes_counts_under_unchanged_filter(live_server, page):
    db = live_server["db"]
    page.goto(live_server["url"] + "/browse")
    expect(page.locator("#speciesStatus")).to_contain_text("5 photos")
    with page.expect_response("**/api/browse/species"):
        page.evaluate("VireoFilter.addRule('prediction_status', 'is', 'pending')")
    expect(page.locator("#speciesStatus")).to_contain_text("5 photos")
    prediction = db.conn.execute("SELECT min(id) FROM predictions").fetchone()[0]
    with db.transaction():
        db.predictions.update_status(prediction, "rejected")
    page.evaluate("pageModules.sidebarCollections.refreshActiveCollectionAfterMembershipChange(['prediction'])")
    expect(page.locator("#grid .grid-card")).to_have_count(4)
    expect(page.locator("#speciesStatus")).to_contain_text("4 photos")


def test_last_tag_removed_keeps_empty_view_until_replaced(live_server, page):
    db = live_server["db"]
    page.goto(live_server["url"] + "/browse")
    grid = page.locator("#grid .grid-card")
    page.locator("#speciesRows .species-target", has_text="Red-tailed Hawk").click()
    expect(grid).to_have_count(1)
    db.conn.execute("DELETE FROM photo_keywords WHERE keyword_id IN "
                    "(SELECT id FROM keywords WHERE name = 'Red-tailed Hawk')")
    db.commit()
    page.evaluate("pageModules.sidebarCollections.refreshActiveCollectionAfterMembershipChange(['keyword'])")
    expect(page.locator("#speciesTotal")).to_have_text("0 photos")
    expect(page.locator("#speciesView")).to_contain_text("Red-tailed Hawk")
    expect(grid).to_have_count(0)
    page.locator("#collectionList .tree-item", has_text="All Photos").click()
    expect(grid).to_have_count(5)
    expect(page.locator("#speciesView")).to_be_hidden()


def test_history_change_refetches_species_facet(live_server, page):
    db = live_server["db"]
    page.goto(live_server["url"] + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    hawk = page.locator("#speciesRows .species-target", has_text="Red-tailed Hawk")
    expect(hawk).to_have_count(1)
    removed = db.conn.execute(
        "SELECT photo_id, keyword_id FROM photo_keywords WHERE keyword_id IN "
        "(SELECT id FROM keywords WHERE name = 'Red-tailed Hawk')").fetchall()
    db.conn.execute("DELETE FROM photo_keywords WHERE keyword_id IN "
                    "(SELECT id FROM keywords WHERE name = 'Red-tailed Hawk')")
    db.commit()
    page.evaluate("pageModules.sidebarCollections.refreshActiveCollectionAfterMembershipChange(['keyword'])")
    expect(hawk).to_have_count(0)
    # Undo restores the tag without changing the scope; the facet must refetch.
    db.conn.executemany("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
                        [tuple(row) for row in removed])
    db.commit()
    page.evaluate("pageModules.predictionPanels.afterHistoryChange()")
    expect(hawk).to_have_count(1)


def test_folder_and_year_follow_the_species_in_both_directions(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    db.conn.execute("UPDATE photos SET quality_score = 0.9")
    db.conn.execute("UPDATE photos SET timestamp = '2026-03-10T08:00:00' WHERE id IN (?, ?)", (ids[1], ids[4]))
    db.conn.executemany("INSERT INTO photo_keywords (photo_id, keyword_id) "
                        "SELECT ?, id FROM keywords WHERE name = 'Red-tailed Hawk'", [(ids[1],), (ids[4],)])
    db.commit()
    url = live_server["url"]
    page.goto(url + "/browse")
    page.locator("#folderTree .tree-item", has_text="park").click()
    expect(page.locator("#speciesStatus")).to_contain_text("3 photos")
    page.locator("#speciesRows .species-target", has_text="Red-tailed Hawk").click()
    expect(page.locator("#grid .grid-card")).to_have_count(2)
    page.goto(url + "/highlights")
    expect(page.locator(".highlights-card")).to_have_count(2)
    page.select_option("#yearSelect", "2026")
    expect(page.locator(".highlights-card")).to_have_count(1)
    expect(page.locator(".highlights-card")).to_have_attribute("data-photo-id", str(ids[1]))
    page.goto(url + "/browse")
    expect(page.locator("#grid .grid-card")).to_have_attribute("data-id", str(ids[1]))
    expect(page.locator("#speciesTotal")).to_have_text("1 photo")
