"""The iNaturalist dialog names observations that may already show the photo."""

from playwright.sync_api import expect

MATCH = {
    "observation_id": 7, "url": "https://www.inaturalist.org/observations/7", "species": "Northern Cardinal",
    "observed": "2024-06-01 10:03", "image_url": None, "photo_id": None,
    "reasons": ["3 minutes apart", "40 m away"],
}
COVERAGE = "Checked 4 iNaturalist observations by birder from 2024-06-01."


def _prepared(photo_id, mode="direct"):
    return {
        "species": "Northern Cardinal", "scientific_name": "Cardinalis cardinalis", "confidence": 0.95,
        "species_options": [], "timestamp": f"2024-06-0{photo_id}T10:00:00", "latitude": 32.7, "longitude": -117.1,
        "filename": f"bird{photo_id}.jpg", "edit_recipe": None, "mode": mode,
        "upload_url": "https://www.inaturalist.org/observations/upload",
        "already_submitted": False, "existing_observation_url": None,
    }


def _serve(page, answer, mode="direct"):
    """Answer each check with ``answer(observation)`` and record what was asked."""
    asked = []

    def check(route):
        items = route.request.post_data_json["observations"]
        asked.append(items)
        results = [{"photo_id": item["photo_id"], "checked": True, "coverage": COVERAGE,
                    "matches": answer(item)} for item in items]
        route.fulfill(json={"retry": False, "results": results})

    page.route("**/api/inat/prepare/*", lambda route: route.fulfill(
        json=_prepared(int(route.request.url.rsplit("/", 1)[1]), mode)))
    page.route("**/api/inat/possible-duplicates", check)
    return asked


def test_a_possible_duplicate_is_linked_and_rechecked_when_the_species_changes(live_server, page):
    asked = _serve(page, lambda item: [MATCH] if item["taxon_name"] == "Cardinalis cardinalis" else [])
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    box = page.locator("#inatDuplicates0")
    expect(box.locator("strong")).to_have_text("Possible duplicate")
    link = box.get_by_role("link", name="Northern Cardinal · 2024-06-01 10:03")
    expect(link).to_have_attribute("href", MATCH["url"])
    expect(box).to_contain_text("3 minutes apart · 40 m away")
    expect(box).to_contain_text(COVERAGE)
    expect(page.locator("#inatSubmitBtn")).to_be_enabled()
    expect(page.locator("#inatDuplicateSummary")).to_be_hidden()
    assert len(asked) == 1

    # Notes do not affect the comparison, so only the species asks again.
    page.locator("#inatDesc0").fill("In a tree")
    page.locator("#inatTaxon0").fill("Troglodytes aedon")
    expect(box).to_have_text("No possible duplicates found. " + COVERAGE)
    assert [items[0]["taxon_name"] for items in asked] == ["Cardinalis cardinalis", "Troglodytes aedon"]

    # Leaving the coordinates out of the submission still compares the photo's place.
    with page.expect_request("**/api/inat/possible-duplicates") as request:
        page.locator("#inatIncludeLocation0").uncheck()
    assert request.value.post_data_json["observations"][0]["latitude"] is None


def test_a_batch_marks_the_photos_to_look_at(live_server, page):
    asked = _serve(page, lambda item: [MATCH, {**MATCH, "observation_id": 8}] if item["photo_id"] == 2 else [])
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInatBatch([1, 2, 3])")
    summary = page.locator("#inatDuplicateSummary")
    expect(summary).to_have_text(
        "1 of 3 observations may already be on iNaturalist. Look for the marked photos.")
    assert [[item["photo_id"] for item in items] for items in asked] == [[1], [2], [3]]
    expect(page.locator("#inatTab1")).to_contain_class("possible-duplicate")
    expect(page.locator("#inatTab0")).not_to_contain_class("possible-duplicate")
    page.locator("#inatTab1").click()
    expect(page.locator("#inatDuplicates1 strong")).to_have_text("2 possible duplicates")
    page.locator("#inatRemove").click()
    expect(summary).to_be_hidden()


def test_the_browser_upload_dialog_checks_too(live_server, page):
    _serve(page, lambda item: [MATCH], mode="quick")
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    expect(page.locator("#inatDuplicates0 strong")).to_have_text("Possible duplicate")


def test_a_failed_check_never_reads_as_no_duplicates_and_can_be_repeated(live_server, page):
    _serve(page, lambda item: [])
    failures = [1]

    def fail_once(route):
        if failures:
            failures.pop()
            route.fulfill(status=500, json={"error": "boom"})
        else:
            route.fallback()

    page.route("**/api/inat/possible-duplicates", fail_once)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("submitToInat(1)")
    box = page.locator("#inatDuplicates0")
    expect(box).to_contain_text("Could not check for possible duplicates.")
    box.get_by_role("button", name="Check again").click()
    expect(box).to_have_text("No possible duplicates found. " + COVERAGE)


def test_a_late_answer_does_not_reach_the_next_dialog(live_server, page):
    _serve(page, lambda item: [])
    held = []

    def hold_first(route):
        if held:
            route.fallback()
        else:
            held.append(route)

    page.route("**/api/inat/possible-duplicates", hold_first)
    page.goto(f"{live_server['url']}/library")
    with page.expect_request("**/api/inat/possible-duplicates"):
        page.evaluate("submitToInat(1)")
    page.evaluate("closeInatModal()")
    page.evaluate("submitToInat(2)")
    box = page.locator("#inatDuplicates0")
    expect(box).to_contain_text("No possible duplicates found.")
    held[0].fulfill(json={"retry": False, "results": [
        {"photo_id": 1, "checked": True, "coverage": COVERAGE, "matches": [MATCH]}]})
    page.wait_for_function("() => new Promise(done => setTimeout(() => done(true), 50))")
    expect(box).to_contain_text("No possible duplicates found.")
