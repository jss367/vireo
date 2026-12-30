"""Provisional ranking stays inspectable without enabling automatic flags."""

import json

from playwright.sync_api import expect


def _open_provisional_batch(live_server, page):
    ids = live_server["data"]["photos"][:2]
    cards = [{"id": pid, "filename": f"frame{index}.jpg", "rank": index, "role": "review",
              "label": "REVIEW", "quality_pct": 70, "reasons": [f"quality rank #{index}"]}
             for index, pid in enumerate(ids, 1)]
    payload = {"photo_ids": ids, "count": 2, "best_photo_id": None, "ranked_candidate_id": ids[0],
               "ranking_status": "provisional", "suggested_reject_ids": [], "cards": cards,
               "keep_review_message": "Provisional ranking"}
    page.route("**/api/photos/best-batch", lambda route: route.fulfill(json=payload))
    page.add_init_script(f"sessionStorage.setItem('vireo.bestBatchIds', {json.dumps(json.dumps(ids))});")
    page.goto(f"{live_server['url']}/best-batch")
    expect(page.locator("#bestContent")).to_be_visible()
    expect(page.locator("#bestContent")).not_to_contain_text("Provisional ranking")
    expect(page.locator("#inspectReasons")).to_have_text("quality rank #1")
    help_text = page.locator(".focus-section details p")
    expect(help_text).to_be_hidden()
    page.get_by_text("How to read focus scores").click()
    expect(help_text).to_be_visible()
    expect(page.locator("#rankList .role").first).to_have_text("#1 Needs review")
    expect(page.locator("#rejectBtn")).to_be_disabled()
    expect(page.get_by_role("button", name="Flag Inspected Photo")).to_be_enabled()
    return ids


def test_compare_entire_burst_expands_the_seed_window(live_server, page):
    ids = live_server["data"]["photos"][:3]
    seed = ids[0]

    def batch(route):
        selected = ids if route.request.url.endswith("?max_photos=3") else ids[:2]
        cards = [{"id": pid, "filename": f"frame{i}.jpg", "rank": i, "role": "review"}
                 for i, pid in enumerate(selected, 1)]
        route.fulfill(json={"photo_ids": selected, "count": len(selected), "burst_photo_count": len(ids),
                            "cards": cards, "ranked_candidate_id": selected[-1]})

    page.route(f"**/api/photos/{seed}/best-batch*", batch)
    page.goto(f"{live_server['url']}/best-batch?photo_id={seed}")
    expect(page.locator("#bestSubtitle")).to_contain_text("2 of 3 burst frames")
    button = page.get_by_role("button", name="Compare entire burst")
    button.click()
    expect(page.locator("#bestSubtitle")).to_contain_text("3 photos")
    expect(page.locator("#rankList .rank-card")).to_have_count(3)
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    expect(button).to_be_hidden()


def test_best_batch_provisional_ranking_allows_only_deliberate_inspected_flag(live_server, page):
    ids = _open_provisional_batch(live_server, page)
    page.locator(f'#rankList [data-photo-id="{ids[1]}"]').click()
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    with page.expect_response("**/api/batch/flag") as response:
        page.get_by_role("button", name="Flag Inspected Photo").click()
    assert response.value.ok
    assert live_server["db"].photos.get(ids[0])["flag"] == "none"
    assert live_server["db"].photos.get(ids[1])["flag"] == "flagged"
    expect(page.locator("#inspectRole")).to_have_text("#2 Kept by you")
    expect(page.locator(f'#rankList [data-photo-id="{ids[1]}"] .role')).to_have_text("#2 Kept by you")
    expect(page.locator(f'#focusGrid [data-photo-id="{ids[1]}"] .role')).to_have_text("#2 Kept by you")
    expect(page.locator("#rankList .role").first).to_have_text("#1 Needs review")
    expect(page.locator("#rejectBtn")).to_be_disabled()


def test_flag_response_keeps_the_current_inspection_and_updates_the_requested_frame(live_server, page):
    ids = _open_provisional_batch(live_server, page)
    pending = []
    page.route("**/api/batch/flag", lambda route: pending.append(route))
    with page.expect_request("**/api/batch/flag"):
        page.get_by_role("button", name="Flag Inspected Photo").click()
    page.locator(f'#rankList [data-photo-id="{ids[1]}"]').click()
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    assert len(pending) == 1
    assert pending[0].request.post_data_json["photo_ids"] == [ids[0]]
    pending[0].continue_()
    expect(page.locator("#rankList .role").first).to_have_text("#1 Kept by you")
    expect(page.locator("#inspectRole")).to_have_text("#2 Needs review")
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    assert live_server["db"].photos.get(ids[0])["flag"] == "flagged"
    assert live_server["db"].photos.get(ids[1])["flag"] == "none"


def test_failed_flag_preserves_the_review_status(live_server, page):
    ids = _open_provisional_batch(live_server, page)
    page.route("**/api/batch/flag", lambda route: route.fulfill(
        status=500, json={"error": "The flag could not be saved"}))
    with page.expect_response("**/api/batch/flag"):
        page.get_by_role("button", name="Flag Inspected Photo").click()
    expect(page.locator("#inspectRole")).to_have_text("#1 Needs review")
    expect(page.locator("#rankList .role").first).to_have_text("#1 Needs review")
    assert live_server["db"].photos.get(ids[0])["flag"] == "none"


def test_mask_review_targets_inspected_generation_and_opens_region_editor(live_server, page):
    ids = _open_provisional_batch(live_server, page)
    pid = ids[1]
    verdict = "unreviewed"

    def comparison(route):
        cards = [{"id": photo_id, "filename": f"frame{index}.jpg", "rank": None,
                  "evidence_status": "ready", "subject": {"detection_id": index, "analysis_key": "analysis",
                  "selection": "selected", "candidates": []}, "mask_review": {"mask_digest": "pixels", "revision": 1 if photo_id == pid and verdict != "unreviewed" else 0,
                  "verdict": verdict if photo_id == pid else "unreviewed", "history": []}}
                 for index, photo_id in enumerate(ids, 1)]
        route.fulfill(json={"cards": cards, "count": len(ids), "photo_ids": ids,
                            "comparison": {"requested_species": None, "subject_overrides": {}}})

    def review(route):
        nonlocal verdict
        assert route.request.post_data_json == {"detection_id": 2, "analysis_key": "analysis",
                                                "mask_digest": "pixels", "verdict": "invalid", "expected_revision": 0}
        verdict = "invalid"
        route.fulfill(json={"verdict": verdict})

    page.route("**/api/photos/burst-evidence", comparison)
    page.route(f"**/api/photos/{pid}/mask-review", review)
    page.locator("#compareSubjectsBtn").click()
    expect(page.locator("#maskVerdict")).to_contain_text("has not been reviewed")
    page.locator(f'#rankList [data-photo-id="{pid}"]').click()
    page.get_by_role("button", name="Exclude incorrect mask").click()
    expect(page.locator("#maskVerdict")).to_contain_text("excluded")
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    page.get_by_role("button", name="Refine region and analyze").click()
    expect(page.get_by_role("dialog", name="Select animal region")).to_be_visible()
    expect(page.get_by_role("button", name="Save subject box")).to_be_disabled()


def test_history_refreshes_decisions_on_the_inspected_frame(live_server, page):
    ids = _open_provisional_batch(live_server, page)
    page.locator(f'#rankList [data-photo-id="{ids[1]}"]').click()
    page.locator("#flagBtn").click()
    expect(page.locator("#inspectRole")).to_have_text("#2 Kept by you")

    def refresh(route):
        assert route.request.post_data_json["photo_ids"] == ids
        kept = live_server["db"].photos.get(ids[1])["flag"] == "flagged"
        cards = [{"id": pid, "filename": f"frame{i}.jpg", "rank": i,
                  "role": "kept" if i == 2 and kept else "review"} for i, pid in enumerate(ids, 1)]
        route.fulfill(json={"cards": cards, "photo_ids": ids, "count": 2, "best_photo_id": None})

    page.route("**/api/photos/best-batch", refresh)
    page.evaluate("doUndo()")
    expect(page.locator("#inspectRole")).to_have_text("#2 Needs review")
    page.evaluate("doRedo()")
    expect(page.locator("#inspectRole")).to_have_text("#2 Kept by you")
    expect(page.locator("#inspectName")).to_have_text("frame2.jpg")
    expect(page.locator("#rejectBtn")).to_be_disabled()


def test_rank_large_selection_sends_all_members(live_server, page):
    ids = list(range(1, 502))
    page.goto(f"{live_server['url']}/library")
    page.route("**/api/photos/best-batch", lambda route: route.fulfill(json={
        "photo_ids": ids, "count": len(ids), "cards": [],
    }))
    with page.expect_request("**/api/photos/best-batch") as request:
        page.evaluate("ids => Vireo.pageHook('openBestBatchForIds')(ids)", ids)
    assert request.value.post_data_json["photo_ids"] == ids
