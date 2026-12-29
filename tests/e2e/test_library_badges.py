"""Browse cards mark virtual copies, iNaturalist submissions, best photos and RAW pairs."""
import json

from playwright.sync_api import expect

from e2e.stack_seed import seed_browse_stack


def test_cards_and_burst_frames_show_their_badges(live_server, page):
    db, url = live_server["db"], live_server["url"]
    marked, *others = live_server["data"]["photos"][:3]
    seed_browse_stack(db, [marked, *others])
    db.conn.execute(
        "UPDATE photos SET filename = 'hawk.nef', extension = '.nef', companion_path = 'hawk.jpg' WHERE id = ?", (marked,),
    )
    db.photo_review.set_wildlife_excluded(marked, True)
    db.inat.record_submission(marked, 42, "https://www.inaturalist.org/observations/42")
    db.conn.commit()
    client = live_server["app"].test_client()
    for path, body in (
        ("/api/photo-preferences", {"purpose": "species_representative", "species": "Red-tailed Hawk",
                                    "photo_id": marked}),
        (f"/api/photos/{marked}/versions", {"kind": "copy"}),
    ):
        response = client.post(path, data=json.dumps(body), content_type="application/json")
        assert response.status_code == 200, response.get_data(as_text=True)
    badges = ["1 virtual copy", "iNaturalist", "Best of all time", "No wildlife", "JPEG · RAW pair"]

    page.goto(url + "/library")
    expect(page.locator(f'.lv-card[data-photo="{marked}"] .lv-badges b')).to_have_text(badges)
    expect(page.locator(f'.lv-card[data-photo="{others[0]}"]')).to_be_visible()
    expect(page.locator(f'.lv-card[data-photo="{others[0]}"] .lv-badges')).to_have_count(0)

    page.evaluate("localStorage.setItem('vireo.library.viewStacks', 'true')")
    page.goto(url + "/library")
    page.locator(".lv-stack summary").click()
    expect(page.locator(".lv-frame")).to_have_count(3)
    expect(page.locator(f'.lv-frame[data-photo="{marked}"] .lv-badges b')).to_have_text(badges)
