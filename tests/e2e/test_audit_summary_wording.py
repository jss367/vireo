"""The audit summary's headline counts folders and photos the way a person would say them."""
from playwright.sync_api import expect


def test_the_headline_counts_one_missing_folder_in_the_singular(live_server, page):
    db = live_server["db"]
    park, _yard = live_server["data"]["folders"]
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (park,))
    db.conn.commit()

    page.goto(f"{live_server['url']}/audit")

    expect(page.locator("#summaryTitle")).to_contain_text(
        "1 folder missing — 3 photos unreachable and excluded from all checks"
    )


def test_the_headline_counts_several_missing_folders_in_the_plural(live_server, page):
    db = live_server["db"]
    db.conn.execute("UPDATE folders SET status = 'missing'")
    db.conn.commit()

    page.goto(f"{live_server['url']}/audit")

    expect(page.locator("#summaryTitle")).to_contain_text(
        "2 folders missing — 5 photos unreachable and excluded from all checks"
    )


_SHOW_CLOCKS = """async (n) => {
    const { showClockReport } = await import('/static/audit/clocks.js');
    const finding = {folder_path: '/photos/park', camera: 'Cam', photo_count: 3,
                     summary: 'Out of order', evidence: [], fixes: []};
    showClockReport({location_available: true,
                     findings: Array.from({length: n}, () => ({...finding}))});
    return document.getElementById('clockStatus').textContent;
}"""

_SHOW_GPS = """async (n) => {
    const { showGpsReport } = await import('/static/audit/gps.js');
    const point = {latitude: 1, longitude: 2};
    const finding = {kind: 'jump', before: 'a.jpg', after: 'b.jpg', camera: 'Cam', folder: 'park',
                     distance: 900, seconds: 4, original: point, suggested: point, reviewed: false};
    showGpsReport(Array.from({length: n}, () => ({...finding})), 'job');
    return document.getElementById('gpsStatus').textContent;
}"""


def test_camera_clock_and_gps_status_lines_pluralize_the_noun_not_the_phrase(live_server, page):
    page.goto(f"{live_server['url']}/audit")

    assert page.evaluate(_SHOW_CLOCKS, 1) == "1 camera clock to review found"
    assert page.evaluate(_SHOW_CLOCKS, 2) == "2 camera clocks to review found"
    assert page.evaluate(_SHOW_GPS, 1) == "1 sequence to review found"
    assert page.evaluate(_SHOW_GPS, 2) == "2 sequences to review found"
