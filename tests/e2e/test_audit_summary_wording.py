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
