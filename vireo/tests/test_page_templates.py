"""A source server can outlive a checkout update."""

import os

from jinja2 import FileSystemLoader


def test_running_server_picks_up_changed_page_and_includes(app_and_db, tmp_path):
    app, _ = app_and_db
    templates = tmp_path / "templates"
    templates.mkdir()
    app.jinja_loader = FileSystemLoader(templates)
    page = templates / "library.html"
    controls = templates / "_controls.html"
    page.write_text("Old page {% include '_controls.html' %}", encoding="utf-8")
    controls.write_text("Old controls", encoding="utf-8")
    client = app.test_client()
    assert client.get("/library").text == "Old page Old controls"

    # Advance mtimes explicitly even on filesystems with coarse resolution.
    for path, markup, expected in [
        (controls, "New controls", "Old page New controls"),
        (page, "New page {% include '_controls.html' %}", "New page New controls"),
    ]:
        changed = path.stat().st_mtime + 10
        path.write_text(markup, encoding="utf-8")
        os.utime(path, (changed, changed))
        assert client.get("/library").text == expected
