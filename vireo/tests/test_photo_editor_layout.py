import re


def test_photo_editor_layout_uses_available_image_width(client_with_photo):
    app, _db, photo_id = client_with_photo
    html = app.test_client().get(f"/edit/{photo_id}").get_data(as_text=True)

    image_style = re.search(r"#editorImg\s*\{([^}]+)\}", html)
    assert image_style is not None
    assert re.search(r"(?:^|;)\s*max-width:\s*100%\s*;", image_style.group(1))
    assert "100vw - 700px" not in html
    assert "grid-template-columns: minmax(360px, 1fr) 340px;" in html
    panel = html.split('<aside class="editor-panel">', 1)[1].split("</aside>", 1)[0]
    assert panel.index(">Adjustments</div>") < panel.index(">Transform</div>")
    assert "history-panel" not in panel
    assert 'id="editorVersions"' not in panel
    assert 'id="editorExports"' not in panel
    assert panel.index('id="presetSelect"') < panel.index('data-section="adjustments"')
    assert '<details class="panel-band editor-presets">' in panel
    bands = panel.split('<div class="panel-band">')
    histogram = next(i for i, band in enumerate(bands) if 'id="histogramCanvas"' in band)
    assert 'data-section="tone_curve"' in bands[histogram + 1]

    stage = html.split('<section class="editor-stage">', 1)[1].split("</section>", 1)[0]
    history = re.search(r'<details\b[^>]*class="history-panel"[^>]*>', stage)
    assert history is not None
    assert not re.search(r"\bopen(?:\s|=|>)", history.group(0))
    details = stage[history.end():stage.index("</details>", history.end())]
    assert "Edit History" in details.split("</summary>", 1)[0]
    assert 'id="historyList"' in details
    assert html.count('id="historyList"') == 1


def test_section_toggles_match_recipe_groups(client_with_photo):
    from edit_recipe import ADJUSTMENT_SECTIONS

    app, _db, photo_id = client_with_photo
    html = app.test_client().get(f"/edit/{photo_id}").get_data(as_text=True)
    sections = re.findall(r'data-section="([^"]+)" data-keys="([^"]*)"', html)
    assert len(sections) == len(ADJUSTMENT_SECTIONS) + 1
    assert {name: set(keys.split()) for name, keys in sections} == {
        **{name: set(keys) for name, keys in ADJUSTMENT_SECTIONS.items()},
        "local": set(),
    }
