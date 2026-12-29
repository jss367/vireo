import re
from urllib.parse import quote, urlsplit

import pytest
from playwright.sync_api import expect
from services import keyword_tagging

from e2e.module_pages import import_page_modules


def test_review_page_loads_with_predictions(live_server, page):
    """Review page renders prediction cards for seeded species."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)

    # Wait for JS to fetch /api/predictions and render the card grid
    card = page.locator("[data-pred-id]").first
    card.wait_for(state="visible", timeout=5000)

    cards = page.locator("[data-pred-id]")
    count = cards.count()
    assert count >= 2, f"Expected at least 2 prediction cards, got {count}"


def test_review_page_shows_seeded_species(live_server, page):
    """Review page displays the seeded species names in prediction cards."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)

    # Wait for prediction cards to render
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    # Each card shows species in .card-prediction
    species_elements = page.locator(".card-prediction")
    species_texts = [species_elements.nth(i).text_content() for i in range(species_elements.count())]

    assert any("Red-tailed Hawk" in t for t in species_texts), (
        f"Expected 'Red-tailed Hawk' in prediction cards, got: {species_texts}"
    )
    assert any("American Robin" in t for t in species_texts), (
        f"Expected 'American Robin' in prediction cards, got: {species_texts}"
    )


@pytest.mark.parametrize("species", ["Red-tailed Hawk", "American Robin"])
def test_review_page_shows_relative_scores(live_server, page, species):
    """Review labels model scores as relative evidence for the named species."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)

    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    confidence_elements = page.locator(".card-confidence")
    assert confidence_elements.count() >= 2
    expect(confidence_elements.filter(has_text=f"relative score for {species}").first).to_have_text(
        f"92.00% relative score for {species}"
    )


def test_review_page_title_shows_pending_count(live_server, page):
    """Review page title includes the count of pending predictions."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)

    # Wait for predictions to load and title to update
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    title = page.locator("#title")
    expect(title).to_contain_text("pending")


def test_review_header_leaves_most_of_the_window_to_the_cards(live_server, page):
    """The first card starts in the top 40% of a laptop window, the review
    tools take one line until opened, and the category tabs stay in view
    while the grid scrolls."""
    page.set_viewport_size({"width": 1440, "height": 900})
    page.goto(f"{live_server['url']}/review", timeout=5000)
    first_card = page.locator("[data-pred-id]").first
    first_card.wait_for(state="visible", timeout=5000)

    tools = page.locator(".review-tools").bounding_box()
    assert tools["height"] <= 44, f"closed review tools should be one line: {tools}"
    assert first_card.bounding_box()["y"] <= 360, first_card.bounding_box()

    # Each count lives on its tab; the heading names what is left to do.
    expect(page.locator('#tabs [data-tab="pending"] .count')).to_have_text(
        re.compile(r"^[1-9]\d*$")
    )
    expect(page.locator("#title")).to_contain_text("pending cards")

    # An opened tool takes the row below the others instead of squeezing them.
    explanation = page.locator(".evidence-explanation")
    expect(explanation.locator("p")).to_be_hidden()
    explanation.locator("summary").click()
    expect(explanation.locator("p")).to_be_visible()
    expect(explanation.locator("p")).to_contain_text("within the same model and list")
    assert explanation.bounding_box()["width"] >= 1300
    explanation.locator("summary").click()

    page.locator("#rqEnabled").check()
    expect(page.locator("#rqStorageStatus")).to_be_visible()
    page.locator("#rqEnabled").uncheck()
    expect(page.locator("#rqStorageStatus")).to_be_hidden()

    # Scrolled, the header sits under the navbar rather than behind it.
    page.mouse.wheel(0, 600)
    page.wait_for_function("window.scrollY > 300")
    assert page.evaluate(
        """() => {
          const tab = document.querySelector('#tabs [data-tab="pending"]');
          const box = tab.getBoundingClientRect();
          const top = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2);
          return tab.contains(top);
        }"""
    )


@pytest.mark.parametrize('tool', ['alternatives', 'queue', 'scores'])
def test_expanded_review_tools_follow_the_compact_controls(live_server, page, tool):
    page.set_viewport_size({'width': 1440, 'height': 900})
    page.goto(f"{live_server['url']}/review")
    page.locator('[data-pred-id]').first.wait_for(state='visible')
    selector = {
        'alternatives': '#identityAlternativesPanel',
        'queue': '#reviewQueue',
        'scores': '.evidence-explanation',
    }[tool]
    expanded = page.locator(selector)
    if tool == 'queue':
        expanded.locator('#rqEnabled').check()
    else:
        expanded.locator(':scope > summary').click()
    assert page.evaluate('''selector => {
      const expanded = document.querySelector(selector).getBoundingClientRect();
      const compact = Array.from(document.querySelector('.review-tools').children)
        .filter(node => !node.matches('details[open], .review-queue:has(#rqEnabled:checked)'));
      return compact.every(node => node.getBoundingClientRect().bottom <= expanded.top);
    }''', selector), 'expanded tools must follow every compact control'


@pytest.mark.parametrize('width', [1440, 768])
@pytest.mark.parametrize('tool', ['alternatives', 'queue', 'scores'])
def test_review_tool_tab_order_matches_visual_order(live_server, page, width, tool):
    page.set_viewport_size({'width': width, 'height': 900})
    page.goto(f"{live_server['url']}/review")
    page.locator('[data-pred-id]').first.wait_for(state='visible')
    selectors = {
        'alternatives': '#identityAlternativesPanel > summary',
        'queue': '#rqEnabled',
        'scores': '.evidence-explanation > summary',
    }
    entry = page.locator(selectors[tool])
    entry.focus()
    page.keyboard.press('Space' if tool == 'queue' else 'Enter')
    expect(entry).to_be_focused()
    ordered = page.evaluate('''selectors => Object.values(selectors).sort((a, b) => {
      const left = document.querySelector(a).getBoundingClientRect();
      const right = document.querySelector(b).getBoundingClientRect();
      return Math.abs(left.y - right.y) > 5 ? left.y - right.y : left.x - right.x;
    })''', selectors)
    page.locator(ordered[0]).focus()
    for selector in ordered[1:]:
        page.keyboard.press('Tab')
        expect(page.locator(selector)).to_be_focused()


@pytest.mark.parametrize('width', [1440, 768])
def test_restored_queue_and_closing_tool_keep_focus_order(live_server, page, width):
    page.set_viewport_size({'width': width, 'height': 900})
    page.goto(f"{live_server['url']}/review")
    page.locator('[data-pred-id]').first.wait_for(state='visible')
    page.locator('#rqEnabled').check()
    page.reload()
    expect(page.locator('#rqEnabled')).to_be_checked()
    page.locator('[data-pred-id]').first.wait_for(state='visible')
    page.locator('#identityAlternativesPanel > summary').focus()
    page.keyboard.press('Tab')
    expect(page.locator('.evidence-explanation > summary')).to_be_focused()
    page.keyboard.press('Tab')
    expect(page.locator('#rqEnabled')).to_be_focused()
    page.keyboard.press('Space')
    expect(page.locator('#rqEnabled')).not_to_be_checked()
    expect(page.locator('#rqEnabled')).to_be_focused()
    page.keyboard.press('Tab')
    expect(page.locator('.evidence-explanation > summary')).to_be_focused()


def test_review_photo_size_slider_resizes_and_persists(live_server, page):
    """Review cards follow the photo-size control and retain its value."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    slider = page.locator("#thumbSizeSlider")
    expect(slider).to_be_visible()
    expect(slider).to_have_value("400")
    expect(page.locator("#thumbSizeVal")).to_have_text("400px")
    initial_width = page.locator("[data-pred-id]").first.bounding_box()["width"]

    slider.evaluate(
        """el => {
            el.value = '240';
            el.dispatchEvent(new Event('input', { bubbles: true }));
        }"""
    )

    expect(page.locator("#thumbSizeVal")).to_have_text("240px")
    assert page.locator("#grid").evaluate(
        "el => el.style.getPropertyValue('--card-width')"
    ) == "240px"
    assert page.locator("[data-pred-id]").first.bounding_box()["width"] < initial_width

    page.reload()
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)
    expect(slider).to_have_value("240")
    expect(page.locator("#thumbSizeVal")).to_have_text("240px")
    assert page.locator("#grid").evaluate(
        "el => el.style.getPropertyValue('--card-width')"
    ) == "240px"


def test_review_sort_persists_across_navigation(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    page.locator("#sortSelect").select_option("confidence_asc")
    page.goto(f"{url}/dashboard")
    page.goto(f"{url}/review", timeout=5000)
    page.locator("[data-pred-id]").first.wait_for(state="visible", timeout=5000)

    expect(page.locator("#sortSelect")).to_have_value("confidence_asc")


def test_history_undo_refreshes_review_prediction_state(live_server, page):
    """Undo from the shared History panel must refresh Review's local state."""
    url = live_server["url"]
    page.goto(f"{url}/review", timeout=5000)

    card = page.locator(".card[data-pred-id]").first
    card.wait_for(state="visible", timeout=5000)
    pred_id = card.get_attribute("data-pred-id")

    with page.expect_response(
        lambda response: (
            f"/api/predictions/{pred_id}/accept" in response.url
            and response.status == 200
        )
    ):
        card.locator(".btn-accept").click()
    expect(card).to_have_class(re.compile(r"\baccepted\b"))

    with page.expect_response(
        lambda response: (
            urlsplit(response.url).path == "/api/predictions"
            and response.status == 200
        )
    ):
        page.evaluate("window.doUndo()")

    expect(card).not_to_have_class(re.compile(r"\baccepted\b"))
    expect(card.locator(".btn-accept")).to_be_visible()


def test_review_photo_deep_link_pill_sits_under_controls_and_clears(live_server, page):
    """``/review?photo_id=N`` (Browse's ambiguous-prediction handoff) narrows
    the queue to one photo under a "Showing one photo from Browse" pill.

    The pill once anchored on a ``.toolbar`` Review doesn't have, so it was
    appended to the end of ``<body>``, where it sat behind the bottom-panel
    toggle and a real click on "show all ×" never reached it: the user was
    stuck in the one-photo view. It must sit between the action bar and the
    grid, and a real (unforced) click must bring the full queue back.
    """
    url = live_server["url"]
    photo_id = live_server["data"]["photos"][0]
    page.goto(f"{url}/review?photo_id={photo_id}", timeout=5000)

    cards = page.locator(".card[data-pred-id]")
    cards.first.wait_for(state="visible", timeout=5000)
    expect(cards).to_have_count(1)

    pill = page.locator("#photoFilterPill")
    expect(pill).to_be_visible()
    expect(pill).to_contain_text("Showing one photo from Browse")

    bar_box = page.locator("#reviewBar").bounding_box()
    pill_box = pill.bounding_box()
    grid_box = page.locator("#grid").bounding_box()
    assert bar_box["y"] + bar_box["height"] <= pill_box["y"] + 1, (
        f"pill {pill_box} should sit below the action bar {bar_box}"
    )
    assert pill_box["y"] + pill_box["height"] <= grid_box["y"] + 1, (
        f"pill {pill_box} should sit above the grid {grid_box}, not after it"
    )

    page.locator("#photoFilterClear").click()

    expect(pill).to_have_count(0)
    expect(cards).to_have_count(len(live_server["data"]["photos"]))
    assert "photo_id" not in page.url


@pytest.mark.parametrize("fingerprint", [
    "normal-fingerprint-that-is-truncated",
    "<img src=x>",
    "&lt;b&gt;",
])
def test_review_fingerprint_deep_link_is_literal_text_and_clears(
    live_server, page, fingerprint,
):
    """URL-supplied fingerprints are text, and clearing keeps the photo scope."""
    photo_id = live_server["data"]["photos"][0]
    page.goto(
        f"{live_server['url']}/review?photo_id={photo_id}"
        f"&labels_fingerprint={quote(fingerprint, safe='')}",
        timeout=5000,
    )

    pill = page.locator("#fpFilterPill")
    expect(pill).to_be_visible()
    expect(pill.locator("code")).to_have_text(fingerprint[:12])
    expect(pill.locator("code > *")).to_have_count(0)
    assert pill.evaluate("el => el.parentElement.id") == "reviewFilterPills"

    page.locator("#fpFilterClear").click()

    expect(pill).to_have_count(0)
    assert "labels_fingerprint" not in page.url
    assert f"photo_id={photo_id}" in page.url
    import_page_modules(page, "review", ["state"])
    assert page.evaluate("pageModules.state.state.currentLabelsFingerprint") is None
    expect(page.locator(".card[data-pred-id]")).to_have_count(1)


def test_second_subject_card_is_not_shown_as_disagreeing(live_server, page):
    """A photo tagged with one bird's species shows the other bird's
    prediction as new, not as disagreeing with the first bird (#1298)."""
    from services import photo_ingest

    db = live_server["db"]
    folder_id = db.folders.tree()[0]["id"]
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename="redshank-egret.jpg", extension=".jpg",
        file_size=100, file_mtime=1.0,
    )
    redshank_det, egret_det = db.detections.save(
        photo_id,
        [{"box": {"x": x, "y": 0.1, "w": 0.3, "h": 0.3},
          "confidence": 0.9, "category": "animal"} for x in (0.1, 0.6)],
        detector_model="MDV6",
    )
    db.predictions.add(redshank_det, "Spotted Redshank", 0.9, "bioclip",
                      labels_fingerprint="fp1")
    db.predictions.add(egret_det, "Little Egret", 0.9, "bioclip",
                      category="disagreement", labels_fingerprint="fp1")
    db.commit()
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add("Spotted Redshank", is_species=True))
    db.commit()
    egret = db.conn.execute(
        "SELECT id FROM predictions WHERE detection_id = ?", (egret_det,),
    ).fetchone()["id"]

    page.goto(f"{live_server['url']}/review", timeout=5000)
    card = page.locator(f'[data-pred-id="{egret}"]')
    card.wait_for(state="visible", timeout=5000)

    expect(card.locator(".badge-new")).to_have_text("new")
    expect(card.locator(".badge-disagreement")).to_have_count(0)
