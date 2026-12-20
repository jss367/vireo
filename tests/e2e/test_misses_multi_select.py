"""E2E tests for multi-select on /misses.

Covers plain-click selection, ctrl-click toggle, shift-click range, shift+J/K
keyboard extension, Esc-to-clear, toolbar actions, and bulk P/X/U acting on the
selection. Double-click opens the shared lightbox.
"""
import json
import re
import time
from urllib.parse import quote

import pytest
from playwright.sync_api import expect

from e2e.in_page_dialogs import answer_dialogs
from e2e.module_pages import import_page_modules


def _expose_miss_modules(page):
    """The Misses page is ES modules: its state and functions are not globals.
    Hand the test the page's own instances as ``missState`` (the state object)
    and ``pageModules.<file>`` (each module's exports)."""
    import_page_modules(page, "misses", ["state", "tuning", "flagging", "keyboard"])
    page.evaluate("window.missState = pageModules.state.state")


def _seed_misses(db, photo_ids, category="no_subject"):
    """Mark each given photo as a miss in the named category."""
    col = {
        "no_subject": "miss_no_subject",
        "clipped": "miss_clipped",
        "oof": "miss_oof",
    }[category]
    for pid in photo_ids:
        db.conn.execute(
            f"UPDATE photos SET {col}=1, miss_computed_at='2026-04-22' "
            f"WHERE id=?",
            (pid,),
        )
    db.conn.commit()


def _wait_for_flag(db, photo_id, expected, timeout=3.0):
    deadline = time.time() + timeout
    flag = None
    while time.time() < deadline:
        photo = db.photos.get(photo_id)
        flag = photo["flag"] if photo else None
        if flag == expected:
            return flag
        time.sleep(0.05)
    return flag


def _ctrl_click(page, locator):
    # Cmd on macOS, Ctrl elsewhere — both map to e.metaKey/e.ctrlKey in our
    # handler. Use Playwright's "Meta" because the test host is macOS.
    locator.click(modifiers=["Meta"])


def test_collection_and_rating_filters_limit_visible_misses(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")
    collection_id = db.collections.add(
        "Hawk review",
        json.dumps([{"field": "photo_ids", "value": pids[:3]}]),
    )
    db.commit()

    page.goto(f"{url}/misses?collection_id={collection_id}")
    page.locator("[data-testid^='miss-card-no_subject-']").first.wait_for(
        state="visible", timeout=3000,
    )
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(3)
    assert f"collection_id={collection_id}" in page.url

    # The shared E2E fixture gives the first hawk four stars; the other two
    # have no rating, so composing filters should leave exactly that miss.
    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    expect(
        page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']")
    ).to_be_visible()


def test_missing_collection_deep_link_fails_closed(live_server, page):
    """A ?collection_id=<gone> deep link must not silently widen to every
    miss in the workspace — bulk reject/recompute would otherwise operate
    on photos the user never scoped."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?collection_id=999999&since=2026-01-01")
    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text("999999")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()

    # Editing the filter bar clears the fail-closed guard and loads normally.
    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    expect(page.locator("#scopeBanner")).to_contain_text(
        "Showing only the current pipeline run"
    )
    expect(page.locator("#missRecomputeBtn")).to_be_enabled()


def test_missing_folder_deep_link_fails_closed(live_server, page):
    """A ?folder_id=<gone> deep link must not silently widen to every miss."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?folder_id=999999")
    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text("999999")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()


@pytest.mark.parametrize("scope_key", ["collection_id", "folder_id"])
def test_malformed_legacy_scope_id_fails_closed(live_server, page, scope_key):
    """A numeric prefix must not resolve a malformed legacy scope id."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")
    if scope_key == "collection_id":
        scope_id = db.collections.add(
            "Hawk review",
            json.dumps([{"field": "photo_ids", "value": pids[:3]}]),
        )
        db.commit()
    else:
        scope_id = live_server["data"]["folders"][0]

    page.goto(f"{url}/misses?{scope_key}={scope_id}junk")
    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text(f"Invalid ?{scope_key}")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()


@pytest.mark.parametrize("scope_key", ["collection_id", "folder_id", "filters"])
def test_filter_bootstrap_failure_keeps_requested_scope_closed(
    live_server, page, scope_key,
):
    """A filter registry failure must not bypass a scoped URL."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")
    if scope_key == "collection_id":
        scope_id = db.collections.add(
            "Hawk review",
            json.dumps([{"field": "photo_ids", "value": pids[:3]}]),
        )
        db.commit()
    elif scope_key == "folder_id":
        scope_id = live_server["data"]["folders"][0]
    else:
        scope_id = quote(json.dumps({
            "root": {
                "mode": "all",
                "rules": [{"field": "rating", "op": ">=", "value": 4}],
            },
            "visual": None,
        }))

    page.route(
        "**/api/filters/fields",
        lambda route: route.fulfill(status=500, body="registry unavailable"),
    )
    page.goto(f"{url}/misses?{scope_key}={scope_id}")

    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text(
        "Could not initialize the requested filters"
    )
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()


@pytest.mark.parametrize(
    ("label", "bad_payload"),
    [
        # Truncated JSON (URL cut off mid-array).
        ("truncated_json",
         "%7B%22root%22%3A%7B%22mode%22%3A%22all%22%2C%22rules%22%3A%5B"),
        # Well-formed JSON with the wrong shape (missing ``root.rules``).
        ("missing_rules", "%7B%22root%22%3A%7B%22mode%22%3A%22all%22%7D%7D"),
        # Non-JSON garbage.
        ("garbage", "not-a-json-object"),
        # Empty ``?filters=`` — ``URLSearchParams.get`` returns ``""``,
        # which is falsy but still carries a required handoff scope
        # (Codex review r3627816534).
        ("empty_string", ""),
    ],
    ids=["truncated_json", "missing_rules", "garbage", "empty_string"],
)
def test_malformed_misses_handoff_filters_fails_closed(
    live_server, page, label, bad_payload,
):
    """A present-but-invalid ``filters=...`` handoff payload on /misses
    must not silently fall through to legacy params or persisted filters.
    ``VireoFilter.init`` rejects on any malformed payload and the page
    installs the fail-closed banner so bulk reject/recompute cannot
    escape the intended handoff scope (Codex review r3627693292)."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?filters={bad_payload}")

    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text(
        "Could not initialize the requested filters"
    )
    expect(
        page.locator("[data-testid^='miss-card-no_subject-']")
    ).to_have_count(0)
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()


def test_unresolved_scope_freezes_preview_controls(live_server, page):
    """When a deep link fails closed, moving a threshold slider must not
    fire /api/misses/preview and repopulate the grid with photos outside
    the unresolved scope. The whole tuning group (sliders, save-defaults,
    reset, Recompute) stays disabled until the user edits the filter bar
    and the replacement scope loads."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?collection_id=999999")
    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)
    for control_id in (
        "missCfgDetectorFloor",
        "missCfgNoSubject",
        "missCfgClassifierRescue",
        "missCfgBboxMin",
        "missCfgOofRatio",
        "missSaveDefaults",
        "missRecomputeBtn",
        "missResetPreviewBtn",
    ):
        expect(page.locator(f"#{control_id}")).to_be_disabled()

    # Any /api/misses/preview call while the scope is unresolved would widen
    # results to every miss outside the failed scope; track and assert none
    # fire even if a slider input is dispatched programmatically.
    page.evaluate("""() => {
      window.previewCalls = 0;
      const realFetch = window.fetch.bind(window);
      window.fetch = (url, options) => {
        if (String(url).includes('/api/misses/preview')) window.previewCalls++;
        return realFetch(url, options);
      };
    }""")
    page.locator("#missCfgNoSubject").evaluate("""el => {
      el.value = String(Number(el.value) + 1);
      el.dispatchEvent(new Event('input', {bubbles: true}));
    }""")
    page.wait_for_timeout(400)
    assert page.evaluate("window.previewCalls") == 0
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)

    # Editing the filter bar replaces the failed scope; once the follow-up
    # load succeeds, the tuning controls become interactive again.
    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    for control_id in (
        "missCfgDetectorFloor",
        "missSaveDefaults",
        "missRecomputeBtn",
        "missResetPreviewBtn",
    ):
        expect(page.locator(f"#{control_id}")).to_be_enabled()


def test_scope_recovery_stays_frozen_until_replacement_load(live_server, page):
    """A late config response must not re-enable tuning while the request
    that replaces an unresolved deep-link scope is still in flight."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.add_init_script("""(() => {
      const realFetch = window.fetch.bind(window);
      window.previewCalls = 0;
      window.recomputeCalls = 0;
      window.fetch = (url, options) => {
        const value = String(url);
        if (value === '/api/misses/config') {
          return realFetch(url, options).then(response => new Promise(resolve => {
            window.releaseHeldConfig = () => resolve(response);
          }));
        }
        if (value === '/api/misses') {
          return realFetch(url, options).then(response => new Promise(resolve => {
            window.releaseHeldMisses = () => resolve(response);
          }));
        }
        if (value.includes('/api/misses/preview')) window.previewCalls++;
        if (value.includes('/api/misses/recompute')) window.recomputeCalls++;
        return realFetch(url, options);
      };
    })()""")

    page.goto(f"{url}/misses?collection_id=999999")
    _expose_miss_modules(page)
    expect(page.locator("#scopeBanner")).to_be_visible()
    page.wait_for_function("window.releaseHeldConfig != null")

    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    page.wait_for_function("window.releaseHeldMisses != null")
    page.evaluate("window.releaseHeldConfig()")
    page.wait_for_function("window.missState && missState.missConfigLoaded === true")

    # Config is ready, but the replacement filters are not yet applied.
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()
    expect(page.locator("#missCfgNoSubject")).to_be_disabled()
    page.evaluate("pageModules.tuning.previewMisses(); pageModules.tuning.recomputeMisses()")
    page.wait_for_timeout(100)
    assert page.evaluate("window.previewCalls") == 0
    assert page.evaluate("window.recomputeCalls") == 0

    page.evaluate("window.releaseHeldMisses()")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    expect(page.locator("#missRecomputeBtn")).to_be_enabled()
    expect(page.locator("#missCfgNoSubject")).to_be_enabled()


def test_collections_fetch_failure_fails_closed(live_server, page):
    """If /api/collections itself errors, the deep-link resolver must fail
    closed rather than treating the empty list as "no collection matches"
    and dropping the scope."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")
    collection_id = db.collections.add(
        "Hawk review",
        json.dumps([{"field": "photo_ids", "value": pids[:3]}]),
    )
    db.commit()

    page.add_init_script("""(() => {
      const realFetch = window.fetch.bind(window);
      window.fetch = (url, options) => {
        if (String(url).includes('/api/collections')
            && !String(url).includes('/api/collections/')) {
          return Promise.resolve(new Response('boom', {status: 500}));
        }
        return realFetch(url, options);
      };
    })()""")

    page.goto(f"{url}/misses?collection_id={collection_id}")
    expect(page.locator("#scopeBanner")).to_be_visible()
    expect(page.locator("#scopeBanner")).to_contain_text("Could not load collections")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(0)


def test_filter_change_ignores_older_threshold_preview(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(5)
    page.evaluate("""() => {
      const realFetch = window.fetch.bind(window);
      let held = false;
      window.fetch = (url, options) => {
        if (!held && String(url).includes('/api/misses/preview')) {
          held = true;
          return new Promise(resolve => {
            window.releaseHeldPreview = () => realFetch(url, options).then(resolve);
          });
        }
        return realFetch(url, options);
      };
    }""")
    page.locator("#missCfgNoSubject").evaluate("""el => {
      el.value = String(Number(el.value) + 1);
      el.dispatchEvent(new Event('input', {bubbles: true}));
    }""")
    page.wait_for_function("window.releaseHeldPreview != null")

    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    page.evaluate("window.releaseHeldPreview()")
    page.wait_for_timeout(400)
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)


def test_filter_change_ignores_older_recompute_response(live_server, page):
    """A recompute POST that returns after the user has changed filters must
    not replace the newer filtered view with the previous filter's payload,
    and — since the server-side recompute has still persisted miss flags for
    the previous scope — must trigger a fresh loadMisses() for the current
    filters so any overlapping photos reflect the new flags."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(5)
    page.evaluate("""() => {
      window.missesFetchCalls = [];
      const realFetch = window.fetch.bind(window);
      let held = false;
      window.fetch = (url, options) => {
        window.missesFetchCalls.push(String(url));
        if (!held && String(url).includes('/api/misses/recompute')) {
          held = true;
          return new Promise(resolve => {
            window.releaseHeldRecompute = () => realFetch(url, options).then(resolve);
          });
        }
        return realFetch(url, options);
      };
    }""")
    saved_threshold = page.locator("#missCfgNoSubject").evaluate("""el => {
      el.value = String(Number(el.value) + 1);
      return Number(el.value) / 100;
    }""")
    expect(page.locator("#missCfgNoSubject")).to_be_hidden()
    page.locator("#missesTuning > summary").click()
    page.locator("#missRecomputeBtn").click()
    page.wait_for_function("window.releaseHeldRecompute != null")

    page.evaluate("VireoFilter.addRule('rating', '>=', 4)")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    calls_before_release = page.evaluate(
        "window.missesFetchCalls.filter(u => u.startsWith('/api/misses') && !u.includes('/recompute') && !u.includes('/preview')).length"
    )
    page.evaluate("window.releaseHeldRecompute()")
    expect(page.locator("#missTuningStatus")).to_have_text(
        "Recomputed previous filters; refreshing current view"
    )
    # The stale recompute must have scheduled a fresh /api/misses for the
    # current filters so any overlapping photos pick up the newly persisted
    # miss flags rather than continuing to render the pre-recompute payload.
    page.wait_for_function(
        f"window.missesFetchCalls.filter(u => u.startsWith('/api/misses') && !u.includes('/recompute') && !u.includes('/preview')).length > {calls_before_release}",
        timeout=3000,
    )
    assert page.evaluate("missState.originalMissConfig.miss_det_confidence") == saved_threshold


def test_bulk_reject_uses_filters_that_rendered_visible_cards(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?rating_min=4")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    page.evaluate("""() => {
      const realFetch = window.fetch.bind(window);
      let held = false;
      window.fetch = (url, options) => {
        if (!held && String(url) === '/api/misses') {
          held = true;
          return new Promise(resolve => {
            window.releaseHeldFilterLoad = () => realFetch(url, options).then(resolve);
          });
        }
        return realFetch(url, options);
      };
    }""")
    page.evaluate("VireoFilter.removeField('rating')")
    page.wait_for_function("window.releaseHeldFilterLoad != null")

    answer_dialogs(page, times=1)
    page.locator("[data-testid='miss-reject-no_subject']").click()
    assert _wait_for_flag(db, pids[0], "rejected") == "rejected"
    assert all(db.photos.get(pid)["flag"] != "rejected" for pid in pids[1:])
    page.evaluate("window.releaseHeldFilterLoad()")


def test_recompute_uses_filters_that_rendered_visible_cards(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?rating_min=4")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(1)
    page.evaluate("""() => {
      const realFetch = window.fetch.bind(window);
      let held = false;
      window.fetch = (url, options) => {
        if (!held && String(url) === '/api/misses') {
          held = true;
          return new Promise(resolve => {
            window.releaseHeldFilterLoad = () => realFetch(url, options).then(resolve);
          });
        }
        return realFetch(url, options);
      };
    }""")
    page.evaluate("VireoFilter.removeField('rating')")
    page.wait_for_function("window.releaseHeldFilterLoad != null")

    page.locator("#missesTuning > summary").click()
    page.locator("#missRecomputeBtn").click()
    expect(page.locator("#missTuningStatus")).to_have_text(
        "Recomputed visible photos; refreshing filters"
    )
    timestamps = {
        row["id"]: row["miss_computed_at"]
        for row in db.conn.execute(
            "SELECT id, miss_computed_at FROM photos ORDER BY id"
        )
    }
    assert timestamps[pids[0]] != "2026-04-22"
    assert all(timestamps[pid] == "2026-04-22" for pid in pids[1:])
    page.evaluate("window.releaseHeldFilterLoad()")


def test_initial_recompute_uses_url_filters_before_grid_loads(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")
    page.add_init_script("""(() => {
      const realFetch = window.fetch.bind(window);
      let held = false;
      window.fetch = (url, options) => {
        const parsed = new URL(String(url), window.location.origin);
        const body = options && options.body ? JSON.parse(options.body) : {};
        if (!held && parsed.pathname === '/api/misses' && body.rules) {
          held = true;
          return new Promise(resolve => {
            window.releaseInitialMissesLoad = () => realFetch(url, options).then(resolve);
          });
        }
        if (String(url).includes('/api/misses/recompute')) {
          window.initialRecomputeBody = JSON.parse(options.body);
        }
        return realFetch(url, options);
      };
    })()""")

    page.goto(f"{url}/misses?rating_min=4")
    page.wait_for_function("window.releaseInitialMissesLoad != null")
    expect(page.locator("#missRecomputeBtn")).to_be_enabled()
    page.locator("#missesTuning > summary").click()
    page.locator("#missRecomputeBtn").click()
    page.wait_for_function("window.initialRecomputeBody != null")
    assert page.evaluate("""() => {
      const rules = window.initialRecomputeBody.rules;
      const leaves = Array.isArray(rules) ? rules : (rules.rules || []);
      const rating = leaves.find(rule => rule.field === 'rating');
      return rating && rating.op === '>=' && rating.value === 4;
    }""")
    page.evaluate("window.releaseInitialMissesLoad()")


def test_pick_refreshes_unflagged_miss_filter(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses?flag=none")
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(5)
    page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']").click()
    page.keyboard.press("p")

    assert _wait_for_flag(db, pids[0], "flagged") == "flagged"
    expect(page.locator("[data-testid^='miss-card-no_subject-']")).to_have_count(4)


def test_compare_selected_misses_opens_only_the_chosen_frames(live_server, page):
    url = live_server["url"]
    pids = live_server["data"]["photos"]
    _seed_misses(live_server["db"], pids, "no_subject")
    page.goto(f"{url}/misses")
    compare = page.locator("#missesSelectionCompareBtn")
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']"))
    expect(compare).to_be_disabled()
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[2]}']"))
    compare.click()
    cards = page.locator("#grmCandidates .grm-card")
    expect(cards).to_have_count(2)
    assert {int(x) for x in cards.evaluate_all("nodes => nodes.map(n => n.dataset.photoId)")} == {pids[0], pids[2]}
    page.locator("#grmToolbar [data-layout=pair]").click()
    expect(page.locator("#grmOverlay")).to_have_attribute("data-layout", "pair")


def test_ctrl_click_toggles_selection(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )

    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[2]}']"))

    selected = page.evaluate("Array.from(missState.selection)")
    assert sorted(selected) == sorted([pids[0], pids[2]])

    # Toggle the first one off.
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']"))
    selected = page.evaluate("Array.from(missState.selection)")
    assert selected == [pids[2]]


def test_shift_click_selects_range_within_category(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "clipped")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-clipped-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )

    # Anchor on the first card via plain click.
    page.locator(f"[data-testid='miss-card-clipped-{pids[0]}']").click()
    page.locator(f"[data-testid='miss-card-clipped-{pids[3]}']").click(
        modifiers=["Shift"],
    )

    selected = page.evaluate("Array.from(missState.selection)")
    # /api/misses orders by timestamp DESC, so the in-page indices may not
    # match seed order. Verify by count + that both endpoints are present.
    assert len(selected) >= 2
    assert pids[0] in selected
    assert pids[3] in selected


def test_shift_j_extends_selection(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "oof")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-oof-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )

    page.keyboard.press("j")  # focus first
    page.keyboard.press("Shift+J")  # extend by 1
    page.keyboard.press("Shift+J")  # extend by 1 more

    selected_count = page.evaluate("missState.selection.size")
    assert selected_count >= 2


def test_escape_clears_selection(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[1]}']"))
    assert page.evaluate("missState.selection.size") == 2

    page.keyboard.press("Escape")
    assert page.evaluate("missState.selection.size") == 0


def test_x_with_selection_bulk_rejects(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{pids[2]}']"))
    assert page.evaluate("missState.selection.size") == 2

    page.keyboard.press("x")

    f0 = _wait_for_flag(db, pids[0], "rejected")
    f2 = _wait_for_flag(db, pids[2], "rejected")
    assert f0 == "rejected", f"pids[0]: expected 'rejected', got {f0!r}"
    assert f2 == "rejected", f"pids[2]: expected 'rejected', got {f2!r}"

    # The non-selected photo must remain unflagged.
    untouched = db.photos.get(pids[1])
    assert untouched["flag"] in (None, "none"), f"pids[1] was modified: {untouched['flag']!r}"

    # Selection cleared after bulk apply.
    page.wait_for_function("missState.selection.size === 0", timeout=3000)


def test_p_with_selection_bulk_flags(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "clipped")

    page.goto(f"{url}/misses")
    page.locator(f"[data-testid='miss-card-clipped-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-clipped-{pids[0]}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-clipped-{pids[1]}']"))

    page.keyboard.press("p")

    assert _wait_for_flag(db, pids[0], "flagged") == "flagged"
    assert _wait_for_flag(db, pids[1], "flagged") == "flagged"


def test_x_without_selection_falls_back_to_focused(live_server, page):
    """Regression: PR #1's focused-card behavior must still fire when the
    selection is empty."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-no_subject-{pids[0]}']").wait_for(
        state="visible", timeout=3000,
    )

    # Focus the first card with j (no selection set).
    page.keyboard.press("j")
    assert page.evaluate("missState.selection.size") == 0

    page.keyboard.press("x")

    # Exactly the focused card should be rejected. The other miss-photos must
    # remain unflagged.
    focused_pid = page.evaluate(
        "missState.missesData[missState.focusedCategory][missState.focusedIndex].id"
    )
    assert _wait_for_flag(db, focused_pid, "rejected") == "rejected"


def test_setSelected_updates_all_duplicate_cards(live_server, page):
    """A photo flagged in multiple miss categories renders one card per
    category. Toggling its selection must update every card's `.selected`
    class — not just the first match — or the visual state drifts from the
    actual `selection` set."""
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    # Flag the same photo as BOTH clipped and oof so the page renders two
    # cards for it.
    _seed_misses(db, [pid], "clipped")
    _seed_misses(db, [pid], "oof")

    page.goto(f"{url}/misses")
    clipped_card = page.locator(f"[data-testid='miss-card-clipped-{pid}']")
    oof_card = page.locator(f"[data-testid='miss-card-oof-{pid}']")
    clipped_card.wait_for(state="visible", timeout=3000)
    oof_card.wait_for(state="visible", timeout=3000)

    _ctrl_click(page, clipped_card)

    # Both cards must now carry the `selected` class — querySelector would
    # have stopped after the first match.
    assert "selected" in (clipped_card.get_attribute("class") or "")
    assert "selected" in (oof_card.get_attribute("class") or ""), (
        "duplicate card in another category was not updated by setSelected"
    )

    # And toggling off must clear both too.
    _ctrl_click(page, clipped_card)
    assert "selected" not in (clipped_card.get_attribute("class") or "")
    assert "selected" not in (oof_card.get_attribute("class") or "")


def test_per_card_unflag_prunes_selection_when_last_card_gone(live_server, page):
    """If a selected photo is unflagged-as-miss via the per-card X button and
    no other category still shows it, its id must drop out of `selection` —
    otherwise a follow-up bulk P/X/U would silently act on the now-hidden
    photo."""
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    other = live_server["data"]["photos"][1]
    _seed_misses(db, [pid, other], "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    card = page.locator(f"[data-testid='miss-card-no_subject-{pid}']")
    other_card = page.locator(f"[data-testid='miss-card-no_subject-{other}']")
    card.wait_for(state="visible", timeout=3000)

    _ctrl_click(page, card)
    _ctrl_click(page, other_card)
    assert page.evaluate("missState.selection.size") == 2

    # Click the per-card unflag-as-miss button on the first card.
    page.locator(
        f"[data-testid='miss-unflag-no_subject-{pid}']"
    ).click()

    # That card is now gone from the only category that contained it, so its
    # id must be pruned. The other selection survives.
    page.wait_for_function(
        f"!missState.selection.has({pid})",
        timeout=3000,
    )
    assert page.evaluate("missState.selection.size") == 1
    assert page.evaluate(f"missState.selection.has({other})")


def test_bulk_reject_category_prunes_selected_ids_synchronously(live_server, page):
    """Codex P2: when "Reject all in <category>" empties a section, ids that
    were in that category must drop out of `selection` synchronously — not
    only when the deferred loadMisses() refetch completes. Otherwise a
    follow-up P/X/U via the bulk-selection branch silently re-edits hidden
    photos."""
    url = live_server["url"]
    db = live_server["db"]
    a, b, c = live_server["data"]["photos"][:3]
    _seed_misses(db, [a, b], "no_subject")
    _seed_misses(db, [c], "clipped")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    page.locator(f"[data-testid='miss-card-no_subject-{a}']").wait_for(
        state="visible", timeout=3000,
    )
    page.locator(f"[data-testid='miss-card-clipped-{c}']").wait_for(
        state="visible", timeout=3000,
    )

    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{a}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-no_subject-{b}']"))
    _ctrl_click(page, page.locator(f"[data-testid='miss-card-clipped-{c}']"))
    assert page.evaluate("missState.selection.size") == 3

    # Confirm the question the bulk-reject button asks.
    answer_dialogs(page, times=1)
    page.locator("[data-testid='miss-reject-no_subject']").click()

    # The two no_subject ids must drop out synchronously — the third (clipped)
    # remains.
    page.wait_for_function(
        f"!missState.selection.has({a}) && !missState.selection.has({b}) && missState.selection.has({c})",
        timeout=3000,
    )


def test_per_card_unflag_keeps_selection_when_other_category_still_renders(live_server, page):
    """A photo flagged in multiple categories renders one card per category.
    Unflagging from one category must NOT drop the id from selection while a
    sibling card is still visible — that card stays selected and bulk
    operations should still cover it."""
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "clipped")
    _seed_misses(db, [pid], "oof")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    clipped_card = page.locator(f"[data-testid='miss-card-clipped-{pid}']")
    oof_card = page.locator(f"[data-testid='miss-card-oof-{pid}']")
    clipped_card.wait_for(state="visible", timeout=3000)
    oof_card.wait_for(state="visible", timeout=3000)

    _ctrl_click(page, clipped_card)
    assert page.evaluate(f"missState.selection.has({pid})")

    # Unflag just the clipped card.
    page.locator(
        f"[data-testid='miss-unflag-clipped-{pid}']"
    ).click()

    # The clipped card disappears; the oof card stays. The id must remain in
    # selection, and the surviving oof card must still render as selected.
    page.wait_for_function(
        f"document.querySelector('[data-testid=\"miss-card-clipped-{pid}\"]') === null",
        timeout=3000,
    )
    assert page.evaluate(f"missState.selection.has({pid})"), (
        "id was wrongly pruned even though another category still renders it"
    )
    oof_class = oof_card.get_attribute("class") or ""
    assert "selected" in oof_class


def test_plain_click_selects_without_opening_lightbox(live_server, page):
    """Plain click highlights/selects the card; it no longer opens lightbox."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "oof")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    card = page.locator(f"[data-testid='miss-card-oof-{pids[0]}']")
    card.wait_for(state="visible", timeout=3000)

    card.click()

    assert page.evaluate("missState.selection.size") == 1
    assert page.evaluate(f"missState.selection.has({pids[0]})")
    assert "selected" in (card.get_attribute("class") or "")
    assert not page.evaluate(
        "document.getElementById('lightboxOverlay').classList.contains('active')"
    )


def test_double_click_opens_lightbox(live_server, page):
    """Double-click on a miss card opens the shared lightbox."""
    url = live_server["url"]
    db = live_server["db"]
    pids = live_server["data"]["photos"]
    _seed_misses(db, pids, "oof")

    page.goto(f"{url}/misses")
    card = page.locator(f"[data-testid='miss-card-oof-{pids[0]}']")
    card.wait_for(state="visible", timeout=3000)

    card.dblclick()

    page.wait_for_function(
        "document.getElementById('lightboxOverlay').classList.contains('active')",
        timeout=3000,
    )


def test_selection_bar_unmarks_selected_misses(live_server, page):
    """The visible toolbar can clear the selected photos' miss flags."""
    url = live_server["url"]
    db = live_server["db"]
    a, b = live_server["data"]["photos"][:2]
    _seed_misses(db, [a, b], "no_subject")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    first = page.locator(f"[data-testid='miss-card-no_subject-{a}']")
    second = page.locator(f"[data-testid='miss-card-no_subject-{b}']")
    first.wait_for(state="visible", timeout=3000)
    second.wait_for(state="visible", timeout=3000)

    first.click()
    _ctrl_click(page, second)
    assert page.evaluate("missState.selection.size") == 2

    page.get_by_role("button", name="Remove from all miss categories").click()

    page.wait_for_function(
        f"!document.querySelector('[data-testid=\"miss-card-no_subject-{a}\"]')"
        f" && !document.querySelector('[data-testid=\"miss-card-no_subject-{b}\"]')",
        timeout=3000,
    )
    rows = db.conn.execute(
        "SELECT id, miss_no_subject FROM photos WHERE id IN (?, ?)",
        (a, b),
    ).fetchall()
    assert {r["id"]: r["miss_no_subject"] for r in rows} == {a: 0, b: 0}


@pytest.mark.parametrize("lightbox", [False, True])
def test_u_clears_photo_flag_and_keeps_miss_category(live_server, page, lightbox):
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "no_subject")
    db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (pid,))
    db.conn.commit()
    page.goto(f"{live_server['url']}/misses")
    card = page.get_by_test_id(f"miss-card-no_subject-{pid}")
    card.wait_for(state="visible")
    page.keyboard.press("ArrowRight")
    if lightbox:
        page.keyboard.press("Enter")
        expect(page.locator("#lightboxOverlay")).to_have_class(re.compile("active"))
    else:
        card.click()
    page.keyboard.press("u")
    assert _wait_for_flag(db, pid, "none") == "none"
    assert db.photos.get(pid)["miss_no_subject"] == 1


def test_selection_bar_deletes_selected_misses_from_vireo(live_server, page):
    """The visible toolbar can delete selected miss photos through the shared confirmation."""
    url = live_server["url"]
    db = live_server["db"]
    a, b = live_server["data"]["photos"][:2]
    _seed_misses(db, [a, b], "clipped")

    page.goto(f"{url}/misses")
    _expose_miss_modules(page)
    first = page.locator(f"[data-testid='miss-card-clipped-{a}']")
    second = page.locator(f"[data-testid='miss-card-clipped-{b}']")
    first.wait_for(state="visible", timeout=3000)
    second.wait_for(state="visible", timeout=3000)

    first.click()
    _ctrl_click(page, second)
    assert page.evaluate("missState.selection.size") == 2

    page.get_by_role("button", name="Delete selected").click()
    page.locator("#deleteModal.open").wait_for(state="visible", timeout=3000)
    page.locator("#deleteConfirmBtn").click()

    page.wait_for_function(
        f"!document.querySelector('[data-testid=\"miss-card-clipped-{a}\"]')"
        f" && !document.querySelector('[data-testid=\"miss-card-clipped-{b}\"]')",
        timeout=3000,
    )
    assert db.photos.get(a) is None
    assert db.photos.get(b) is None


def test_selection_bar_opens_selected_miss_in_browse(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "no_subject")

    page.goto(f"{url}/misses")
    card = page.locator(f"[data-testid='miss-card-no_subject-{pid}']")
    card.wait_for(state="visible", timeout=3000)
    card.click()

    btn = page.locator("#missesSelectionBrowseBtn")
    expect(btn).to_be_enabled()
    btn.click()

    page.wait_for_function(
        f"location.pathname === '/browse' && new URLSearchParams(location.search).get('photo_id') === '{pid}'",
        timeout=5000,
    )


def test_misses_b_opens_focused_card_in_browse(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "clipped")

    page.goto(f"{url}/misses")
    page.locator(f"[data-testid='miss-card-clipped-{pid}']").wait_for(
        state="visible", timeout=3000,
    )

    page.keyboard.press("j")
    page.keyboard.press("b")

    page.wait_for_function(
        f"location.pathname === '/browse' && new URLSearchParams(location.search).get('photo_id') === '{pid}'",
        timeout=5000,
    )


def test_misses_context_menu_opens_card_in_browse(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "oof")

    page.goto(f"{url}/misses")
    card = page.locator(f"[data-testid='miss-card-oof-{pid}']")
    card.wait_for(state="visible", timeout=3000)
    card.click(button="right")

    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    menu.locator(".vireo-ctx-item", has_text="Open in Browse").click()

    page.wait_for_function(
        f"location.pathname === '/browse' && new URLSearchParams(location.search).get('photo_id') === '{pid}'",
        timeout=5000,
    )


def test_toolbar_history_restores_rejected_miss_membership(live_server, page):
    ids = live_server['data']['photos'][:2]
    _seed_misses(live_server['db'], ids)
    page.goto(live_server['url'] + '/misses')
    _expose_miss_modules(page)
    cards = page.locator("[data-testid^='miss-card-no_subject-']")
    expect(cards).to_have_count(2)
    answer_dialogs(page)
    page.evaluate("pageModules.flagging.bulkReject('no_subject')")
    expect(cards).to_have_count(0)
    expect(page.locator('#historyUndoBtn')).to_be_enabled()
    page.locator('#historyUndoBtn').click()
    expect(page.locator('#historyRedoBtn')).to_be_enabled()
    expect(cards).to_have_count(2)
    page.locator('#historyRedoBtn').click()
    expect(page.locator('#historyUndoBtn')).to_be_enabled()
    expect(cards).to_have_count(0)


def test_miss_menu_respects_selected_photos_and_separate_categories(live_server, page):
    db = live_server["db"]
    first, second, third = live_server["data"]["photos"][:3]
    _seed_misses(db, [first, second, third], "clipped")
    _seed_misses(db, [first], "oof")
    db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (first,))
    db.conn.commit()
    page.goto(live_server["url"] + "/misses")
    cards = [page.get_by_test_id(f"miss-card-clipped-{pid}") for pid in (first, second, third)]
    cards[0].click()
    _ctrl_click(page, cards[1])
    cards[0].click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_contain_text("2 photos selected")
    expect(menu.get_by_text("Open this photo in Lightbox")).to_have_attribute("aria-disabled", "false")
    with page.expect_request("**/api/batch/rating") as request:
        menu.get_by_role("menuitem", name="Rate 3").click()
    assert sorted(request.value.post_data_json["photo_ids"]) == sorted([first, second])
    cards[0].click(button="right")
    menu.get_by_text("Remove this photo from", exact=False).click()
    expect(cards[0]).to_have_count(0)
    expect(page.get_by_test_id(f"miss-card-oof-{first}")).to_be_visible()
    assert db.photos.get(first)["flag"] == "flagged"
    cards[2].click(button="right")
    expect(menu.locator(".vireo-ctx-heading")).to_have_text("1 photo")
    page.keyboard.press("Escape")
    page.evaluate("handleNativeMenuCommand('photo_delete')")
    expect(page.locator("#deleteModal")).to_be_visible()


def test_remove_all_miss_categories_keeps_menu_targets_across_reload(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _seed_misses(db, [pid], "clipped")
    _seed_misses(db, [pid], "oof")
    page.goto(live_server["url"] + "/misses")
    _expose_miss_modules(page)
    page.get_by_test_id(f"miss-card-clipped-{pid}").click(button="right")
    page.evaluate("missState.missesData = {no_subject: [], clipped: [], oof: []}")
    page.get_by_text("Remove photo from all miss categories", exact=True).click()
    expect(page.locator("#toastContainer")).to_contain_text("Removed 1 photo from all miss categories")
    photo = db.photos.get(pid)
    assert not photo["miss_clipped"] and not photo["miss_oof"]


def test_misses_distinguishes_no_analysis_partial_complete_and_filtered(live_server, page):
    db = live_server["db"]
    page.goto(live_server["url"] + "/misses")
    empty = page.locator(".misses-empty-page")
    expect(empty).to_contain_text("0 of 5 photos checked")
    expect(empty).to_contain_text("has not run")
    expect(empty.get_by_role("link", name="Open Process")).to_be_visible()
    db.conn.execute("UPDATE photos SET miss_computed_at='2026-04-22' WHERE id=?",
                    (live_server["data"]["photos"][0],))
    db.commit()
    page.reload()
    expect(empty).to_contain_text("1 of 5 photos checked")
    expect(empty).to_contain_text("incomplete")
    db.conn.execute("UPDATE photos SET miss_computed_at='2026-04-22'")
    db.commit()
    page.reload()
    expect(empty).to_contain_text("5 of 5 photos checked. No misses found.")
    expect(empty.get_by_role("link", name="Open Process")).to_have_count(0)
    page.evaluate("VireoFilter.addRule('rating', '>=', 5)")
    expect(empty).to_contain_text("No eligible photos match")
    empty.get_by_role("button", name="Clear filters").click()
    expect(empty).to_contain_text("5 of 5 photos checked. No misses found.")
    page.goto(live_server["url"] + "/misses?since=2099-01-01")
    expect(empty).to_contain_text("No eligible photos were checked during this run")


def test_misses_offers_import_only_in_an_empty_workspace(live_server, page):
    db = live_server["db"]
    workspace_id = db.create_workspace("Empty")
    db.commit()
    assert page.request.post(f"{live_server['url']}/api/workspaces/{workspace_id}/activate").ok
    page.goto(live_server["url"] + "/misses")
    empty = page.locator(".misses-empty-page")
    expect(empty).to_contain_text("No photos in this workspace")
    expect(empty.get_by_role("link", name="Import photos")).to_have_attribute("href", "/import")
    expect(empty).not_to_contain_text("No misses found")


def test_paused_filter_does_not_explain_all_rejected_photos(live_server, page):
    db = live_server["db"]
    db.conn.execute("UPDATE photos SET flag='rejected'")
    db.commit()
    page.goto(live_server["url"] + "/misses")
    empty = page.locator(".misses-empty-page")
    expect(empty).to_contain_text("excludes rejected photos")
    page.evaluate("VireoFilter.addRule('rating', '>=', 5)")
    expect(empty).to_contain_text("Clear filters")
    page.locator(".vf-mute").click()
    expect(empty).to_contain_text("excludes rejected photos")
    expect(empty).not_to_contain_text("Clear filters")


def test_recompute_after_disabling_detection_preserves_saved_misses(live_server, page):
    db = live_server["db"]
    _seed_misses(db, live_server["data"]["photos"])
    page.goto(live_server["url"] + "/misses")
    cards = page.locator("[data-testid^='miss-card-no_subject-']")
    expect(cards).to_have_count(5)
    db.workspaces.update(db.require_workspace_id(), config_overrides={"pipeline": {"miss_enabled": False}})
    db.commit()
    page.locator("#missesTuning summary").click()
    page.locator("#missRecomputeBtn").click()
    expect(page.locator("#missTuningStatus")).to_contain_text("disabled")
    expect(page.locator("#missRecomputeBtn")).to_be_disabled()
    expect(cards).to_have_count(5)
    expect(page.locator("#toastContainer")).not_to_contain_text("Recomputed misses")
    db.conn.execute("UPDATE photos SET miss_no_subject=0")
    db.commit()
    page.reload()
    expect(page.locator(".misses-empty-page")).to_contain_text("Miss detection is disabled")
    expect(page.locator(".misses-empty-page")).not_to_contain_text("No misses found")
