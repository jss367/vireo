"""Keyboard and focus contracts for the shared lifecycle and Browse dialogs."""

import re
from pathlib import Path

import pytest
from playwright.sync_api import expect

STATIC = Path(__file__).resolve().parents[2] / "vireo" / "static"


def mount_dialogs(page):
    page.set_content("""
        <style>.modal-overlay {display:none} .modal-overlay.open {display:block}</style>
        <div id="content">
          <div id="background"><button id="opener" onclick="first.open(this)">Open</button></div>
          <div id="first" class="modal-overlay" role="dialog" aria-label="First">
            <input id="firstInput"><button id="firstLast">Last</button>
          </div>
        </div>
        <div id="second" class="modal-overlay" role="dialog" aria-label="Second">
          <button id="secondButton">Second button</button>
        </div>
        <div id="alreadyInert" inert><button>Unavailable</button></div>
    """)
    page.add_script_tag(path=str(STATIC / "keymap.js"))
    page.add_script_tag(path=str(STATIC / "vireo-dialog.js"))
    page.evaluate("""() => {
      window.dismissals = 0;
      window.escapedToPage = 0;
      window.first = VireoDialog.create(document.getElementById('first'), {
        initialFocus: document.getElementById('firstInput'),
        onDismiss() { dismissals++; first.close(); },
      });
      window.second = VireoDialog.create(document.getElementById('second'));
      document.addEventListener('keydown', event => {
        if (event.key === 'Escape') escapedToPage++;
      });
    }""")
    page.locator("#opener").click()


def test_shared_dialog_contains_tab_and_recomputes_changed_controls(page):
    mount_dialogs(page)
    expect(page.locator("#firstInput")).to_be_focused()
    page.keyboard.press("Shift+Tab")
    expect(page.locator("#firstLast")).to_be_focused()
    page.keyboard.press("Tab")
    expect(page.locator("#firstInput")).to_be_focused()
    page.evaluate("""() => {
      document.getElementById('firstLast').disabled = true;
      document.getElementById('first').insertAdjacentHTML('beforeend',
        '<button hidden>Hidden</button><button style="visibility:hidden">Invisible</button>' +
        '<button id="dynamicLast">New last control</button>');
    }""")
    page.keyboard.press("Tab")
    expect(page.locator("#dynamicLast")).to_be_focused()
    page.keyboard.press("Tab")
    expect(page.locator("#firstInput")).to_be_focused()


def test_shared_dialog_tab_scrolls_focused_control_into_view_inside_dialog(page):
    # Codex P2: a dialog's own scrollable list (e.g. the batch
    # Add-to-Collection chooser's max-height:200px overflow-y:auto area)
    # would otherwise hide the newly focused button when Tab lands below
    # the fold, since the Tab-trap focus() call used preventScroll: true.
    # scrollIntoView('nearest') on the newly focused element must now scroll
    # the dialog's own list, without disturbing already-visible controls.
    mount_dialogs(page)
    page.evaluate("""() => {
      const dialog = document.getElementById('first');
      const list = document.createElement('div');
      list.id = 'tallList';
      list.style.maxHeight = '80px';
      list.style.overflowY = 'auto';
      for (let i = 0; i < 20; i++) {
        const b = document.createElement('button');
        b.id = 'row' + i;
        b.textContent = 'Row ' + i;
        b.style.display = 'block';
        b.style.height = '32px';
        list.appendChild(b);
      }
      dialog.appendChild(list);
      list.scrollTop = 0;
    }""")
    expect(page.locator("#firstInput")).to_be_focused()
    # Tab path: firstInput -> firstLast -> row0 -> row1 -> ... -> row8 is
    # well below the 80px fold, so if the Tab-trap did not scroll it the
    # user would lose the focus indicator inside the dialog.
    for _ in range(10):
        page.keyboard.press("Tab")
    expect(page.locator("#row8")).to_be_focused()
    assert page.evaluate("document.getElementById('tallList').scrollTop") > 0


def test_shared_dialog_inerts_background_and_restores_existing_state(page):
    mount_dialogs(page)
    assert page.evaluate("document.getElementById('background').inert")
    assert not page.evaluate("document.getElementById('content').inert")
    page.evaluate("document.getElementById('opener').focus()")
    expect(page.locator("#firstInput")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#first")).to_be_hidden()
    expect(page.locator("#opener")).to_be_focused()
    assert page.evaluate("[dismissals, escapedToPage]") == [1, 0]
    assert not page.evaluate("document.getElementById('background').inert")
    assert page.evaluate("document.getElementById('alreadyInert').inert")
    page.keyboard.press("Escape")
    assert page.evaluate("escapedToPage") == 1


def test_shared_dialog_repeated_open_and_close_do_not_leak_locks_or_escape(page):
    mount_dialogs(page)
    page.evaluate("first.open(); first.open(); first.close(); first.close()")
    expect(page.locator("#opener")).to_be_focused()
    assert page.evaluate("document.body.style.overflow") == ""
    page.keyboard.press("Escape")
    assert page.evaluate("[dismissals, escapedToPage]") == [0, 1]
    page.locator("#opener").click()
    page.keyboard.press("Escape")
    assert page.evaluate("[dismissals, escapedToPage]") == [1, 1]


def test_shared_dialog_stacking_closes_only_top_and_keeps_lower_modal(page):
    mount_dialogs(page)
    page.locator("#firstLast").focus()
    page.evaluate("second.open()")
    expect(page.locator("#secondButton")).to_be_focused()
    assert page.evaluate("document.getElementById('content').inert")
    page.keyboard.press("Escape")
    expect(page.locator("#second")).to_be_hidden()
    expect(page.locator("#firstLast")).to_be_focused()
    assert page.evaluate("document.body.style.overflow") == "hidden"
    assert page.evaluate("document.getElementById('background').inert")
    page.keyboard.press("Escape")
    expect(page.locator("#opener")).to_be_focused()
    assert page.evaluate("[dismissals, escapedToPage]") == [1, 0]


def test_shared_dialog_lower_close_transfers_return_focus_to_original_opener(page):
    mount_dialogs(page)
    page.locator("#firstLast").focus()
    page.evaluate("second.open(); first.close()")
    expect(page.locator("#secondButton")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#opener")).to_be_focused()
    assert not page.evaluate("document.getElementById('background').inert")
    assert page.evaluate("document.body.style.overflow") == ""


def test_shared_dialog_visual_stacking_follows_open_order(page):
    mount_dialogs(page)
    page.evaluate("""() => {
      first.close();
      for (const dialog of document.querySelectorAll('.modal-overlay')) {
        Object.assign(dialog.style, {position: 'fixed', inset: '0', zIndex: '500'});
      }
      second.open(document.getElementById('opener'));
      first.open(document.getElementById('secondButton'));
    }""")
    # The first dialog is earlier in the DOM but opened last: it must be on top.
    assert page.locator("#firstInput").evaluate("""el => {
      const rect = el.getBoundingClientRect();
      return document.elementFromPoint(rect.x + rect.width / 2, rect.y + rect.height / 2) === el;
    }""")
    page.keyboard.press("Escape")
    expect(page.locator("#secondButton")).to_be_focused()
    assert page.locator("#first").evaluate("el => el.style.zIndex") == "500"
    page.keyboard.press("Escape")
    expect(page.locator("#opener")).to_be_focused()


def test_shared_dialog_without_enabled_controls_keeps_focus_on_dialog(page):
    mount_dialogs(page)
    page.evaluate("""() => {
      first.close();
      document.getElementById('firstInput').disabled = true;
      document.getElementById('firstLast').hidden = true;
      first.open();
    }""")
    expect(page.locator("#first")).to_be_focused()
    page.keyboard.press("Tab")
    page.keyboard.press("Shift+Tab")
    expect(page.locator("#first")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#opener")).to_be_focused()


def open_browse(page, live_server):
    page.add_init_script("localStorage.setItem('vireo.library.inspectOnOpen','true')")
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.click()


@pytest.mark.parametrize(
    "label, activation, overlay_id",
    [
        ("Find similar", "Enter", "similarOverlay"),
        ("Show processing steps", "Space", "pipelineOverlay"),
    ],
)
def test_lightbox_context_tools_are_keyboard_accessible(
    live_server, page, label, activation, overlay_id
):
    page.route(
        "**/photos/*/full",
        lambda route: route.fulfill(
            body='<svg xmlns="http://www.w3.org/2000/svg" width="100" height="100"/>',
            content_type="image/svg+xml",
        ),
    )
    open_browse(page, live_server)
    opener = page.locator(".lv-card button").first
    opener.focus()
    opener.dblclick()
    page.wait_for_function(
        "vireoLightboxSession.displayedPhotoId() !== null && !lbState.visualTransitionPending"
    )
    image = page.locator("#lightboxImg")
    expect(image).to_have_attribute("tabindex", "0")
    image.focus()
    page.keyboard.press("Shift+Tab")
    page.keyboard.press("Tab")
    expect(image).to_be_focused()

    # The visible corner of a panned image can remain on-screen while its
    # midpoint is above/left of the viewport.
    image.evaluate("el => { el.getBoundingClientRect = () => new DOMRect(-900, -900, 1000, 1000); }")
    page.locator("#lightboxWrap").evaluate(
        "el => { el.getBoundingClientRect = () => new DOMRect(0, 0, 80, 60); }"
    )
    page.keyboard.press("Shift+F10")
    menu = page.get_by_role("menu", name="Actions", exact=True)
    items = menu.locator('[role="menuitem"]:not([aria-disabled="true"])')
    expect(menu).to_be_visible()
    bounds = menu.bounding_box()
    assert bounds is not None and bounds["x"] >= 0 and bounds["y"] >= 0
    assert bounds["x"] == 40, "anchor respects the wrapper's right edge"
    expect(items.first).to_be_focused()
    page.keyboard.press("End")
    expect(items.last).to_be_focused()
    page.keyboard.press("Home")
    expect(items.first).to_be_focused()
    page.keyboard.press("Escape")
    expect(menu).to_have_count(0)
    expect(image).to_be_focused()

    page.keyboard.press("Shift+F10")
    expect(menu).to_be_visible()
    target_index = items.all_text_contents().index(label)
    for _ in range(target_index):
        page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name=label, exact=True)).to_be_focused()
    page.keyboard.press(activation)
    expect(menu).to_have_count(0)
    expect(page.locator("#lightboxOverlay")).not_to_have_class(re.compile(r"\bactive\b"))
    expect(page.locator(f"#{overlay_id}")).to_be_visible()
    expect(page.locator(f"#{overlay_id} button").first).to_be_focused()
    page.keyboard.press("Escape" if activation == "Enter" else "Enter")
    expect(page.locator(f"#{overlay_id}")).to_be_hidden()
    expect(opener).to_be_focused()


@pytest.mark.parametrize("dismiss", ["escape", "cancel"])
def test_collection_dialog_keyboard_and_cleanup(live_server, page, dismiss):
    open_browse(page, live_server)
    selection = page.evaluate("Vireo.pageHook('getActiveSelection')()")
    page.locator("#libraryMaintenance summary").click()
    opener = page.locator("#manageCollections")
    opener.click()
    page.get_by_role("button", name="New smart collection…").click()
    dialog = page.get_by_role("dialog", name="New Smart Collection", exact=True)
    name = dialog.get_by_role("textbox", name="Collection name", exact=True)
    expect(name).to_be_focused()
    # Fetching options inserts rule controls into the already-open dialog.
    expect(dialog.locator("#ruleRows select").first).to_be_visible()
    cancel = dialog.get_by_role("button", name="Cancel", exact=True)
    name.press("Shift+Tab")
    expect(cancel).to_be_focused()
    cancel.press("Tab")
    expect(name).to_be_focused()
    if dismiss == "escape":
        page.keyboard.press("Escape")
    else:
        cancel.click()
    expect(dialog).to_be_hidden()
    expect(page.get_by_placeholder("Find a smart collection")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(opener).to_be_focused()
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == selection
    assert not page.locator("#manageCollections").evaluate("el => el.inert")


def test_f1_help_is_noop_while_a_managed_dialog_is_open(live_server, page):
    # updateBackground() inerts every body-level sibling along the active
    # dialog's branch, including #helpModal. Codex P2: opening help on top
    # of a managed dialog would present an inert overlay whose search input
    # and controls cannot receive focus. F1 (and the help icon) must be a
    # no-op in that state so the user keeps interacting with the dialog
    # until they dismiss it; help opens normally afterward.
    open_browse(page, live_server)
    page.locator("#libraryMaintenance summary").click()
    opener = page.locator("#manageCollections")
    opener.click()
    page.get_by_role("button", name="New smart collection…").click()
    dialog = page.get_by_role("dialog", name="New Smart Collection", exact=True)
    expect(dialog).to_be_visible()
    page.keyboard.press("F1")
    # Help stays closed; the dialog is still the top overlay and keeps focus.
    expect(page.locator("#helpModal")).not_to_have_class("help-overlay active")
    expect(dialog).to_be_visible()
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    expect(page.get_by_placeholder("Find a smart collection")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_hidden()
    # With no managed dialog on the stack, F1 opens help as usual.
    page.keyboard.press("F1")
    expect(page.locator("#helpModal")).to_have_class("help-overlay active")


def test_cmd_k_command_palette_is_noop_while_a_managed_dialog_is_open(live_server, page):
    # updateBackground() inerts every body-level sibling along the active
    # dialog's branch, including #commandPalette. Codex P2: pressing
    # Ctrl/Cmd+K while a managed dialog is open used to reveal the palette
    # after its asynchronous tab-state refresh and focus its input, but the
    # inert attribute made every control unfocusable and the dialog's focus
    # containment pulled focus back out; the first Escape was consumed by
    # the dialog's Keymap handler, leaving the palette visible until a
    # second Escape. openCommandPalette (and its tab-refresh wrapper) must
    # be a no-op while VireoDialog.hasActive() is true, mirroring the help
    # overlay guard; dismissing the dialog clears the inert state and the
    # palette opens normally afterwards.
    open_browse(page, live_server)
    page.locator("#libraryMaintenance summary").click()
    opener = page.locator("#manageCollections")
    opener.click()
    page.get_by_role("button", name="New smart collection…").click()
    dialog = page.get_by_role("dialog", name="New Smart Collection", exact=True)
    expect(dialog).to_be_visible()
    page.keyboard.press("ControlOrMeta+K")
    # The palette stays hidden; the dialog is still the top overlay.
    expect(page.locator("#commandPalette")).to_be_hidden()
    expect(dialog).to_be_visible()
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    expect(page.get_by_placeholder("Find a smart collection")).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_hidden()
    # With no managed dialog on the stack, Ctrl/Cmd+K opens the palette as
    # usual. openCommandPalette refreshes tab state asynchronously before
    # revealing #commandPalette, so wait for the overlay to lose [hidden].
    page.keyboard.press("ControlOrMeta+K")
    page.wait_for_selector("#commandPalette:not([hidden])", timeout=3000)
    expect(page.locator("#cmdPaletteInput")).to_be_focused()
