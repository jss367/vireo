"""Optional browser coverage. The page runs entirely against disposable Flask test data."""
from urllib.parse import urlsplit

import pytest

from keeper_eval.spot_check import create_spot_check_app


@pytest.fixture
def spot_check(evidence):
    browser_api = pytest.importorskip('playwright.sync_api')
    queue = [s['sample_id'] for s in evidence['manifest']['samples'] if s['partition'] == 'development']
    client = create_spot_check_app(evidence['bundle'], 'test', queue).test_client()
    fail_writes = False

    def reject_writes(reject):
        nonlocal fail_writes
        fail_writes = reject

    def respond(route):
        request = route.request
        if fail_writes and request.method == 'POST':
            route.fulfill(status=500, body='Storage unavailable')
            return
        with client.open(urlsplit(request.url).path, method=request.method, data=request.post_data,
                         content_type=request.headers.get('content-type')) as response:
            route.fulfill(status=response.status_code, content_type=response.content_type, body=response.get_data())

    def answers():
        return [s['answer'] for s in client.get('/api/session').get_json()['samples']]

    with browser_api.sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch()
        except browser_api.Error as exc:
            if 'Executable doesn' in str(exc):
                pytest.skip('Install Playwright Chromium to run the spot check browser test')
            raise
        try:
            page = browser.new_page()
            page.route('**/*', respond)
            page.goto('http://spot-check.test/')
            browser_api.expect(page.locator('#animal button').first).to_be_enabled()
            yield page, browser_api.expect, answers, reject_writes
        finally:
            browser.close()


def test_keyboard_review_save_failure_resume_and_revision(spot_check):
    page, expect, answers, reject_writes = spot_check
    press = page.keyboard.press
    yes = page.locator('#animal button').first
    reject_writes(True)
    expect(page.locator('#focus button').first).to_be_disabled()
    page.keyboard.down('1')
    page.keyboard.down('1')
    page.keyboard.up('1')
    expect(page.locator('#focus button').first).to_be_enabled()
    assert answers() == [None, None]
    press('2')
    expect(page.locator('#status')).to_contain_text('Save failed')
    assert answers() == [None, None]
    reject_writes(False)
    press('2')
    expect(page.locator('#count')).to_have_text('1 of 2 saved')
    assert answers()[0] == {'animal': 'animal', 'focus': 'severe_defocus'}
    page.reload()
    expect(page.locator('#position')).to_have_text('Crop 2 of 2')
    expect(yes).to_be_enabled()
    press('ArrowLeft')
    expect(page.locator('#position')).to_have_text('Crop 1 of 2')
    expect(yes).to_have_attribute('aria-pressed', 'true')
    page.locator('#animal button').nth(1).click()
    expect(page.locator('#position')).to_have_text('Crop 2 of 2')
    expect(yes).to_be_enabled()
    press('u')
    expect(page.locator('#finish')).to_be_visible()
    assert answers() == [{'animal': 'not_animal', 'focus': None}, {'animal': 'uncertain', 'focus': None}]
    page.reload()
    expect(page.locator('#finish')).to_be_visible()


@pytest.mark.parametrize('key', ['1', 'Numpad1'])
def test_two_yes_presses_and_click_then_number(spot_check, key):
    page, expect, answers, _ = spot_check
    yes = page.locator('#animal button').first
    saved = {'animal': 'animal', 'focus': 'sufficient_detail'}
    page.keyboard.press(key)
    expect(yes).to_have_attribute('aria-pressed', 'true')
    expect(page.locator('#status')).to_contain_text('Enough detail?')
    assert answers() == [None, None]
    page.keyboard.press(key)
    expect(page.locator('#position')).to_have_text('Crop 2 of 2')
    assert answers() == [saved, None]
    yes.click()
    page.keyboard.press(key)
    expect(page.locator('#finish')).to_be_visible()
    assert answers() == [saved, saved]


def test_number_row_layout_and_keypad_with_num_lock_off(spot_check):
    page, expect, answers, _ = spot_check
    page.locator('#full').click()
    page.keyboard.press('1')
    page.keyboard.press('Escape')
    expect(page.locator('#focus button').first).to_be_disabled()
    page.keyboard.press('Meta+1')
    page.keyboard.press('Control+1')
    page.keyboard.press('Alt+1')
    expect(page.locator('#focus button').first).to_be_disabled()

    def keydown(key, code):
        page.evaluate("""([key, code]) => document.activeElement.dispatchEvent(
            new KeyboardEvent('keydown', {key, code, bubbles: true, cancelable: true}))""", [key, code])

    keydown('&', 'Digit1')
    expect(page.locator('#focus button').first).to_be_enabled()
    keydown('End', 'End')
    assert answers() == [None, None]
    keydown('ArrowDown', 'Numpad2')
    expect(page.locator('#position')).to_have_text('Crop 2 of 2')
    expect(page.locator('#animal button').first).to_be_enabled()
    keydown('PageDown', 'Numpad3')
    expect(page.locator('#finish')).to_be_visible()
    assert answers() == [{'animal': 'animal', 'focus': 'severe_defocus'}, {'animal': 'uncertain', 'focus': None}]


def test_answer_keys_with_navigation_extension(spot_check):
    page, expect, answers, _ = spot_check
    # Navigation extensions receive shortcuts before the page and reserve digits
    # for repeat counts unless a form field has keyboard focus.
    page.add_init_script("""window.addEventListener('keydown', event => {
        if (/^[123ynu]$/i.test(event.key) && !event.target.matches('input, textarea, select')) {
            event.preventDefault();
            event.stopImmediatePropagation();
        }
    }, true);""")
    page.reload()
    keys = page.get_by_role('textbox', name='Answer keys')
    expect(keys).to_be_focused()
    page.keyboard.press('Escape')
    expect(keys).not_to_be_focused()
    page.keyboard.press('1')
    expect(page.locator('#focus button').first).to_be_disabled()

    keys.click()
    page.keyboard.press('1')
    expect(page.locator('#focus button').first).to_be_enabled()
    page.locator('#native').click()
    expect(keys).to_be_focused()
    page.locator('#region').click()
    expect(keys).to_be_focused()
    page.locator('#full').click()
    expect(keys).not_to_be_focused()
    page.keyboard.press('Escape')
    expect(keys).to_be_focused()
    page.keyboard.press('1')
    expect(page.locator('#position')).to_have_text('Crop 2 of 2')
    expect(keys).to_be_focused()
    page.locator('#animal button').first.click()
    expect(keys).to_be_focused()
    page.keyboard.press('u')
    expect(page.locator('#finish')).to_be_visible()
    assert answers() == [{'animal': 'animal', 'focus': 'sufficient_detail'}, {'animal': 'animal', 'focus': 'uncertain'}]
