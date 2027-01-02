"""Optional browser coverage. The page runs entirely against disposable Flask test data."""
from urllib.parse import urlsplit

import pytest

from keeper_eval.spot_check import create_spot_check_app


def test_keyboard_review_save_failure_resume_and_revision(evidence):
    browser_api = pytest.importorskip('playwright.sync_api')
    queue = [s['sample_id'] for s in evidence['manifest']['samples'] if s['partition'] == 'development']
    client = create_spot_check_app(evidence['bundle'], 'test', queue).test_client()
    fail_writes = True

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
            press = page.keyboard.press
            expect = browser_api.expect
            page.goto('http://spot-check.test/')
            yes = page.locator('#animal button').first
            expect(yes).to_be_enabled()
            expect(page.locator('#focus button').first).to_be_disabled()
            page.keyboard.down('1')
            page.keyboard.down('1')
            page.keyboard.up('1')
            expect(page.locator('#focus button').first).to_be_enabled()
            assert answers() == [None, None]
            press('2')
            expect(page.locator('#status')).to_contain_text('Save failed')
            assert answers() == [None, None]
            fail_writes = False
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
        finally:
            browser.close()
