"""Site export dialog submits scope/options and keeps failures actionable."""

import json

from playwright.sync_api import expect


def test_site_export_dialog_starts_complete_export(live_server, page, tmp_path):
    requests = []

    def start(route):
        requests.append(json.loads(route.request.post_data))
        route.fulfill(status=200, content_type='application/json', body='{"job_id":"site-export-test"}')

    page.route('**/api/jobs/export-site', start)
    page.goto(f"{live_server['url']}/website")
    page.get_by_role('button', name='Export view photos and metadata', exact=True).click()
    modal = page.locator('#siteExportModal')
    expect(modal).to_be_visible()
    expect(modal).to_contain_text('including unclassified and unpublished photos')
    locations = modal.get_by_role('checkbox', name='Include location keywords and full GPS coordinates.')
    expect(locations).not_to_be_checked()
    page.locator('#siteExportSubmit').click()
    expect(page.locator('#siteExportStatus')).to_have_text('Destination folder is required.')
    destination = str(tmp_path / 'export')
    page.locator('#siteExportDest').fill(destination)
    summary = page.locator('#siteExportSummary')
    expect(summary).to_contain_text('of JPEGs')
    expect(summary).to_contain_text(destination)
    expect(summary).to_contain_text('Place keywords and GPS omitted')
    locations.check()
    expect(summary).to_contain_text('with GPS.')
    expect(summary).not_to_contain_text('Place keywords and GPS omitted')
    page.locator('#siteExportSubmit').click()
    expect(modal).not_to_be_visible()
    expect(page.locator("#siteExportJobLink")).to_have_attribute("href", "/jobs?job=site-export-test")
    assert len(requests) == 1
    assert requests[0]['destination'] == destination
    assert requests[0]['include_locations'] is True
    assert requests[0]['library_source']['view']['source'] == {'kind': 'library'}
    assert requests[0]['source_token']


def test_site_export_start_failure_can_be_retried(live_server, page, tmp_path):
    page.route('**/api/jobs/export-site', lambda route: route.fulfill(
        status=400, content_type='application/json', body='{"error":"Destination unavailable"}',
    ))
    page.goto(f"{live_server['url']}/website")
    page.get_by_role('button', name='Export view photos and metadata', exact=True).click()
    page.locator('#siteExportDest').fill(str(tmp_path / 'export'))
    page.locator('#siteExportSubmit').click()
    expect(page.locator('#siteExportStatus')).to_contain_text('Could not start site export')
    expect(page.locator('#siteExportModal')).to_be_visible()
    expect(page.locator('#siteExportSubmit')).to_be_enabled()
    expect(page.locator('#siteExportDest')).to_be_enabled()
    page.locator('#siteExportModal').get_by_role('button', name='Cancel').click()
    expect(page.locator('#siteExportModal')).not_to_be_visible()
