"""Reviewers can distinguish species evidence and edit it in Browse."""

from playwright.sync_api import expect
from services import keyword_tagging


def test_species_evidence_editor_persists_and_links_supporting_frames(live_server, page):
    db = live_server['db']
    pid, support = live_server['data']['photos'][:2]
    species = db.keywords.add('Mallard', is_species=True)
    keyword_tagging.tag_photo(db, pid, species, provenance={
        'method': 'adjacent_frames', 'reason': 'The same bird is visible in the next frame',
        'reviewer': 'Field reviewer', 'supporting_photo_ids': [support],
        'confidence': None, 'confidence_meaning': 'No calibrated probability is available',
    })
    db.commit()
    page.goto(live_server['url'] + '/library')
    page.locator(f'.lv-card[data-photo="{pid}"]').click(button="right")
    page.get_by_role("menuitem", name="Species evidence and predictions…").click()
    panels = page.locator('#viewDialog .species-provenance')
    expect(panels).to_have_count(2)
    expect(panels.filter(has_text='Red-tailed Hawk').locator(':scope > summary')).to_contain_text('Manual / unspecified')
    inferred = panels.filter(has_text='Mallard')
    summary = inferred.locator(':scope > summary')
    expect(summary).to_contain_text('Inferred from adjacent frames')
    if not inferred.evaluate("el => el.open"):
        summary.click()
    expect(inferred).to_contain_text('Confidence: not recorded')
    expect(inferred).to_contain_text('No calibrated probability is available')
    expect(inferred.get_by_role('link', name=f'Supporting frame {support}')).to_have_attribute(
        'href', f'/library?photo_id={support}')
    inferred.get_by_label('Identification method').select_option('direct_visual')
    inferred.get_by_label('Reason or explanation').fill('Wing markings are visible in this frame')
    inferred.get_by_role('button', name='Save species evidence').click()
    expect(summary).to_contain_text('Direct visual confirmation')
    page.reload()
    page.locator(f'.lv-card[data-photo="{pid}"]').click(button="right")
    page.get_by_role("menuitem", name="Species evidence and predictions…").click()
    expect(summary).to_contain_text('Direct visual confirmation')
    if not inferred.evaluate("el => el.open"):
        summary.click()
    expect(inferred.get_by_label('Reason or explanation')).to_have_value('Wing markings are visible in this frame')
    inferred.get_by_role('link', name=f'Supporting frame {support}').click()
    expect(page.locator('#viewDialog')).to_have_attribute('data-photo-id', str(support))
    expect(page.locator('#viewDialog')).to_contain_text('hawk2.jpg')
