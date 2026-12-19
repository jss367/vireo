"""Highlights and Review say when nearby observations chose a subject's species.

Two models name different species for the robin's region and the stored
nearby-species list holds only the lower-scored one. Once a run has decided
the pick, Highlights files the photo under that species with a "By location"
chip whose title is the whole sentence, and Review's comparison box says what
the comparison led to. With the setting off both are back to score order.
"""
from labels_fingerprint import TOL_SENTINEL
from playwright.sync_api import expect
from services import location_picks

from e2e.test_prediction_evidence import RUFOUS_BACKED, _locate_birds, _store_birds

NAVIGATION_TIMEOUT_MS = 10_000
SENTENCE = (
    "Shown as Rufous-backed Robin (iNat21, 75%) instead of American Robin (BioCLIP-2, 92%), which "
    "scored higher, because iNaturalist's list of species recorded near this photo's location has "
    "Rufous-backed Robin and not American Robin. Vireo chose between two models' guesses and identified "
    "nothing, so check the photo. “Let nearby observations decide between models” in "
    "Settings turns this off."
)


def _seed_pick(db, data):
    """The untagged robin with a second model's listed guess and the pick a Process run would store."""
    robin = data['photos'][4]
    _locate_birds(db, (robin,))
    detection = db.conn.execute('SELECT id FROM detections WHERE photo_id=?', (robin,)).fetchone()[0]
    db.predictions.add(
        detection, 'Rufous-backed Robin', .75, 'iNat21', labels_fingerprint=TOL_SENTINEL,
        taxonomy={'kingdom': 'Animalia', 'class': 'Aves', 'scientific_name': 'Turdus rufopalliatus'})
    db.commit()
    _store_birds(db, [RUFOUS_BACKED])
    assert location_picks.decide(db, [robin]) == 1
    return robin


def _row(page, species):
    return page.locator('section.bucket').filter(has_text=species)


def test_a_card_under_a_species_chosen_by_location_says_so(live_server, page):
    db = live_server['db']
    robin = _seed_pick(db, live_server['data'])

    page.goto(live_server['url'] + '/highlights', timeout=NAVIGATION_TIMEOUT_MS)
    card = _row(page, 'Rufous-backed Robin').locator(f'.highlights-card[data-photo-id="{robin}"]')
    expect(card).to_have_count(1, timeout=5000)
    chip = card.locator('.card-chip.location-pick')
    expect(chip).to_have_text('By location')
    expect(chip).to_have_attribute('title', SENTENCE)
    # The photo is under the chosen species only, and no other card carries the chip.
    expect(_row(page, 'American Robin').locator(f'.highlights-card[data-photo-id="{robin}"]')).to_have_count(0)
    expect(page.locator('.card-chip.location-pick')).to_have_count(1)

    # Review keeps both cards and their order, and says what the comparison led to.
    page.goto(live_server['url'] + f'/review?photo_id={robin}', timeout=NAVIGATION_TIMEOUT_MS)
    expect(page.locator('.card')).to_have_count(2)
    expect(page.locator('.card').first.locator('.location-comparison')).to_contain_text(
        'Because of that, Highlights, the lightbox caption and the iNaturalist prefill name this '
        'subject Rufous-backed Robin instead of American Robin. Check the photo.')
    assert not db.conn.execute(
        "SELECT 1 FROM prediction_review WHERE status IN ('accepted', 'rejected')").fetchall()

    # With the setting off the stored pick is ignored at once: score order, no chip.
    db.workspaces.update(db.require_workspace_id(), config_overrides={'species_location_picks': False})
    db.commit()
    page.goto(live_server['url'] + '/highlights', timeout=NAVIGATION_TIMEOUT_MS)
    card = _row(page, 'American Robin').locator(f'.highlights-card[data-photo-id="{robin}"]')
    expect(card).to_have_count(1, timeout=5000)
    expect(page.locator('.card-chip.location-pick')).to_have_count(0)
    assert db.location_picks.count(db.require_workspace_id()) == 1
