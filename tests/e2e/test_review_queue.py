"""Resumable wildlife inspection shares the catalog's decisions, never replays them."""
import json
from pathlib import Path

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Review page's modules as ``pageModules.<file>`` and its state as
    ``reviewState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "review", "reviewState")


def seed_queue(live_server, tmp_path):
    db = live_server['db']
    live_server['app'].config['EDIT_PREVIEW_IN_PROCESS'] = True
    folder = workspace_folders.add_folder(db, str(tmp_path), name='Queue inspection')
    pids, subjects = [], []
    for index in range(2):
        path = tmp_path / f'queue-{index}.jpg'
        image = Image.new('RGB', (1000, 700), 'navy')
        image.paste('orange', (650, 100, 850, 350))
        image.save(path)
        pid = photo_ingest.add_photo(db, folder_id=folder, filename=path.name, extension='.jpg',
                                    file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
                                    width=1000, height=700)
        detections = db.detections.save(pid, [
            {'box': {'x': .1, 'y': .1, 'w': .2, 'h': .2}, 'confidence': .95, 'category': 'animal'},
            {'box': {'x': .65, 'y': .1, 'w': .2, 'h': .3}, 'confidence': .85, 'category': 'animal'},
        ], detector_model='test-detector')
        db.commit()
        for detection in detections:
            db.predictions.add(detection_id=detection, species='American Robin', confidence=.92,
                               model='BioCLIP-2', labels_fingerprint='queue-test')
            db.commit()
        pids.append(pid)
        subjects.append(detections)
    db.photo_review.set_flag(pids[0], 'flagged')
    db.commit()
    db.photo_review.set_flag(pids[1], 'rejected')
    db.commit()
    collection = db.collections.add('Inspection queue test', json.dumps([{'field': 'photo_ids', 'value': pids}]))
    db.commit()
    return pids, subjects, collection


def open_queue(page, live_server, collection):
    page.goto(live_server['url'] + '/review')
    expect(page.locator('.card')).to_have_count(5 + 4)
    page.locator('#collectionFilter').select_option(str(collection))
    expect(page.locator('.card')).to_have_count(4)
    page.locator('#rqEnabled').check()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: flagged')


def test_identify_opened_by_the_library_shows_every_photo_it_was_handed(page, live_server, tmp_path):
    pids, _, collection = seed_queue(live_server, tmp_path)
    url = live_server['url']
    open_queue(page, live_server, collection)
    page.locator('#confFilter').evaluate("el => { el.value = '99'; el.dispatchEvent(new Event('input', {bubbles:true})); }")
    page.locator('.vf-search input').fill('queue-1')
    page.wait_for_function("""async () => {
      const ws = await (await fetch('/api/catalog')).json();
      const saved = typeof ws.ui_state === 'string' ? JSON.parse(ws.ui_state) : ws.ui_state;
      const view = JSON.parse(localStorage.getItem('vireo:review-view:' + ws.id) || 'null');
      return saved?.universal_filters?.review?.root?.rules?.length > 0 && view?.confidence === 0.99
        && view?.rules?.rules?.length > 0;
    }""")
    expect(page.locator('.card')).to_have_count(2)

    def shows_everything(cards):
        expect(page.locator('.card')).to_have_count(cards)
        expect(page.locator('#confFilter')).to_have_value('0')
        assert not page.evaluate('VireoFilter.hasFilters()')
        assert page.evaluate('[reviewState.currentTab, reviewState.currentModel, reviewState.currentPhotoIdFilter]') == [
            'all', 'all', None]

    # The whole library: the collection, score and filter left from the last visit are not applied.
    page.goto(url + '/review?from=library')
    shows_everything(5 + 4)
    expect(page.locator('#collectionFilter')).to_have_value('all')

    # One fixed review set: every prediction of its photos, whatever Identify remembered.
    page.goto(url + '/review')
    expect(page.locator('.card')).to_have_count(5 + 4)
    page.locator('#collectionFilter').select_option(str(collection))
    page.locator('#confFilter').evaluate("el => { el.value = '99'; el.dispatchEvent(new Event('input', {bubbles:true})); }")
    page.locator('.vf-search input').fill('queue-1')
    page.wait_for_function("""async () => {
      const ws = await (await fetch('/api/catalog')).json();
      const view = JSON.parse(localStorage.getItem('vireo:review-view:' + ws.id) || 'null');
      return view?.confidence === 0.99 && view?.rules?.rules?.length > 0;
    }""")
    made = page.evaluate("""async ids => {
      const send = (path, body) => fetch(path, {method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body)}).then(r => r.json());
      const view = {version: 1, source: {kind: 'library'}};
      const preview = await send('/api/library/preview', {action: 'collection', view, selection: ids});
      return send('/api/library/collections', {action: 'collection', token: preview.token, name: 'Two queue frames'});
    }""", pids)
    page.goto(f"{url}/review?collection_id={made['collection']}&library_review={made['review']}")
    shows_everything(4)
    expect(page.locator('#collectionFilter')).to_have_value(str(made['collection']))

    # Opening Identify on its own still returns to what it remembered.
    page.goto(url + '/review')
    expect(page.locator('#collectionFilter')).to_have_value(str(made['collection']))


def test_review_queue_resumes_scope_position_subject_manual_center_and_unresolved(page, live_server, tmp_path):
    pids, subjects, collection = seed_queue(live_server, tmp_path)
    open_queue(page, live_server, collection)
    page.locator('#sortSelect').select_option('confidence_desc')
    page.locator('#confFilter').evaluate("el => { el.value = '50'; el.dispatchEvent(new Event('input', {bubbles:true})); }")
    page.locator('.vf-search input').fill('queue')
    page.wait_for_function('VireoFilter.hasFilters() && !reviewState.predictionsReloading'
                           ' && pageModules.queueState.reviewQueue.current !== null')
    page.wait_for_function("""async () => {
      const ws = await (await fetch('/api/catalog')).json();
      const saved = typeof ws.ui_state === 'string' ? JSON.parse(ws.ui_state) : ws.ui_state;
      return saved?.universal_filters?.review?.root?.rules?.length > 0;
    }""")
    expect(page.locator('#rqProgress')).to_contain_text('scope: 2 photos')
    expect(page.locator('#rqProgress')).to_contain_text('decided: 2')
    expect(page.locator('#rqProgress')).to_contain_text('inspected here: 0')
    expect(page.locator('#rqCropStatus')).to_contain_text('Source: original')
    page.locator('#rqNext').click()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: rejected')
    page.locator('#rqSubject').select_option(str(subjects[1][1]))
    expect(page.locator('#rqAnalysis')).to_contain_text('No cached box analysis')
    expect(page.locator('#rqCropStatus')).to_contain_text('No verified head location for this source')
    expect(page.locator('#rqSubjectBox')).to_be_visible()
    assert page.locator('#rqSubjectBox').evaluate('el => el.style.left') == '65%'
    page.locator('#rqUnresolved').check()
    page.locator('#rqManual').click()
    page.wait_for_function('document.getElementById("rqFull").naturalWidth > 0')
    bounds = page.locator('#rqFull').bounding_box()
    page.locator('#rqFull').click(position={'x': bounds['width'] * .76, 'y': bounds['height'] * .26})
    expect(page.locator('#rqAnalysis')).to_contain_text('Using the saved manual center')
    expect(page.locator('#rqCrop')).to_be_visible()
    center = page.evaluate('pageModules.queueState.rqItem(pageModules.queueState.reviewQueue.current.id).center')
    assert abs(center[0] - .76) < .01 and abs(center[1] - .26) < .01
    page.reload()
    expect(page.locator('#rqEnabled')).to_be_checked()
    expect(page.locator('#collectionFilter')).to_have_value(str(collection))
    expect(page.locator('#sortSelect')).to_have_value('confidence_desc')
    expect(page.locator('#confFilter')).to_have_value('50')
    page.wait_for_function('pageModules.queueState.reviewQueue.current?.id === ' + str(pids[1]))
    assert page.evaluate('VireoFilter.hasFilters()')
    expect(page.locator('#rqFilename')).to_have_text('queue-1.jpg')
    expect(page.locator('#rqSubject')).to_have_value(str(subjects[1][1]))
    expect(page.locator('#rqUnresolved')).to_be_checked()
    expect(page.locator('#rqProgress')).to_contain_text('inspected here: 1')
    expect(page.locator('#rqProgress')).to_contain_text('needs follow-up here: 1')
    assert page.evaluate('pageModules.queueState.rqItem(pageModules.queueState.reviewQueue.current.id).center') == center
    assert [live_server['db'].photos.get(pid)['flag'] for pid in pids] == ['flagged', 'rejected']
    assert all(live_server['db'].subjects.choice(pid) is None for pid in pids)
    screenshot = Path(__file__).resolve().parents[2] / '.context' / 'review-queue.png'
    screenshot.parent.mkdir(exist_ok=True)
    page.locator('#reviewQueue').screenshot(path=str(screenshot))


def test_review_queue_missing_pixels_and_concurrent_flags_are_preserved(page, live_server, tmp_path):
    pids, _, collection = seed_queue(live_server, tmp_path)
    open_queue(page, live_server, collection)
    page.route('**/photos/*/focus-crop?*', lambda route: route.fulfill(status=404, json={'error': 'Working crop unavailable'}))
    page.locator('#rqSource').select_option('working')
    expect(page.locator('#rqCropStatus')).to_have_text('Working crop unavailable')
    expect(page.locator('#rqCrop')).to_be_hidden()
    expect(page.locator('#rqFull')).to_be_visible()
    assert live_server['db'].photos.get(pids[0])['flag'] == 'flagged'
    live_server['db'].photo_review.set_flag(pids[0], 'rejected')
    live_server["db"].commit()
    page.locator('[data-rq-flag="flagged"]').click()
    expect(page.locator('#rqFlag')).to_contain_text('flag changed elsewhere')
    assert live_server['db'].photos.get(pids[0])['flag'] == 'rejected'
    expect(page.locator('[data-rq-flag="flagged"]')).to_be_disabled()
    page.locator('#rqRefresh').click()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: rejected')
    page.locator('[data-rq-flag="flagged"]').click()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: flagged')
    assert live_server['db'].photos.get(pids[0])['flag'] == 'flagged'


def test_busy_library_review_choice_survives_reload_until_explicit_save(page, live_server, tmp_path):
    pids, _, collection = seed_queue(live_server, tmp_path)
    open_queue(page, live_server, collection)
    runner = live_server['app']._job_runner
    writes = []
    page.on('request', lambda request: writes.append(request.url) if request.url.endswith('/flag') else None)
    with runner.workspace_mutation(live_server['db'].catalog_key, exclusive=True, label="source cleanup"):
        page.locator('[data-rq-flag="rejected"]').click()
        expect(page.locator('#rqFlag')).to_contain_text(f'flag edit for photo {pids[0]}')
        expect(page.locator('#rqFlag')).to_contain_text('source cleanup')
        expect(page.locator('#rqPendingFlag')).to_contain_text('Unsaved review choice: Reject photo')
        expect(page.locator('[data-rq-flag="rejected"]')).to_be_disabled()
        expect(page.locator('#rqProgress')).to_contain_text('inspected here: 0')
        page.reload()
        expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: flagged')
        expect(page.locator('#rqPendingFlag')).to_contain_text('Unsaved review choice: Reject photo')
        expect(page.locator('#rqDiscardPendingFlag')).to_be_visible()
        assert len(writes) == 1
        assert live_server['db'].photos.get(pids[0])['flag'] == 'flagged'
    page.locator('#rqRefresh').click()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: flagged')
    expect(page.locator('#rqPendingFlag')).to_contain_text('Unsaved review choice: Reject photo')
    assert len(writes) == 1
    page.locator('[data-rq-flag="rejected"]').click()
    expect(page.locator('#rqFlag')).to_contain_text('Current catalog flag: rejected')
    expect(page.locator('#rqPendingFlag')).to_be_empty()
    expect(page.locator('#rqDiscardPendingFlag')).to_be_hidden()
    assert len(writes) == 2
    assert live_server['db'].photos.get(pids[0])['flag'] == 'rejected'


def test_invalid_filter_handoff_keeps_review_closed(page, live_server):
    page.goto(live_server['url'] + '/review?filters=invalid')
    expect(page.locator('#toastContainer')).to_contain_text('Could not initialize Identify')
    expect(page.locator('.card')).to_have_count(0)
    expect(page.locator('#rqContent')).to_be_hidden()


def test_review_queue_library_and_collection_inspection_do_not_leak(page, live_server, tmp_path):
    _, _, collection = seed_queue(live_server, tmp_path)
    open_queue(page, live_server, collection)
    page.locator('#rqInspected').click()
    expect(page.locator('#rqProgress')).to_contain_text('inspected here: 1')
    page.locator('#collectionFilter').select_option('all')
    expect(page.locator('#rqProgress')).to_contain_text('inspected here: 0')
    page.locator('#collectionFilter').select_option(str(collection))
    expect(page.locator('#rqProgress')).to_contain_text('inspected here: 1')


def test_flock_coverage_survives_reload_and_reopens_on_region_change(page, live_server, tmp_path):
    from subjects import select_primary

    db = live_server["db"]
    pids, subjects, collection = seed_queue(live_server, tmp_path)
    for index, pid in enumerate(pids):
        db.conn.execute("UPDATE photos SET timestamp=?, burst_id='flight' WHERE id=?",
                        (f"2025-01-01 10:00:00.{index}00", pid))
        select_primary(db, pid, subjects[index][index])
    extra, = db.detections.save(pids[0], [
        {"box": {"x": .11, "y": .11, "w": .2, "h": .2}, "confidence": .01, "category": "animal"},
    ], detector_model="secondary")
    db.commit()
    open_queue(page, live_server, collection)
    rows = page.locator("#rqAnimals > div")
    expect(rows).to_have_count(3)
    expect(rows.last).to_contain_text("Below detector confidence threshold")
    rows.last.get_by_role("button").click()
    expect(page.locator("#rqSubject")).to_have_value(str(extra))
    rows.last.get_by_role("combobox").select_option("Excluded duplicate")
    page.locator("#rqSubject").select_option(str(subjects[0][0]))
    page.locator("#rqSplit").click()
    page.locator("#rqClipped").click()
    expect(rows).to_have_count(5)
    for i in (0, 1, 3, 4):
        rows.nth(i).get_by_role("combobox").select_option("Inspected animal")
    rows.nth(3).get_by_role("textbox").fill("Upper bird in overlapping pair")
    expect(page.locator("#rqCoverageStatus")).to_contain_text("Incomplete · 3 region candidates · 4 inspected animals")
    page.locator("#rqConfirmCoverage").check()
    page.reload()
    expect(page.locator("#rqConfirmCoverage")).to_be_checked()
    expect(rows.nth(3).get_by_role("textbox")).to_have_value("Upper bird in overlapping pair")
    page.locator("#rqNext").click()
    expect(page.locator("#rqComparison")).to_contain_text(f"crop of region {subjects[1][1]}")
    expect(page.locator("#rqComparison")).to_contain_text("Possible subject switch")
    page.locator("#rqSubject").select_option(str(subjects[1][0]))
    expect(page.locator("#rqComparison")).to_contain_text("Boxes overlap")
    db.detections.save(pids[0], [
        {"box": {"x": .4, "y": .1, "w": .1, "h": .1}, "confidence": .7, "category": "animal"},
    ], detector_model="new")
    db.commit()
    page.locator("#rqPrevious").click()
    expect(page.locator("#rqCoverageStatus")).to_contain_text("Incomplete · 4 region candidates · 0 inspected animals")
    expect(page.locator("#rqConfirmCoverage")).to_be_disabled()
    page.locator("#rqPrior summary").click()
    expect(page.locator("#rqPriorNotes")).to_contain_text("Upper bird in overlapping pair")
    assert [db.photos.get(pid)["flag"] for pid in pids] == ["flagged", "rejected"]


def test_empty_photo_needs_full_frame_confirmation(page, live_server, tmp_path):
    db = live_server["db"]
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Empty sky")
    path = tmp_path / "sky.jpg"
    Image.new("RGB", (320, 240), "skyblue").save(path)
    pid = photo_ingest.add_photo(db, folder_id=folder, filename=path.name, extension=".jpg",
                                 file_size=path.stat().st_size, file_mtime=path.stat().st_mtime)
    db.commit()
    page.goto(live_server["url"] + f"/review?photo_id={pid}")
    page.locator("#rqEnabled").check()
    expect(page.locator("#rqCoverageStatus")).to_contain_text("Incomplete · 0 region candidates")
    page.locator("#rqInspected").click()
    expect(page.locator("#rqConfirmCoverage")).not_to_be_checked()
    page.locator("#rqConfirmCoverage").check()
    expect(page.locator("#rqCoverageStatus")).to_contain_text("full frame confirmed empty")
    page.locator("#rqUnlocalized").click()
    expect(page.locator("#rqConfirmCoverage")).to_be_disabled()
    expect(page.locator("#rqCoverageStatus")).to_contain_text("1 unresolved")


def test_review_collection_picker_disables_unresolvable_rules(page, live_server):
    db = live_server["db"]
    broken_id = db.collections.add("Broken rules", json.dumps([
        {"field": "nonexistent_field", "op": "is", "value": 1},
    ]))
    valid_id = db.collections.add("Available collection", json.dumps([]))
    db.commit()
    page.goto(live_server["url"] + "/review", wait_until="domcontentloaded")
    picker = page.locator("#collectionFilter")
    broken = picker.locator(f'option[value="{broken_id}"]')
    expect(broken).to_be_disabled()
    expect(broken).to_contain_text("unavailable")
    expect(picker.locator(f'option[value="{valid_id}"]')).to_be_enabled()
