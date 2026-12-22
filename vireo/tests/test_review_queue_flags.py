"""Queue resume never replays flags; explicit changes compare the displayed flag."""
import pytest
from services.edit_history import undo_last_edit
from services.photo_review import FlagConflict, PhotoReviewService


def test_stale_review_flag_preserves_concurrent_flag_and_history(client_with_photo):
    app, db, photo_id = client_with_photo
    client = app.test_client()
    before = client.get(f'/api/photos/{photo_id}').get_json()
    assert before['flag'] == 'none'
    assert client.post(f'/api/photos/{photo_id}/flag', json={'flag': 'flagged'}).status_code == 200
    response = client.post(f'/api/photos/{photo_id}/flag', json={
        'flag': 'rejected', 'observed_flag': before['flag'],
    })
    assert response.status_code == 409
    assert response.get_json()['code'] == 'flag_conflict'
    assert client.get(f'/api/photos/{photo_id}').get_json()['flag'] == 'flagged'
    edits = db.edit_history.list_recent()
    assert len([e for e in edits if e['action_type'] == 'flag']) == 1


def test_matching_flag_allows_explicit_change_and_undo(client_with_photo):
    app, db, photo_id = client_with_photo
    client = app.test_client()
    client.post(f'/api/photos/{photo_id}/flag', json={'flag': 'rejected'})
    response = client.post(f'/api/photos/{photo_id}/flag', json={
        'flag': 'flagged', 'observed_flag': 'rejected',
    })
    assert response.status_code == 200
    assert client.get(f'/api/photos/{photo_id}').get_json()['flag'] == 'flagged'
    latest = db.edit_history.list_recent()[0]
    assert latest['action_type'] == 'flag'
    assert db.conn.execute('SELECT old_value FROM edit_history_items WHERE edit_id=?', (latest['id'],)).fetchone()[0] == 'rejected'
    undo_last_edit(db)
    assert db.photos.get(photo_id)['flag'] == 'rejected'


@pytest.mark.parametrize('baseline', [None, True, 4, '', 'accepted', {}, []])
def test_invalid_flag_baseline_is_rejected(client_with_photo, baseline):
    app, _, photo_id = client_with_photo
    client = app.test_client()
    response = client.post(f'/api/photos/{photo_id}/flag', json={'flag': 'rejected', 'observed_flag': baseline})
    assert response.status_code == 400
    assert client.get(f'/api/photos/{photo_id}').get_json()['flag'] == 'none'


def test_flag_compare_occurs_after_writer_lock(client_with_photo, monkeypatch):
    _, db, photo_id = client_with_photo
    original = db.transaction
    from contextlib import contextmanager

    @contextmanager
    def racing_transaction(**options):
        # Another completed writer wins just before this writer enters its lock.
        db.photo_review.set_flag(photo_id, 'flagged')
        db.commit()
        with original(**options):
            yield
    monkeypatch.setattr(db, 'transaction', racing_transaction)
    with pytest.raises(FlagConflict):
        PhotoReviewService(db).set_flag(photo_id, 'rejected', observed_flag='none')
    assert db.photos.get(photo_id)['flag'] == 'flagged'


def test_stale_catalog_key_cannot_write_a_visible_photo(client_with_photo):
    app, db, photo_id = client_with_photo
    client = app.test_client()
    observed_workspace = db.catalog_key + 1
    response = client.post(f'/api/photos/{photo_id}/flag', json={
        'flag': 'rejected', 'observed_flag': 'none', 'observed_workspace_id': observed_workspace,
    })
    assert response.status_code == 409
    assert response.get_json()['code'] == 'workspace_changed'
    assert db.photos.get(photo_id)['flag'] == 'none'


def test_matching_workspace_and_flag_guard_allows_write(client_with_photo):
    app, db, photo_id = client_with_photo
    response = app.test_client().post(f'/api/photos/{photo_id}/flag', json={
        'flag': 'flagged', 'observed_flag': 'none', 'observed_workspace_id': db.catalog_key,
    })
    assert response.status_code == 200
    assert db.photos.get(photo_id)['flag'] == 'flagged'
    assert len(db.edit_history.list_recent()) == 1
