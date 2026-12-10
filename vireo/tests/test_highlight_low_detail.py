"""A frame low on subject detail does not lead its species on Highlights.

The fixture is one species' measured photos from a real morning: a burst of
a parakeet shot through fog (photos 10327 to 10486, subject detail under
3,800) and bursts of the same bird in clear air minutes later (10714 to
10770, about 13,000 to 42,000). The eye window of hazy frame 10484
measures as sharp as the clear frames' windows, and haze lowers the noise
and background-variance measurements the score rewards, so the bucket used
to lead with it.
"""

import json
import os

import pytest
from highlights_payload import (
    LOW_DETAIL_REASON,
    LOW_DETAIL_SHARE,
    _detail_share,
    _highlight_score_bucket,
)

FIXTURE = os.path.join(
    os.path.dirname(__file__), "fixtures", "highlights_cross_encounter_bucket.json",
)
HAZY = (10484, 10467)
CLEAR = (10770, 10719, 10718)


def _bucket(*, with_detail=True):
    with open(FIXTURE, encoding="utf-8") as handle:
        data = json.load(handle)
    photos = [dict(zip(data["columns"], row, strict=True)) for row in data["rows"]]
    for photo in photos:
        # Exercise the detail limit on otherwise eligible eye measurements.
        # Production supplies this flag before calling _highlight_score_bucket.
        photo["eye_reliable"] = photo["eye_tenengrad"] is not None
        photo["flag"] = "none"
        if not with_detail:
            del photo["subject_detail"]
    return photos


def test_hazy_frame_ranks_below_the_clear_frames_of_its_species():
    photos = _bucket()
    _highlight_score_bucket(photos, picked_first=True)
    order = [p["id"] for p in photos]
    by_id = {p["id"]: p for p in photos}

    assert order[0] == 10719
    for hazy in HAZY:
        assert LOW_DETAIL_REASON in by_id[hazy]["reasons"]
        assert "strong eye focus" not in by_id[hazy]["reasons"]
        assert all(order.index(hazy) > order.index(clear) for clear in CLEAR)
    for clear in CLEAR:
        assert LOW_DETAIL_REASON not in by_id[clear]["reasons"]
    # The focus part the card shows is the limited one.
    assert by_id[10484]["score_parts"]["focus"] < LOW_DETAIL_SHARE


def test_no_frame_of_the_clear_burst_is_called_low_on_detail():
    photos = _bucket()
    _highlight_score_bucket(photos, picked_first=True)
    low = {p["id"] for p in photos if LOW_DETAIL_REASON in p["reasons"]}
    clear_burst = {p["id"] for p in photos if 10714 <= p["id"] <= 10770}
    hazy_burst = {p["id"] for p in photos if 10327 <= p["id"] <= 10486}
    assert len(clear_burst) > 30
    assert not low & clear_burst
    assert hazy_burst <= low


def test_without_the_detail_measurement_the_bucket_keeps_its_order():
    """A photo whose subject detail was never measured is not called low on
    detail: the bucket ranks as it does without the measurement, which is
    the order that led with the hazy frame."""
    photos = _bucket(with_detail=False)
    _highlight_score_bucket(photos, picked_first=True)
    assert photos[0]["id"] == 10484
    assert "strong eye focus" in photos[0]["reasons"]
    assert all(LOW_DETAIL_REASON not in p["reasons"] for p in photos)


def test_clear_frames_keep_their_scores():
    """The limit moves only the photos it names."""
    limited, plain = _bucket(), _bucket(with_detail=False)
    _highlight_score_bucket(limited, picked_first=True)
    _highlight_score_bucket(plain, picked_first=True)
    plain_scores = {p["id"]: p["highlight_score"] for p in plain}
    for photo in limited:
        if LOW_DETAIL_REASON in photo["reasons"]:
            assert photo["highlight_score"] <= plain_scores[photo["id"]]
        else:
            assert photo["highlight_score"] == plain_scores[photo["id"]]


@pytest.mark.parametrize(
    ("detail", "reference", "expected"),
    [
        (1913.0, 15400.0, pytest.approx(1913.0 / 15400.0)),
        (3849.0, 15400.0, pytest.approx(3849.0 / 15400.0)),
        (3850.0, 15400.0, None),
        (14010.0, 15400.0, None),
        (0.0, 15400.0, 0.0),
        (None, 15400.0, None),
        (1913.0, None, None),
        (1913.0, 0.0, None),
    ],
)
def test_detail_share(detail, reference, expected):
    assert _detail_share({"subject_detail": detail}, reference) == expected


def test_a_bucket_of_similar_detail_limits_nothing():
    photos = [
        {"id": i, "quality_score": 0.6, "subject_tenengrad": 9000.0 + i,
         "bg_tenengrad": 5000.0, "subject_detail": detail, "flag": "none"}
        for i, detail in enumerate((6000.0, 9000.0, 12000.0, 20000.0), start=1)
    ]
    _highlight_score_bucket(photos, picked_first=True)
    assert all(LOW_DETAIL_REASON not in p["reasons"] for p in photos)


def test_species_best_reads_the_stored_detail(app_and_db):
    """The candidate query carries ``subject_detail`` to the score."""
    from services import keyword_tagging

    app, db = app_and_db
    folder_id = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES ('/fog', 'fog', 'ok')",
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db._ws_id(), folder_id),
    )
    keyword = db.keywords.add("Monk Parakeet", is_species=True)
    # (eye window, subject detail): the hazy frame holds the sharpest eye
    # window and an eighth of the detail.
    rows = {"hazy.jpg": (90000.0, 1900.0), "clear.jpg": (80000.0, 15000.0),
            "clear2.jpg": (70000.0, 14000.0)}
    for name, (eye, detail) in rows.items():
        photo_id = db.conn.execute(
            "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag, "
            "subject_tenengrad, bg_tenengrad, eye_tenengrad, subject_detail, crop_complete) "
            "VALUES (?, ?, '2026-12-08T08:00:00', 0.7, 'none', 9000, 9000, ?, ?, 1.0)",
            (folder_id, name, eye, detail),
        ).lastrowid
        keyword_tagging.tag_photo(db, photo_id, keyword)
    db.commit()

    data = app.test_client().get(
        "/api/species-best", query_string={"per_species": 3},
    ).get_json()
    photos = data["species"][0]["photos"]
    assert [p["filename"] for p in photos] == ["clear.jpg", "clear2.jpg", "hazy.jpg"]
    assert LOW_DETAIL_REASON in photos[2]["reasons"]
