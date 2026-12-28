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
    _sort_highlights_first,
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


def test_reliable_eye_scores_change_only_when_capped():
    limited, plain = _bucket(), _bucket(with_detail=False)
    _highlight_score_bucket(limited, picked_first=True)
    _highlight_score_bucket(plain, picked_first=True)
    plain_scores = {p["id"]: p["highlight_score"] for p in plain}
    for photo in limited:
        if not photo["eye_reliable"]:
            continue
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
    # A low relative rank can still earn the label. Check the uncapped blend.
    for i, photo in enumerate(reversed(photos)):
        gradient = photo["subject_tenengrad"]
        expected = 0.70 * (i + 0.5) / 4 + 0.30 * gradient / (gradient + 5000)
        assert photo["score_parts"]["focus"] == round(expected, 3)


def _photo(photo_id, detail, **measurements):
    return {"id": photo_id, "subject_detail": detail, "quality_score": 0.6,
            "flag": "none", **measurements}


def test_detail_reverses_the_proxy_lead_and_keeps_eye_and_curated_order():
    small = _photo(1, 40, subject_tenengrad=100, bg_tenengrad=10,
                   eye_tenengrad=200, eye_reliable=False)
    clear = _photo(2, 80, subject_tenengrad=50, eye_tenengrad=90, eye_reliable=True)
    picked = _photo(3, 70, subject_tenengrad=45, eye_tenengrad=60,
                    eye_reliable=True, flag="flagged")
    saved = _photo(4, 50, subject_tenengrad=25, flag="flagged")
    photos = [small, clear, picked, saved]
    legacy = [dict(p, subject_detail=None) for p in photos]
    compact = [p.copy() for p in photos]
    _highlight_score_bucket(legacy, picked_first=True)
    assert legacy[2]["id"] == small["id"]
    _highlight_score_bucket(photos, picked_first=True)
    _highlight_score_bucket(compact, picked_first=True, include_score_parts=False)
    for rows in (photos, compact):
        _sort_highlights_first(rows, {saved["id"]: 1})
        assert [p["id"] for p in rows] == [4, 3, 2, 1]
    assert compact == [{k: v for k, v in p.items() if k != "score_parts"} for p in photos]
    assert clear["highlight_score"] == legacy[3]["highlight_score"]
    assert "strong eye focus" in clear["reasons"]
    assert small["score_parts"]["focus"] == round(0.70 * 0.125 + 0.30 * 100 / 110, 3)


def test_without_eyes_higher_detail_beats_stronger_frame_gradients():
    small = _photo(1, 40, subject_tenengrad=100, bg_tenengrad=20)
    clear = _photo(2, 80, subject_tenengrad=60, bg_tenengrad=20)
    photos = [small, clear]
    _highlight_score_bucket(photos, picked_first=True)
    assert photos[0] is clear
    assert clear["score_parts"]["focus"] == 0.75
    assert "strong subject detail" in clear["reasons"]


def test_detail_without_contrast_counts_ties_and_respects_size_and_unscored_tiers():
    low = _photo(1, 40)
    high = _photo(2, 80, subject_tenengrad=1)
    tiny = _photo(3, 80, focus_claimable=False)
    unscored = _photo(4, 60, quality_score=None, subject_tenengrad=None)
    photos = [low, high, tiny, unscored]
    _highlight_score_bucket(photos, picked_first=True)
    assert photos[-1] is unscored
    assert high["score_parts"]["focus"] == tiny["score_parts"]["focus"] == 0.75
    assert "strong subject detail" in high["reasons"]
    assert "strong subject detail" not in tiny["reasons"]
    assert low["score_parts"]["focus"] == 0.125
    assert LOW_DETAIL_REASON in low["reasons"]
    assert "soft subject" not in low["reasons"]


@pytest.mark.parametrize("invalid", [None, -1, float("nan"), float("inf")])
def test_invalid_or_unrelated_detail_does_not_supply_a_peer_or_cap(invalid):
    valid = _photo(1, 50, subject_tenengrad=30)
    other = _photo(2, invalid, subject_tenengrad=60)
    photos = [valid, other, _photo(3, 900, scored_region_is_background=True),
              _photo(4, 900, species_presence="in_frame")]
    _highlight_score_bucket(photos, picked_first=True)
    assert valid["score_parts"]["focus"] == 0.25
    assert "soft subject" in valid["reasons"]
    assert other["score_parts"]["focus"] == 0.75
    assert "strong focus" in other["reasons"]


def test_zero_detail_gets_no_contrast_credit_even_with_zero_reference():
    photos = [_photo(i, 0, subject_tenengrad=100, bg_tenengrad=1) for i in (1, 2)]
    _highlight_score_bucket(photos)
    for photo in photos:
        assert photo["score_parts"]["focus"] == 0
        assert LOW_DETAIL_REASON in photo["reasons"]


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


def test_a_measured_subject_ranks_before_its_quality_score_is_written():
    """The first frame of the day has no located animal and no measurements.
    The later ones were measured but have no quality score yet."""
    unmeasured = _photo(1, None, quality_score=None, subject_tenengrad=None)
    soft = _photo(2, 40, quality_score=None, subject_tenengrad=50)
    sharp = _photo(3, 80, quality_score=None, subject_tenengrad=50)
    photos = [unmeasured, soft, sharp]
    _highlight_score_bucket(photos, picked_first=True)
    assert photos == [sharp, soft, unmeasured]


def test_a_missing_quality_score_is_not_scored_as_the_worst():
    known = _photo(1, 60, quality_score=0.0, subject_tenengrad=50)
    unknown = _photo(2, 60, quality_score=None, subject_tenengrad=50)
    _highlight_score_bucket([known, unknown], picked_first=True)
    assert unknown["highlight_score"] > known["highlight_score"]


def test_unmeasured_photos_with_a_located_animal_come_first():
    blank = _photo(1, None, quality_score=None, subject_tenengrad=None, timestamp="2026-01-01T08:00")
    located = _photo(
        2, None, quality_score=None, subject_tenengrad=None, timestamp="2026-01-01T09:00",
        animal_located=True,
    )
    photos = [blank, located]
    _highlight_score_bucket(photos, picked_first=True)
    assert photos == [located, blank]
