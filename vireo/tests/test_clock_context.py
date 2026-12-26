"""Camera Clocks distinguishes GPS, tagged locations and unusual lighting."""

import json
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
import time_zones
from camera_clock import ClockFrame, analyze_camera
from capture_time import capture_time_plan
from clock_context import ClockPlace, bright_exposure, solar_elevation
from services import camera_clocks, keyword_tagging, photo_ingest, workspace_folders

PARK = ClockPlace(1, "Coastal Park", None, None, True)
PIN = replace(PARK, latitude=-27.5, longitude=-48.4)
START = datetime(2026, 12, 6, 2, 30)


def _lookup(_lat, lon, utc):
    return ("America/Sao_Paulo", -180) if lon > -80 else ("America/Los_Angeles", -480)


def _frame(i, **kwargs):
    return ClockFrame(i, f"DSC_{1000 + i}.NEF", START + timedelta(minutes=i), -480,
                      "Camera #1", i, **kwargs)


def _afternoon(i):
    instant = START + timedelta(hours=17, minutes=i)
    return replace(_frame(i, place=PARK), captured=instant - timedelta(hours=3),
                   offset_minutes=-180, gps_utc=instant, latitude=PIN.latitude, longitude=PIN.longitude)


def test_same_place_across_long_break_recommends_only_early_frames(db, tmp_path, monkeypatch):
    """A full audit, including the SQL projection and the capture-time guard."""
    monkeypatch.setattr(time_zones, "available", lambda: True)
    monkeypatch.setattr(time_zones, "local_zone", _lookup)
    folder = workspace_folders.add_folder(db, str(tmp_path / "day"), name="day")
    tag = db.keywords.add(PARK.name, kw_type="location")
    ids = []
    for i in range(6):
        frame = _frame(i) if i < 3 else _afternoon(i)
        pid = photo_ingest.add_photo(db, folder, frame.filename, ".nef", 1, 0.0, timestamp=frame.captured.isoformat())
        ids.append(pid)
        data = {
            "EXIF": {"Model": "Camera", "DateTimeOriginal": frame.captured.strftime("%Y:%m:%d %H:%M:%S"),
                     "OffsetTimeOriginal": "-08:00" if i < 3 else "-03:00",
                     "ExposureTime": 0.004, "FNumber": 6.3, "ISO": 64, "Flash": 0},
            "MakerNotes": {"ShutterCount": i, "SerialNumber": 1},
        }
        if frame.gps_utc:
            data["Composite"] = {"GPSDateTime": frame.gps_utc.strftime("%Y:%m:%d %H:%M:%SZ"),
                                 "GPSLatitude": frame.latitude, "GPSLongitude": frame.longitude}
        db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps(data), pid))
        keyword_tagging.tag_photo(db, pid, tag)
    db.commit()

    before = db.photos.capture_time_states(ids)
    [finding] = camera_clocks.check_camera_clocks(db)["findings"]
    assert db.photos.capture_time_states(ids) == before
    assert "tagged location" in finding["summary"]
    [fix] = finding["fixes"]
    assert fix["refs"] == ids[:3]
    assert fix["recommended"] and fix["target_offset"] == "-03:00" and fix["shift_minutes"] == 300
    assert "02:30:00 -08:00" in fix["example"] and "07:30:00 -03:00" in fix["example"]
    assert "3 other photos" in fix["explanation"] and PARK.name in fix["explanation"]
    assert any("in daylight" in s for s in finding["evidence"])
    assert any("3 distinct fixes" in s for s in finding["evidence"])
    assert capture_time_plan(db, fix["refs"], fix)[0] == ids[:3]

    # An ambiguous tag should invalidate the saved correction and exclude just this photo.
    keyword_tagging.tag_photo(db, ids[0], db.keywords.add("Second place", kw_type="location"))
    db.commit()
    with pytest.raises(RuntimeError, match="evidence changed"):
        capture_time_plan(db, fix["refs"], fix)
    [finding] = camera_clocks.check_camera_clocks(db)["findings"]
    assert finding["fixes"][0]["refs"] == ids[1:3]


def test_inference_does_not_spread_to_neighbors_or_change_the_instant():
    morning = [_frame(i, place=PARK) for i in range(3)]
    rest = [_frame(3), _frame(4, place=replace(PARK, id=2)), *map(_afternoon, range(5, 8))]
    [fix] = analyze_camera(morning + rest, zone_lookup=_lookup).fixes
    assert fix.frames == morning
    corrected = [replace(f, offset_minutes=fix.target_offset,
                         captured=f.captured + timedelta(minutes=fix.shift_minutes)) for f in morning]
    assert [f.instant() for f in corrected] == [f.instant() for f in morning]
    assert analyze_camera(corrected + rest[2:], zone_lookup=_lookup) is None
    assert analyze_camera(morning + rest, use_gps=False, zone_lookup=_lookup) is None
    assert analyze_camera(morning + rest, zone_lookup=None) is None


@pytest.mark.parametrize("case", ["other_day", "reused_fix", "multiple_zones", "conflicting_pin"])
def test_no_location_transfer_from_ambiguous_evidence(case):
    anchors = list(map(_afternoon, range(3, 6)))
    early = _frame(0, place=PARK)
    if case == "other_day":
        early = replace(early, captured=START - timedelta(days=1))
    if case == "reused_fix":
        anchors = [replace(f, gps_utc=anchors[0].gps_utc) for f in anchors]
    if case == "multiple_zones":
        # The extra frame supplies another position for the same tag, without its own offset.
        anchors.append(replace(_afternoon(6), offset_minutes=None, longitude=-118))
    if case == "conflicting_pin":
        place = replace(PIN, longitude=-118)
        early = replace(early, place=place, offset_minutes=-360)
        anchors = [replace(f, place=place) for f in anchors]
    assert analyze_camera([early, *anchors], zone_lookup=_lookup) is None


def test_coordinate_tag_offers_alternatives_and_never_overrides_gps():
    tagged = _frame(0, place=PIN)
    other = _frame(1, place=replace(PIN, id=2, name="Another place"))
    gps = _frame(2, place=PIN, latitude=33, longitude=-118)
    assert analyze_camera([gps], zone_lookup=_lookup) is None
    problem = analyze_camera([tagged, other, _frame(3)], zone_lookup=_lookup)
    assert len({fix.group for fix in problem.fixes}) == 2
    assert {(fix.frames[0].ref, fix.shift_minutes) for fix in problem.fixes} == {(0, 0), (0, 300), (1, 0), (1, 300)}
    assert all(len(fix.frames) == 1 and not fix.recommended for fix in problem.fixes)
    assert all("location tag" in fix.explanation for fix in problem.fixes)
    assert not any("GPS position" in line for line in problem.evidence)


def test_unknown_tag_provenance_is_review_only():
    problem = analyze_camera([_frame(0, place=replace(PIN, manual=False))], zone_lookup=_lookup)
    assert problem.fixes == []
    assert any("Verify the location tag" in s and PARK.name in s for s in problem.evidence)


def test_offsets_recomputed_for_each_instant_across_daylight_saving():
    def transition(lat, lon, utc):
        return ("Example", -240 if utc < datetime(2026, 11, 1, 6) else -300)

    early = replace(_frame(0, place=PIN), captured=datetime(2026, 11, 1, 0), offset_minutes=-240)
    late = replace(_frame(1, place=PIN), captured=datetime(2026, 11, 1, 4), offset_minutes=-240)
    problem = analyze_camera([early, late], zone_lookup=transition)
    assert all(f.frames == [late] and f.target_offset == -300 for f in problem.fixes)
    assert {f.shift_minutes for f in problem.fixes} == {0, -60}


def test_daylight_can_prompt_review_without_proposing_a_rewrite():
    dark = [replace(_frame(i, place=PIN, bright=True), offset_minutes=-180) for i in range(3)]
    problem = analyze_camera(dark, zone_lookup=_lookup)
    assert problem.fixes == [] and "night" in problem.summary
    assert any("Artificial lighting" in s and dark[0].filename in s for s in problem.evidence)
    assert analyze_camera([replace(f, captured=START) for f in dark], zone_lookup=_lookup) is None
    assert analyze_camera([replace(f, bright=False) for f in dark], zone_lookup=_lookup) is None
    assert analyze_camera([replace(f, place=None) for f in dark], zone_lookup=_lookup) is None
    assert analyze_camera([replace(f, captured=f.captured + timedelta(hours=5)) for f in dark],
                          zone_lookup=_lookup) is None


def test_solar_position_and_flash_filter():
    assert solar_elevation(START + timedelta(hours=3), PIN.latitude, PIN.longitude) < -12
    assert solar_elevation(START + timedelta(hours=8), PIN.latitude, PIN.longitude) > 0
    assert solar_elevation(datetime(2024, 6, 21, 0), 80, 0) > 0  # Midnight sun
    assert solar_elevation(datetime(2024, 12, 21, 12), 80, 0) < -12
    assert bright_exposure(.004, 6.3, 64, 0)
    assert bright_exposure(.004, 6.3, 64, 16)
    for flash in [1, 9, 65, None, "off", -1]:
        assert not bright_exposure(.004, 6.3, 64, flash)
    for value in [0, -1, None, float("inf"), float("nan")]:
        assert not bright_exposure(value, 6.3, 64, 0)
    assert not bright_exposure(.004, 6.3, 12800, 0)


def test_tag_confirming_rapid_switch_keeps_only_the_order_preserving_option():
    early = replace(_frame(0, place=PIN), offset_minutes=-180)
    middle = replace(_frame(1, place=PIN), captured=START + timedelta(hours=3, minutes=1), offset_minutes=0)
    late = replace(_frame(2, place=PIN), offset_minutes=-180)
    problem = analyze_camera([early, middle, late], zone_lookup=_lookup)
    [fix] = problem.fixes
    assert fix.frames == [middle] and fix.target_offset == -180 and fix.shift_minutes == -180
    assert "shot order" in fix.explanation and PIN.name in fix.explanation
