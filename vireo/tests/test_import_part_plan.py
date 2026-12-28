"""How a split import sizes its parts and where it cuts them."""

from datetime import datetime, timedelta
from pathlib import Path

import local_processing
import pytest
from import_job.part_plan import PartUnit, build_units, next_part
from local_processing import GIB, estimate_parts, estimate_required_bytes, max_source_bytes

START = datetime(2026, 5, 1, 8, 0, 0)


@pytest.mark.parametrize("usable", [0, 1, 5 * GIB, 5 * GIB + 1, 25 * GIB - 1, 25 * GIB, 25 * GIB + 3, 190 * GIB + 7])
def test_largest_selection_is_exactly_what_the_single_import_check_accepts(usable):
    size = max_source_bytes(usable)
    assert size == 0 or estimate_required_bytes(size) <= usable
    assert estimate_required_bytes(size + 1) > usable


def test_estimate_counts_the_working_copies_each_part_leaves_behind():
    parts, covered = estimate_parts(190 * GIB, 500 * GIB)
    assert (parts, covered) == (5, 500 * GIB)
    assert estimate_parts(190 * GIB, 100 * GIB) == (1, 100 * GIB)


def test_estimate_reports_what_fits_when_the_disk_fills_first():
    parts, covered = estimate_parts(30 * GIB, 500 * GIB)
    assert parts > 1
    assert 24 * GIB < covered < 500 * GIB
    assert estimate_parts(5 * GIB, 500 * GIB) == (0, 0)


def _units(*minutes, size=10):
    return [PartUnit((f"{i}",), size, START + timedelta(minutes=m)) for i, m in enumerate(minutes)]


def test_part_ends_at_the_longest_pause_near_the_limit():
    units = _units(0, 1, 2, 3, 4, 5, 6, 7, 60, 61, 62, 63)
    # Ten fit; the long pause is after the eighth.
    assert next_part(units, 100) == 8


def test_a_pause_too_far_below_the_limit_does_not_shrink_the_part():
    units = _units(0, 1, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209)
    assert next_part(units, 100) == 10


def test_part_takes_everything_that_fits_and_nothing_that_does_not():
    units = _units(0, 1, 2)
    assert next_part(units, 30) == 3
    assert next_part(units, 9) == 0


def test_companions_and_colliding_names_stay_in_one_part():
    card, other = Path("/card/100"), Path("/second/100")
    files = {
        card / "DSC_0001.NEF": START, card / "DSC_0001.JPG": START,
        card / "DSC_0002.NEF": START + timedelta(hours=1),
        # Another camera's file that lands under the same name the same day.
        other / "dsc_0002.nef": START + timedelta(hours=5),
        # The same name on another day lands in another folder.
        other / "DSC_0001.NEF": START + timedelta(days=1),
    }
    units = build_units(dict.fromkeys(files, 5), files, "%Y/%Y-%m-%d")
    assert [set(unit.paths) for unit in units] == [
        {str(card / "DSC_0001.NEF"), str(card / "DSC_0001.JPG")},
        {str(card / "DSC_0002.NEF"), str(other / "dsc_0002.nef")},
        {str(other / "DSC_0001.NEF")},
    ]
    assert [unit.size for unit in units] == [10, 10, 5]


def test_undated_files_come_last():
    undated, dated = Path("/card/b.jpg"), Path("/card/a.jpg")
    files = {undated: None, dated: START}
    assert [unit.paths for unit in build_units(dict.fromkeys(files, 1), files, "")] == [(str(dated),), (str(undated),)]


def test_usable_bytes_keeps_the_reserve(monkeypatch):
    monkeypatch.setattr(local_processing.shutil, "disk_usage", lambda _path: type("U", (), {"free": 12 * GIB})())
    assert local_processing.usable_bytes("/x") == 2 * GIB
