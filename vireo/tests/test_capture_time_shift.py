"""The file beside a photo ends a correction at the photo's corrected time."""

import subprocess
from datetime import datetime

import capture_time_verification as verification
import metadata
import pytest
from capture_time_shift import Shift, companion_shift
from PIL import Image
from services import workspace_folders
from test_capture_time_copies import exiftool, read  # noqa: F401
from test_capture_time_verification import AFTER, BEFORE, add, correct

PHOTO = (datetime(2026, 12, 6, 2, 30, 9, 60000), "-08:00")
EXPORTED = "2026:12:08 20:00:00"


def shift_of(taken, zone, digitized=None, modified=None, photo=PHOTO, minutes=300, target="-03:00", **offsets):
    exif = {"ExifIFD:DateTimeOriginal": taken, "ExifIFD:CreateDate": digitized or taken,
            "IFD0:ModifyDate": modified or taken,
            **{f"ExifIFD:{tag}": offsets.get(tag, zone) for tag in verification.OFFSETS}}
    return companion_shift({key: value for key, value in exif.items() if value}, photo, minutes, target)


@pytest.mark.parametrize(("taken", "zone", "minutes"), [
    (BEFORE, "-08:00", 300),
    ("2026:12:06 04:30:09", "-06:00", 180),
    ("2026:12:06 10:30:09", "Z", -180),
    (AFTER, "-03:00", 0),
    # Only the clock time was corrected before.
    (AFTER, "-08:00", 0),
    # The same clock time with an offset that is wrong, missing or unreadable.
    (BEFORE, "-06:00", 300),
    (BEFORE, None, 300),
    (BEFORE, "local", 300),
    # The two files of one shot can be stamped a second apart.
    ("2026:12:06 02:30:10", "-08:00", 300),
])
def test_every_date_reaches_the_corrected_time(taken, zone, minutes):
    assert shift_of(taken, zone) == Shift.same(minutes, "-03:00")


@pytest.mark.parametrize(("taken", "zone"), [
    ("2026:12:06 03:30:09", "-08:00"), ("2026:12:06 02:31:10", "-08:00"),
    ("2026:12:07 02:30:09", None),
])
def test_another_moment_is_refused(taken, zone):
    with pytest.raises(ValueError, match="Neither file was changed"):
        shift_of(taken, zone)


def test_dates_at_other_moments_keep_them():
    """Lightroom corrected the taken date alone, then exported the JPEG."""
    assert shift_of(AFTER, "-08:00", BEFORE, EXPORTED) == Shift(0, 300, 300, "-03:00")
    assert shift_of(AFTER, "-08:00", BEFORE, EXPORTED, OffsetTime="+01:00") == Shift(0, 300, -240, "-03:00")


def test_a_photo_that_is_already_right_repairs_the_file_beside_it():
    photo = (datetime(2026, 12, 6, 7, 30, 9), "-03:00")
    assert shift_of(AFTER, "-08:00", BEFORE, EXPORTED, photo=photo, minutes=0) == Shift(0, 300, 300, "-03:00")


@pytest.mark.parametrize("thumbnail_first", [False, True])
def test_a_thumbnail_date_does_not_move_the_photo(thumbnail_first):
    exif = {"ExifIFD:DateTimeOriginal": AFTER, "IFD0:ModifyDate": AFTER, "ExifIFD:OffsetTimeOriginal": "-06:00"}
    thumbnail = {"IFD1:Copy1:ModifyDate": EXPORTED}
    exif = {**thumbnail, **exif} if thumbnail_first else {**exif, **thumbnail}
    assert companion_shift(exif, PHOTO, 300, "-03:00") == Shift.same(0, "-03:00")


def test_a_file_without_any_offset_moves_as_one():
    assert shift_of(BEFORE, None, modified=EXPORTED) == Shift.same(300, "-03:00")


@pytest.mark.parametrize("raw_is_corrected", [False, True])
def test_real_exiftool_repairs_a_jpeg_lightroom_adjusted(db, tmp_path, exiftool, raw_is_corrected):  # noqa: F811
    raw, edited = tmp_path / "pair.tif", tmp_path / "pair.jpg"
    for path in (raw, edited):
        Image.new("RGB", (32, 24), "navy").save(path)

    def write(path, *args):
        subprocess.run([*metadata._exiftool_command(exiftool), "-q", "-overwrite_original", *args, "--", str(path)],
                       check=True, capture_output=True, timeout=60)

    write(raw, f"-EXIF:DateTimeOriginal={BEFORE}", f"-EXIF:CreateDate={BEFORE}", f"-EXIF:ModifyDate={BEFORE}",
          "-EXIF:SubSecTimeOriginal=06", *(f"-EXIF:{tag}=-08:00" for tag in verification.OFFSETS))
    write(edited, f"-EXIF:DateTimeOriginal={AFTER}", f"-EXIF:CreateDate={BEFORE}", f"-EXIF:ModifyDate={EXPORTED}",
          "-EXIF:SubSecTimeOriginal=06", *(f"-EXIF:{tag}=-08:00" for tag in verification.OFFSETS),
          f"-XMP-photoshop:DateCreated={AFTER}.06", f"-XMP-xmp:CreateDate={BEFORE}.06-08:00",
          f"-XMP-xmp:ModifyDate={EXPORTED}-08:00", "-IPTC:DateCreated=2026:12:06", "-IPTC:TimeCreated=07:30:09-08:00",
          "-IPTC:DigitalCreationDate=2026:12:06", "-IPTC:DigitalCreationTime=02:30:09-08:00")
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), raw)
    if raw_is_corrected:
        # The RAW was corrected before Vireo paired the JPEG with it.
        assert correct(db, [pid])["updated"] == 1
    with db.transaction():
        db.conn.execute("UPDATE photos SET companion_path=? WHERE id=?", (edited.name, pid))
    result = correct(db, [pid])
    assert result["updated"] == 1 and result["verified_files"] == 2, result
    for path, exported in ((raw, AFTER), (edited, "2026:12:09 01:00:00")):
        fields = verification._read_evidence(exiftool, str(path))
        found = {key.rsplit(":", 1)[-1]: value for key, value in fields.items()
                 if key.startswith(("ExifIFD", "IFD0")) and "SubSec" not in key}
        assert found == {"DateTimeOriginal": AFTER, "CreateDate": AFTER, "ModifyDate": exported,
                         **dict.fromkeys(verification.OFFSETS, "-03:00")}
    found = read(exiftool, edited)
    assert found["XMP-photoshop:DateCreated"] == f"{AFTER}.06"
    assert found["XMP-xmp:CreateDate"] == f"{AFTER}.06-03:00"
    assert found["XMP-xmp:ModifyDate"] == "2026:12:09 01:00:00-03:00"
    assert found["IPTC:TimeCreated"] == found["IPTC:DigitalCreationTime"] == "07:30:09-03:00"
    assert {row["filename"]: (row["before_time"], row["before_offset"], row["after_time"], row["after_offset"])
            for row in db.photos.capture_time_history(pid)}[edited.name] == (
        "2026-12-06T07:30:09.060000", "-08:00", "2026-12-06T07:30:09.060000", "-03:00")
