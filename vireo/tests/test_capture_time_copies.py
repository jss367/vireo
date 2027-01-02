"""Corrections keep the XMP and IPTC copies of a photo's EXIF dates in step."""

import json
import subprocess

import capture_time
import capture_time_copies as copies
import capture_time_verification as verification
import metadata
import pytest
from capture_time_shift import Shift
from PIL import Image
from services import workspace_folders
from test_capture_time_verification import add, backup, correct

EXIF = {
    "ExifIFD:DateTimeOriginal": "2026:12:06 02:30:09", "ExifIFD:CreateDate": "2026:12:06 02:30:09",
    "IFD0:ModifyDate": "2026:12:08 20:00:00", "ExifIFD:OffsetTimeOriginal": "-08:00",
    "ExifIFD:OffsetTimeDigitized": "-08:00", "ExifIFD:OffsetTime": "-08:00",
}


def planned(value, minutes=300, target="-03:00", name="XMP-photoshop:DateCreated", **exif):
    fields = {**EXIF, **{f"ExifIFD:{tag}": offset for tag, offset in exif.items()}, name: value}
    return copies.plan(fields, Shift.same(minutes, target)).get(name)


@pytest.mark.parametrize(("value", "expected"), [
    ("2026:12:06 02:30:09.06-08:00", "2026:12:06 07:30:09.06-03:00"),
    ("2026:12:06 02:30:09", "2026:12:06 07:30:09"),
    ("2026:12:06 02:30-08:00", "2026:12:06 07:30-03:00"),
    ("2026:12:06 10:30:09Z", "2026:12:06 07:30:09-03:00"),
    ("2026:12:06 10:30Z", "2026:12:06 07:30-03:00"),
    ("2026:12:06", None),
    ("1974:07:01 12:00:00-08:00", None),
    ("2026:12:06 02:30:09+05:30x", None),
    ("0000:00:00 00:00:00-08:00", None),
])
def test_a_copy_becomes_the_corrected_time_in_its_own_form(value, expected):
    assert planned(value) == expected


def test_a_date_without_a_time_follows_the_photo_to_another_day():
    assert planned("2026:12:06", minutes=24 * 60) == "2026:12:07"


@pytest.mark.parametrize("value", ["2026:12:06 02:30:09.06-07:00", "2026:12:05 19:30:09.06-15:00"])
def test_copies_an_earlier_correction_left_behind_are_repaired(value):
    """Its clock time was shifted without the offset, or it was not touched at all."""
    assert planned(value, minutes=0, target="-08:00").startswith("2026:12:06 02:30:09")
    assert planned(value, minutes=0, target="-08:00").endswith("-08:00")


def test_a_manual_shift_keeps_the_offset():
    assert planned("2026:12:06 02:30:09-08:00", minutes=60, target=None) == "2026:12:06 03:30:09-08:00"
    no_zone = dict.fromkeys(("OffsetTimeOriginal", "OffsetTimeDigitized", "OffsetTime"))
    assert planned("2026:12:06 02:30:09+01:00", minutes=60, target=None, **no_zone) == "2026:12:06 03:30:09+01:00"


@pytest.mark.parametrize(("name", "value", "expected"), [
    ("XMP-xmp:CreateDate", "2026:12:06 02:30:09-08:00", "2026:12:06 07:30:09-03:00"),
    ("XMP-xmp:CreateDate", "2026:12:08 09:00:00-08:00", "2026:12:08 14:00:00-03:00"),
    ("XMP-photoshop:DateCreated", "2026:12:08 09:00:00-08:00", "2026:12:08 14:00:00-03:00"),
    ("XMP-xmp:CreateDate", "2026:12:07 02:30:09-08:00", None),
])
def test_a_copy_may_repeat_either_the_taken_or_the_digitized_date(name, value, expected):
    assert planned(value, name=name, CreateDate="2026:12:08 09:00:00") == expected


def test_the_edit_date_follows_the_exif_edit_date():
    assert planned("2026:12:08 20:00:00-08:00", name="XMP-xmp:ModifyDate") == "2026:12:09 01:00:00-03:00"
    assert planned("2026:12:06 02:30:09-08:00", name="XMP-xmp:ModifyDate") is None


@pytest.mark.parametrize("value", ["2026:12:08 20:00:00-08:00", "2026:12:06 02:30:09-08:00"])
def test_a_copy_may_repeat_the_date_of_any_image_in_the_file(value):
    """The thumbnail in IFD1 can have another edit date than the photo."""
    fields = {**EXIF, "IFD1:Copy1:ModifyDate": "2026:12:06 02:30:09", "XMP-xmp:ModifyDate": value}
    assert set(copies.plan(fields, Shift.same(300, "-03:00"))) == {"XMP-xmp:ModifyDate"}


def test_an_iptc_date_and_time_move_together():
    fields = {**EXIF, "IPTC:Copy1:DateCreated": "2026:12:06", "IPTC:TimeCreated": "02:30:09-08:00"}
    assert copies.plan(fields, Shift.same(24 * 60, None)) == {"IPTC:DateCreated": "2026:12:07"}
    assert copies.plan(fields, Shift.same(300, "-03:00")) == {"IPTC:TimeCreated": "07:30:09-03:00"}
    # ExifTool would give a time without an offset the offset of this computer.
    assert copies.plan({**fields, "IPTC:TimeCreated": "02:30:09"}, Shift.same(300, "-03:00")) == {}


def test_repeated_fields_are_left_alone():
    fields = {**EXIF, "XMP-xmp:CreateDate": "2026:12:06 02:30:09", "XMP-xmp:Copy1:CreateDate": "2026:12:06 02:30:09"}
    assert copies.write_args(fields, Shift.same(300, "-03:00")) == []


@pytest.mark.parametrize("change", [
    {"XMP-photoshop:DateCreated": "2026:12:06 07:30:09-08:00"},
    {"XMP-photoshop:Copy1:DateCreated": "2026:12:06 07:30:09-03:00"},
    {"XMP-xmp:CreateDate": "1974:07:01 17:00:00"},
    {"XMP-tiff:DateTime": "2026:12:06 07:30:09"},
    {"Photoshop:IPTCDigest": "a" * 32},
])
def test_verification_refuses_any_other_result(change):
    before = {**EXIF, "XMP-photoshop:DateCreated": "2026:12:06 02:30:09-08:00", "XMP-xmp:CreateDate": "1974:07:01 12:00:00",
              "IPTC:DateCreated": "2026:12:06", "IPTC:TimeCreated": "02:30:09-08:00",
              "Photoshop:IPTCDigest": "a" * 32, "File:CurrentIPTCDigest": "a" * 32}
    after = {**before, "XMP-photoshop:DateCreated": "2026:12:06 07:30:09-03:00", "IPTC:TimeCreated": "07:30:09-03:00",
             "Photoshop:IPTCDigest": "b" * 32, "File:CurrentIPTCDigest": "b" * 32}
    copies.verify(before, after, Shift.same(300, "-03:00"))
    with pytest.raises(ValueError, match="verification failed"):
        copies.verify(before, {**after, **change}, Shift.same(300, "-03:00"))


@pytest.fixture
def exiftool():
    found = metadata.find_exiftool()
    if not found:
        pytest.skip("ExifTool is required to write real files")
    return found


def edited_jpeg(exiftool, path):
    """A JPEG as Lightroom exports it, with a scan date that is not a copy."""
    Image.new("RGB", (32, 24), "navy").save(path)
    when = "2026:12:06 02:30:09"
    subprocess.run([
        *metadata._exiftool_command(exiftool), "-q", "-overwrite_original",
        f"-EXIF:DateTimeOriginal={when}", f"-EXIF:CreateDate={when}", "-EXIF:ModifyDate=2026:12:08 20:00:00",
        "-EXIF:SubSecTimeOriginal=06", *(f"-EXIF:{tag}=-08:00" for tag in verification.OFFSETS),
        f"-XMP-xmp:CreateDate={when}.06-08:00", f"-XMP-photoshop:DateCreated={when}.06-08:00",
        "-XMP-xmp:ModifyDate=2026:12:08 20:00:00-08:00", "-XMP-xmp:MetadataDate=2026:12:08 20:00:00-08:00",
        "-XMP-exif:DateTimeDigitized=1974:07:01 12:00:00", "-XMP-dc:Title=Kept",
        "-IPTC:DateCreated=2026:12:06", "-IPTC:TimeCreated=02:30:09-08:00",
        "-IPTC:DigitalCreationDate=2026:12:06", "-IPTC:DigitalCreationTime=02:30:09-08:00",
        "-IPTC:Caption-Abstract=Kept", "-Photoshop:IPTCDigest=new", "--", str(path),
    ], check=True, capture_output=True, timeout=60)


def read(exiftool, path):
    found = subprocess.run([
        *metadata._exiftool_command(exiftool), "-j", "-G1", "-n", "-a", "-XMP:all", "-IPTC:all",
        "-IPTCDigest", "-CurrentIPTCDigest", "--", str(path),
    ], check=True, capture_output=True, timeout=60)
    return json.loads(found.stdout)[0]


def test_real_exiftool_corrects_every_copy_in_an_edited_jpeg(db, tmp_path, exiftool):
    path = tmp_path / "edited.jpg"
    edited_jpeg(exiftool, path)
    before = read(exiftool, path)
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), path)
    result = correct(db, [pid], keep=True)
    assert result["updated"] == result["verified_files"] == 1, result
    assert backup(path).exists()
    after = read(exiftool, path)
    assert after["Photoshop:IPTCDigest"] == after["File:CurrentIPTCDigest"] != before["Photoshop:IPTCDigest"]
    changed = {key: value for key, value in after.items() if before.get(key) != value and "Digest" not in key}
    assert {key: value for key, value in changed.items() if key not in ("XMP-x:XMPToolkit", "IPTC:EnvelopeRecordVersion")} == {
        "XMP-xmp:CreateDate": "2026:12:06 07:30:09.06-03:00",
        "XMP-photoshop:DateCreated": "2026:12:06 07:30:09.06-03:00",
        "XMP-xmp:ModifyDate": "2026:12:09 01:00:00-03:00",
        "IPTC:TimeCreated": "07:30:09-03:00", "IPTC:DigitalCreationTime": "07:30:09-03:00",
    }


@pytest.mark.parametrize("thumbnail_date", ["2026:12:06 02:30:09", "2026:12:08 20:00:00"])
@pytest.mark.parametrize("mode", ["preserve_instant", "manual"])
def test_real_exiftool_moves_the_thumbnail_date_with_the_photo(db, tmp_path, exiftool, thumbnail_date, mode):
    path, thumbnail = tmp_path / "edited.jpg", tmp_path / "thumbnail"
    edited_jpeg(exiftool, path)
    Image.new("RGB", (16, 12), "red").save(thumbnail, format="JPEG")
    subprocess.run([
        *metadata._exiftool_command(exiftool), "-q", "-overwrite_original", f"-ThumbnailImage<={thumbnail}",
        f"-IFD1:ModifyDate={thumbnail_date}", "--", str(path),
    ], check=True, capture_output=True, timeout=60)
    before = verification._read_evidence(exiftool, str(path))
    assert before["IFD1:Copy1:ModifyDate"] == thumbnail_date
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), path)
    if mode == "manual":
        result = capture_time.adjust_capture_time(db, [pid], mode=mode, shift_minutes=-90, keep_backups=False)
        expected = {"2026:12:06 02:30:09": "2026:12:06 01:00:09", "2026:12:08 20:00:00": "2026:12:08 18:30:00"}
    else:
        result = correct(db, [pid])
        expected = {"2026:12:06 02:30:09": "2026:12:06 07:30:09", "2026:12:08 20:00:00": "2026:12:09 01:00:00"}
    assert result["updated"] == result["verified_files"] == result["backups_removed"] == 1, result
    after = verification._read_evidence(exiftool, str(path))
    assert after["IFD0:ModifyDate"] == expected["2026:12:08 20:00:00"]
    assert after["IFD1:Copy1:ModifyDate"] == expected[thumbnail_date]


def test_a_raw_and_its_edited_jpeg_are_each_corrected_their_own_way(db, tmp_path, exiftool):
    raw, edited = tmp_path / "pair.tif", tmp_path / "pair.jpg"
    edited_jpeg(exiftool, edited)
    Image.new("RGB", (32, 24), "navy").save(raw)
    subprocess.run([
        *metadata._exiftool_command(exiftool), "-q", "-overwrite_original", "-TagsFromFile", str(edited),
        "-EXIF:all", "--", str(raw),
    ], check=True, capture_output=True, timeout=60)
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), raw)
    with db.transaction():
        db.conn.execute("UPDATE photos SET companion_path=? WHERE id=?", (edited.name, pid))
    result = correct(db, [pid])
    assert result["updated"] == 1 and result["verified_files"] == 2, result
    assert read(exiftool, edited)["XMP-xmp:CreateDate"] == "2026:12:06 07:30:09.06-03:00"
    assert not any("CreateDate" in key for key in read(exiftool, raw))
