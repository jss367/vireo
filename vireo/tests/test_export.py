"""Tests for photo export operations."""

import contextlib
import errno
import json
import os
import sys
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import export as export_mod
import pytest
from db import Database
from export import (
    _export_timestamp_parts,
    developed_folder_key,
    export_photos,
    normalize_metadata_fields,
    preview_export_renames,
    relocate_developed_dir,
    relocate_developed_file,
    resolve_template,
    sanitize_filename,
)
from PIL import Image
from services import catalog_deletion, gps_locations, keyword_tagging, photo_ingest, photo_locations, workspace_folders


def test_resolve_template_original():
    photo = {"filename": "DSC_4521.jpg", "timestamp": "2024-06-15T14:30:22",
             "rating": 3, "folder_name": "June_Trip"}
    result = resolve_template("{original}", photo, species="Red-tailed Hawk", seq=1)
    assert result == "DSC_4521"


def test_resolve_template_species_date_seq():
    photo = {"filename": "DSC_4521.jpg", "timestamp": "2024-06-15T14:30:22",
             "rating": 3, "folder_name": "June_Trip"}
    result = resolve_template("{species}/{date}_{seq}", photo,
                              species="Red-tailed Hawk", seq=5)
    assert result == "Red-tailed Hawk/2024-06-15_0005"


def test_resolve_template_datetime():
    photo = {"filename": "DSC_4521.jpg", "timestamp": "2024-06-15T14:30:22",
             "rating": 3, "folder_name": "June_Trip"}
    result = resolve_template("{datetime}_{original}", photo,
                              species="unknown", seq=1)
    assert result == "2024-06-15_143022_DSC_4521"


def test_resolve_template_all_variables():
    photo = {"filename": "bird.jpg", "timestamp": "2024-01-10T08:00:00",
             "rating": 5, "folder_name": "Safari"}
    result = resolve_template("{folder}/{species}/{rating}_{seq}", photo,
                              species="Elephant", seq=12)
    assert result == "Safari/Elephant/5_0012"


def test_resolve_template_missing_timestamp():
    photo = {"filename": "bird.jpg", "timestamp": None,
             "rating": 0, "folder_name": "Photos"}
    result = resolve_template("{date}_{original}", photo, species="unknown", seq=1)
    assert result == "unknown-date_bird"


def test_resolve_template_no_species():
    photo = {"filename": "bird.jpg", "timestamp": "2024-01-10T08:00:00",
             "rating": 0, "folder_name": "Photos"}
    result = resolve_template("{species}_{seq}", photo, species=None, seq=1)
    assert result == "unknown_0001"


def test_sanitize_filename_slashes():
    assert sanitize_filename("Black/White Warbler") == "Black_White Warbler"


def test_sanitize_filename_special_chars():
    assert sanitize_filename('bird: "best"') == "bird_ _best_"


def test_normalize_metadata_fields_validates_and_deduplicates():
    assert normalize_metadata_fields(
        ["species", "capture_date", "species", "location"]
    ) == ["species", "capture_date", "location"]
    assert normalize_metadata_fields(None) == []

    with pytest.raises(ValueError, match="metadata_fields must be a list"):
        normalize_metadata_fields("species")
    with pytest.raises(ValueError, match="entries must be one of"):
        normalize_metadata_fields(["copyright"])


def test_normalize_subfolder_name_defaults_and_trims():
    from export import normalize_subfolder_name

    assert normalize_subfolder_name(None) == "exported"
    assert normalize_subfolder_name("") == "exported"
    assert normalize_subfolder_name("   ") == "exported"
    assert normalize_subfolder_name("  finals ") == "finals"
    assert normalize_subfolder_name("Best of 2024") == "Best of 2024"


def test_normalize_subfolder_name_rejects_paths_and_unsafe_chars():
    from export import normalize_subfolder_name

    for bad in ("a/b", "a\\b", "..", ".", "../up", 'x"y', "tab\tname", "a" * 121):
        with pytest.raises(ValueError):
            normalize_subfolder_name(bad)
    with pytest.raises(ValueError, match="must be a string"):
        normalize_subfolder_name(7)


def test_normalize_subfolder_name_rejects_windows_reserved_names():
    from export import normalize_subfolder_name

    for bad in (
        "CON", "con.txt", "PRN", "AUX.jpeg", "NUL", "CONIN$", "conout$.log",
        "COM1", "com9.log", "com¹.txt", "COM²", "com³.log", "LPT1",
        "lpt9.txt", "LPT¹", "lpt².txt", "LPT³", "finals.",
    ):
        with pytest.raises(ValueError):
            normalize_subfolder_name(bad)

    for valid in ("console", "COM0", "COM10", "LPT0", "LPT10", "finals.v2"):
        assert normalize_subfolder_name(valid) == valid


def test_normalize_subfolder_name_rejects_names_exceeding_byte_limit():
    from export import MAX_EXPORT_SUBFOLDER_BYTES, normalize_subfolder_name

    # 120 CJK ideographs pass the character-count guard (120 <= 120) but
    # each encodes to three UTF-8 bytes, so the encoded length exceeds
    # what ext4/HFS+ allow for one path component.
    too_many_bytes = "写" * 120
    assert len(too_many_bytes) <= 120
    assert len(too_many_bytes.encode("utf-8")) > MAX_EXPORT_SUBFOLDER_BYTES
    with pytest.raises(ValueError, match="bytes or fewer"):
        normalize_subfolder_name(too_many_bytes)

    # A name that fits in both bounds is still accepted verbatim.
    fits = "写" * 40
    assert normalize_subfolder_name(fits) == fits


def test_normalize_max_size():
    from export import normalize_max_size

    assert normalize_max_size(None) is None
    assert normalize_max_size("") is None
    assert normalize_max_size(0) is None
    assert normalize_max_size("2048") == 2048
    for bad in (True, "big", -1, 50001):
        with pytest.raises(ValueError):
            normalize_max_size(bad)


def test_normalize_export_preset_settings_fills_defaults():
    from export import normalize_export_preset_settings

    assert normalize_export_preset_settings({}) == {
        "destination": "",
        "export_to_subfolder": False,
        "subfolder_name": "exported",
        "reveal_after_export": False,
        "format": "jpg",
        "max_size": None,
        "quality": 92,
        "naming_template": "{original}",
        "metadata_fields": [],
    }


def test_normalize_export_preset_settings_normalizes_and_validates(tmp_path):
    from export import normalize_export_preset_settings

    destination = tmp_path / "out"
    settings = normalize_export_preset_settings({
        "destination": f"  {destination} ",
        "export_to_subfolder": True,
        "subfolder_name": " finals ",
        "reveal_after_export": True,
        "format": "PNG",
        "max_size": "2048",
        "quality": "85",
        "naming_template": " {date}_{original} ",
        "metadata_fields": ["species", "species", "rating"],
    })
    assert settings["destination"] == str(destination)
    assert settings["subfolder_name"] == "finals"
    assert settings["format"] == "png"
    assert settings["max_size"] == 2048
    assert settings["quality"] == 85
    assert settings["naming_template"] == "{date}_{original}"
    assert settings["metadata_fields"] == ["species", "rating"]

    dormant = normalize_export_preset_settings({
        "export_to_subfolder": False,
        "subfolder_name": " future exports ",
    })
    assert dormant["subfolder_name"] == "future exports"
    dormant_invalid = normalize_export_preset_settings({
        "export_to_subfolder": False,
        "subfolder_name": "not/a/component",
    })
    assert dormant_invalid["subfolder_name"] == "exported"
    with pytest.raises(ValueError, match="subfolder_name"):
        normalize_export_preset_settings({
            "export_to_subfolder": True,
            "subfolder_name": "not/a/component",
        })

    with pytest.raises(ValueError, match="unknown preset settings: sharpen"):
        normalize_export_preset_settings({"sharpen": 70})
    with pytest.raises(ValueError, match="absolute path"):
        normalize_export_preset_settings({"destination": "relative/path"})
    with pytest.raises(ValueError, match="must be an object"):
        normalize_export_preset_settings(["not", "a", "dict"])


def test_normalize_export_preset_name():
    from export import normalize_export_preset_name

    assert normalize_export_preset_name("  default ") == "default"
    for bad in (None, "", "   ", "a/b", "a\\b", "a" * 81, 3):
        with pytest.raises(ValueError):
            normalize_export_preset_name(bad)


def test_normalize_export_preset_name_rejects_dot_segments():
    # "." and ".." are URL path segments the browser collapses even after
    # encodeURIComponent, so the DELETE UI cannot address such a preset.
    # Reject them at save time so they never make it into the store.
    from export import normalize_export_preset_name

    for bad in (".", "..", "  .  ", "  ..  "):
        with pytest.raises(ValueError, match=r"'\.' or '\.\.'"):
            normalize_export_preset_name(bad)

    # Names that contain dots but aren't dot-segments remain valid.
    assert normalize_export_preset_name("v1.0") == "v1.0"
    assert normalize_export_preset_name("...ish") == "...ish"


def test_export_timestamp_parts_normalizes_utc_suffix():
    assert _export_timestamp_parts("2024-06-15T14:30:22.5Z") == (
        "2024:06:15",
        "14:30:22+00:00",
        "2024:06:15 14:30:22",
        "2024-06-15T14:30:22.5+00:00",
        "5",
        "+00:00",
    )


@pytest.fixture
def export_env(tmp_path):
    """Set up a DB with photos and real image files for export testing."""
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "src"
    src.mkdir()
    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    dest = tmp_path / "export_out"

    fid = workspace_folders.add_folder(db, str(src), name="Safari")

    # Create real JPEG files
    img1 = Image.new("RGB", (800, 600), color="red")
    img1.save(str(src / "bird1.jpg"), "JPEG", quality=95)
    img2 = Image.new("RGB", (1200, 900), color="blue")
    img2.save(str(src / "bird2.jpg"), "JPEG", quality=95)

    p1 = photo_ingest.add_photo(db, folder_id=fid, filename="bird1.jpg", extension=".jpg",
                       file_size=1000, file_mtime=1.0,
                       timestamp="2024-06-15T14:30:22")
    p2 = photo_ingest.add_photo(db, folder_id=fid, filename="bird2.jpg", extension=".jpg",
                       file_size=2000, file_mtime=2.0,
                       timestamp="2024-06-16T09:00:00")

    db.photo_review.set_rating(p1, 5)
    db.commit()

    # Add a species keyword to p1
    k = db.keywords.add("Red-tailed Hawk", is_species=True)
    keyword_tagging.tag_photo(db, p1, k)
    db.commit()

    return {
        "db": db, "tmp_path": tmp_path, "vireo_dir": str(vireo_dir),
        "src": src, "dest": str(dest),
        "fid": fid, "p1": p1, "p2": p2,
    }


def test_export_photos_basic(export_env):
    """export_photos copies photos to destination with original names."""
    env = export_env
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )
    assert result["exported"] == 2
    assert result["errors"] == []
    assert "files" not in result
    assert result["destination"] == env["dest"]
    assert result["destinations"] == [env["dest"]]
    assert result["destination_mode"] == "custom"
    assert os.path.isfile(os.path.join(env["dest"], "bird1.jpg"))
    assert os.path.isfile(os.path.join(env["dest"], "bird2.jpg"))


def test_export_photos_collects_paths_only_when_requested(export_env):
    env = export_env

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "collect_files": True},
    )

    assert result["files"] == [
        os.path.join(env["dest"], "bird1.jpg"),
        os.path.join(env["dest"], "bird2.jpg"),
    ]


def test_reveal_single_export_selects_file_on_macos(tmp_path, monkeypatch):
    import export as export_module

    exported = tmp_path / "bird.jpg"
    exported.write_bytes(b"image")
    run = MagicMock(return_value=MagicMock(returncode=0))
    monkeypatch.setattr(export_module.sys, "platform", "darwin")
    monkeypatch.setattr(export_module.subprocess, "run", run)

    assert export_module.reveal_exported_files([str(exported)]) is True
    assert run.call_args.args[0] == ["open", "-R", "--", str(exported)]


def test_reveal_export_batch_opens_each_output_folder_on_linux(
    tmp_path, monkeypatch,
):
    import export as export_module

    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    first = first_dir / "bird1.jpg"
    second = second_dir / "bird2.jpg"
    first.write_bytes(b"image")
    second.write_bytes(b"image")
    run = MagicMock(return_value=MagicMock(returncode=0))
    monkeypatch.setattr(export_module.sys, "platform", "linux")
    monkeypatch.setattr(export_module.subprocess, "run", run)

    assert export_module.reveal_exported_files(
        [str(first), str(second)],
    ) is True
    assert [call.args[0] for call in run.call_args_list] == [
        ["xdg-open", str(first_dir)],
        ["xdg-open", str(second_dir)],
    ]


def test_export_photos_defaults_to_original_folder(export_env):
    """An empty destination exports beside each photo's original."""
    env = export_env

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination="",
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    assert result["destination"] == str(env["src"])
    assert result["destinations"] == [str(env["src"])]
    assert result["destination_mode"] == "original"
    # The original JPEG is preserved; collision handling gives the rendered
    # export a new name in the same directory.
    assert os.path.isfile(env["src"] / "bird1_2.jpg")


def test_export_beside_unreachable_original_folder_names_the_folder(export_env):
    """An offline original folder fails the photo with the folder's path, so
    the toast the user reads says which drive to reconnect, and the export
    does not recreate the folder on the local disk."""
    env = export_env
    offline = env["tmp_path"] / "offline-src"
    os.rename(env["src"], offline)

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination="",
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 0
    assert result["errors"] == [
        f"bird1.jpg: original folder is not reachable ({env['src']})"
    ]
    assert not env["src"].exists()


def test_export_photos_reports_every_original_folder(export_env):
    """Beside-original exports expose every resolved output directory."""
    env = export_env
    second_src = env["tmp_path"] / "second-src"
    second_src.mkdir()
    Image.new("RGB", (640, 480), color="green").save(
        str(second_src / "bird3.jpg"), "JPEG", quality=95,
    )
    second_folder_id = workspace_folders.add_folder(
        env["db"], str(second_src), name="Second Safari",
    )
    third_photo_id = photo_ingest.add_photo(
        env["db"], folder_id=second_folder_id,
        filename="bird3.jpg",
        extension=".jpg",
        file_size=500,
        file_mtime=3.0,
        timestamp="2024-06-17T10:00:00",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], third_photo_id],
        destination="",
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 2
    assert result["destination"] == ""
    assert result["destinations"] == [str(env["src"]), str(second_src)]
    assert result["destination_mode"] == "original"


def test_export_photos_written_destinations_skip_folders_whose_photos_failed(export_env):
    """A folder is resolved before its photo is written, so ``destinations``
    names it even when that photo fails; ``written_destinations`` lists only
    the folders that received a file."""
    env = export_env
    second_src = env["tmp_path"] / "second-src"
    second_src.mkdir()
    second_folder_id = workspace_folders.add_folder(env["db"], str(second_src), name="Second Safari")
    unreadable = photo_ingest.add_photo(
        env["db"], folder_id=second_folder_id, filename="gone.jpg", extension=".jpg",
        file_size=500, file_mtime=3.0, timestamp="2024-06-17T10:00:00",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], unreadable],
        destination="",
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    assert len(result["errors"]) == 1
    assert result["errors"][0].startswith("gone.jpg: ")
    assert result["destinations"] == [str(env["src"]), str(second_src)]
    assert result["written_destinations"] == [str(env["src"])]


def test_export_photos_can_use_subfolder_beside_originals(export_env):
    """The optional export subfolder is resolved per original folder."""
    env = export_env

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination="",
        options={
            "naming_template": "{original}",
            "export_to_subfolder": True,
        },
    )

    assert result["exported"] == 2
    assert result["errors"] == []
    assert result["destination"] == str(env["src"] / "exported")
    assert result["destinations"] == [str(env["src"] / "exported")]
    assert os.path.isfile(env["src"] / "exported" / "bird1.jpg")
    assert os.path.isfile(env["src"] / "exported" / "bird2.jpg")


def test_export_photos_can_use_subfolder_under_custom_destination(export_env):
    """A selected custom destination remains compatible with the checkbox."""
    env = export_env

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "export_to_subfolder": True,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    assert result["destination"] == os.path.join(env["dest"], "exported")
    assert result["destinations"] == [
        os.path.join(env["dest"], "exported"),
    ]
    assert os.path.isfile(os.path.join(env["dest"], "exported", "bird1.jpg"))


def test_export_photos_honors_custom_subfolder_name(export_env):
    """A renamed subfolder is used instead of the historical "exported"."""
    env = export_env

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "export_to_subfolder": True,
            "subfolder_name": "finals",
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    assert result["destination"] == os.path.join(env["dest"], "finals")
    assert os.path.isfile(os.path.join(env["dest"], "finals", "bird1.jpg"))
    assert not os.path.isdir(os.path.join(env["dest"], "exported"))


def test_preview_export_renames_checks_custom_subfolder(export_env):
    """Collision preflight looks inside the renamed subfolder."""
    env = export_env
    finals = os.path.join(env["dest"], "finals")
    os.makedirs(finals)
    with open(os.path.join(finals, "bird1.jpg"), "wb") as fh:
        fh.write(b"existing")

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "export_to_subfolder": True,
            "subfolder_name": "finals",
            "vireo_dir": env["vireo_dir"],
        },
    )

    assert [r["export_name"] for r in renames] == ["bird1_2.jpg"]


def test_export_photos_embeds_only_selected_metadata(export_env, monkeypatch):
    """Checkbox selections become standard EXIF, IPTC, and XMP fields."""
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")

    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET timestamp=? WHERE id=?",
        ("2024-06-15T14:30:22.001000-07:00", env["p1"]),
    )
    env["db"].conn.execute(
        """UPDATE photos
           SET latitude=?, longitude=?, camera_make=?, camera_model=?, lens=?,
               focal_length=?, aperture=?, shutter_speed=?, iso=?
           WHERE id=?""",
        (
            32.88, -117.25, "Nikon", "Z 8", "NIKKOR Z 400mm f/4.5 VR S",
            400.0, 5.6, 0.002, 800, env["p1"],
        ),
    )
    second_species = env["db"].keywords.add("Northern Flicker", is_species=True)
    keyword_tagging.tag_photo(env["db"], env["p1"], second_species)
    env['db'].commit()
    env["db"].conn.commit()

    import export as export_module

    real_run = export_module.subprocess.run
    metadata_write_calls = []

    def tracking_run(command, *args, **kwargs):
        if "-@" in command:
            metadata_write_calls.append(command)
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(export_module.subprocess, "run", tracking_run)

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={
            "metadata_fields": [
                "species", "capture_date", "capture_time", "rating", "camera",
            ],
            "collect_files": True,
        },
    )

    assert result["exported"] == 2
    assert result["errors"] == []
    assert result["files"] == [
        os.path.join(env["dest"], "bird1.jpg"),
        os.path.join(env["dest"], "bird2.jpg"),
    ]
    assert len(metadata_write_calls) == 1
    categories = result['metadata']['categories']
    assert categories['capture_date'] == {
        'requested': 2, 'written': 2, 'unavailable': 0, 'failed': 0, 'not_attempted': 0,
    }
    assert categories['species']['written'] == 1
    assert categories['species']['unavailable'] == 1
    assert categories['camera']['written'] == 1
    assert categories['camera']['unavailable'] == 1
    output = os.path.join(env["dest"], "bird1.jpg")
    metadata = extract_metadata([output])[output]
    assert metadata["XMP"]["Subject"] == [
        "Northern Flicker", "Red-tailed Hawk",
    ]
    assert metadata["XMP"]["Rating"] == 5
    assert metadata["EXIF"]["DateTimeOriginal"] == "2024:06:15 14:30:22"
    assert metadata["EXIF"]["SubSecTimeOriginal"] == "001000"
    assert metadata["EXIF"]["OffsetTimeOriginal"] == "-07:00"
    assert metadata["EXIF"]["OffsetTimeDigitized"] == "-07:00"
    from scanner.exif_fields import _extract_timestamp
    assert _extract_timestamp(metadata["EXIF"]) == "2024-06-15T14:30:22.001000"
    assert metadata["IPTC"]["DateCreated"] == "2024:06:15"
    assert metadata["IPTC"]["TimeCreated"] == "14:30:22-07:00"
    assert metadata["EXIF"]["Make"] == "Nikon"
    assert metadata["EXIF"]["Model"] == "Z 8"
    assert metadata["EXIF"]["LensModel"] == "NIKKOR Z 400mm f/4.5 VR S"
    assert metadata["EXIF"]["FocalLength"] == 400
    assert metadata["EXIF"]["FNumber"] == 5.6
    assert metadata["EXIF"]["ExposureTime"] == 0.002
    assert metadata["EXIF"]["ISO"] == 800
    assert "GPSLatitude" not in metadata["EXIF"]


def test_export_photos_location_metadata_is_opt_in(export_env):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")

    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET latitude=?, longitude=? WHERE id=?",
        (-33.86, -117.25, env["p1"]),
    )
    env["db"].conn.commit()

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"metadata_fields": ["location"]},
    )

    assert result["exported"] == 1
    output = os.path.join(env["dest"], "bird1.jpg")
    metadata = extract_metadata([output])[output]
    assert metadata["EXIF"]["GPSLatitude"] == pytest.approx(33.86)
    assert metadata["EXIF"]["GPSLongitude"] == pytest.approx(117.25)
    assert metadata["Composite"]["GPSPosition"] == "-33.86 -117.25"
    assert result['metadata']['categories']['location']['written'] == 1


def test_export_photos_uses_assigned_keyword_location(export_env):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")

    env = export_env
    location_id = env["db"].keywords.add("Torrey Pines", kw_type="location")
    env['db'].commit()
    env["db"].conn.execute(
        "UPDATE keywords SET latitude=?, longitude=? WHERE id=?",
        (32.92, -117.25, location_id),
    )
    keyword_tagging.tag_photo(env["db"], env["p1"], location_id)
    env['db'].commit()
    env["db"].conn.commit()

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"metadata_fields": ["location"]},
    )

    assert result["exported"] == 1
    output = os.path.join(env["dest"], "bird1.jpg")
    metadata = extract_metadata([output])[output]
    assert metadata["EXIF"]["GPSLatitude"] == pytest.approx(32.92)
    assert metadata["EXIF"]["GPSLongitude"] == pytest.approx(117.25)
    assert metadata["Composite"]["GPSPosition"] == "32.92 -117.25"


def test_export_photos_uses_bulk_location_lookup(export_env, monkeypatch):
    """Location metadata is prefetched without one query per photo."""
    env = export_env

    def fail_single_lookup(*_args, **_kwargs):
        raise AssertionError("export should use the bulk location lookup")

    monkeypatch.setattr(
        photo_locations, "get_effective_photo_location", fail_single_lookup
    )
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"metadata_fields": ["location"]},
    )

    # Neither photo has a location, so no ExifTool process is needed, but both
    # rendered derivatives still count as successful exports.
    assert result["exported"] == 2
    assert result["errors"] == []


@pytest.mark.parametrize("output_format", ["jpg", "png", "tiff"])
def test_export_preserves_matching_capture_offset_and_place(export_env, output_format):
    """Issue 2256: verify actual derivative tags, including edited geometry."""
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    env = export_env
    db, pid = env["db"], env["p1"]
    source_metadata = {"EXIF": {
        "DateTimeOriginal": "2026:10:17 09:27:50", "SubSecTimeOriginal": "24", "OffsetTimeOriginal": "-07:00",
        "ExifImageWidth": 6000, "ExifImageHeight": 4000, "Orientation": 6,
    }}
    # Give the source real EXIF too: none of its geometry may leak to output.
    source = Image.new("RGB", (800, 600), "red")
    exif = source.getexif()
    exif[0x0112] = 6
    source.save(str(env["src"] / "bird1.jpg"), exif=exif)
    db.conn.execute("UPDATE photos SET timestamp=?, exif_data=?, latitude=?, longitude=?, width=?, height=? WHERE id=?",
                    ("2026-10-17T09:27:50.240000", json.dumps(source_metadata), 32.761, -117.209, 800, 600, pid))
    details = {"place_id": "river", "name": "San Diego River", "lat": 33.0, "lng": -118.0,
               "address_components": [
                   {"name": "United States", "types": ["country"]},
                   {"name": "California", "types": ["administrative_area_level_1"]},
                   {"name": "San Diego County", "types": ["administrative_area_level_2"]},
                   {"name": "San Diego", "types": ["locality"]},
               ]}
    leaf = db.upsert_place_chain(details)
    db.set_photo_location(pid, leaf)
    gps_locations.reverse_geocode_cache_put(db, 32.761, -117.209, "river", json.dumps(details))
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}})
    db.commit()
    result = export_photos(db, env["vireo_dir"], [pid], env["dest"], options={
        "format": output_format, "max_size": 200, "collect_files": True,
        "metadata_fields": ["capture_date", "capture_time", "location", "camera"],
    })
    assert result["errors"] == []
    assert result["exported"] == 1
    path = result["files"][0]
    metadata = extract_metadata([path])[path]
    assert metadata["EXIF"]["DateTimeOriginal"] == "2026:10:17 09:27:50"
    assert metadata["EXIF"]["CreateDate"] == "2026:10:17 09:27:50"
    assert str(metadata["EXIF"]["SubSecTimeOriginal"]) == "240000"
    assert str(metadata["EXIF"]["SubSecTimeDigitized"]) == "240000"
    assert metadata["EXIF"]["OffsetTimeOriginal"] == "-07:00"
    assert metadata["EXIF"]["OffsetTimeDigitized"] == "-07:00"
    for tag in ("DateTimeOriginal", "CreateDate", "DateCreated"):
        assert metadata["XMP"][tag] == "2026:10:17 09:27:50.240000-07:00"
    assert metadata["IPTC"]["TimeCreated"] == "09:27:50-07:00"
    assert metadata["IPTC"]["DateCreated"] == "2026:10:17"
    assert metadata["XMP"]["Location"] == "San Diego River"
    assert metadata["XMP"]["City"] == metadata["IPTC"]["City"] == "San Diego"
    assert metadata["XMP"]["State"] == metadata["IPTC"]["Province-State"] == "California"
    assert metadata["XMP"]["Country"] == metadata["IPTC"]["Country-PrimaryLocationName"] == "United States"
    assert metadata["XMP"]["HierarchicalSubject"] == "United States|California|San Diego County|San Diego|San Diego River"
    assert metadata["Composite"]["GPSPosition"] == "32.761 -117.209"  # photo GPS, never the place center
    with Image.open(path) as rendered:
        assert rendered.size == (75, 200)
    assert metadata["EXIF"].get("Orientation", 1) == 1
    assert "ExifImageWidth" not in metadata["EXIF"]
    assert "ExifImageHeight" not in metadata["EXIF"]
    report = result["metadata_details"][0]
    assert report["photo_id"] == pid and report["path"] == path
    assert report["fields"]["capture_offset"] == "source_exif"
    assert result["metadata_summary"]["location_coordinates"] == {"catalog_exif": 1}
    assert result["metadata_summary"]["location_city"] == {"cached_place": 1}


@pytest.mark.parametrize("timestamp", ["2026-10-17T09:27:50.240000", "2026-10-17T10:27:50.240000"])
def test_export_missing_or_stale_capture_offset_stays_unknown(export_env, timestamp):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    env = export_env
    changed = "T10:" in timestamp
    original = {"DateTimeOriginal": "2026:10:17 09:27:50", "SubSecTimeOriginal": "24"}
    if changed:
        original["OffsetTimeOriginal"] = "-07:00"
    env["db"].conn.execute("UPDATE photos SET timestamp=?, exif_data=? WHERE id=?",
                           (timestamp, json.dumps({"EXIF": original}), env["p1"]))
    env["db"].commit()
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"], options={
        "metadata_fields": ["capture_date", "capture_time"], "collect_files": True,
    })
    assert result["errors"] == []
    path = result["files"][0]
    metadata = extract_metadata([path])[path]
    assert "OffsetTimeOriginal" not in metadata["EXIF"]
    assert "TimeCreated" not in metadata["IPTC"]  # ExifTool must not add the host timezone
    assert metadata["XMP"]["DateTimeOriginal"] == timestamp.replace("-", ":", 2).replace("T", " ")
    reason = "timestamp_changed" if changed else "missing_source_offset"
    assert result["metadata_summary"]["capture_offset"] == {"unavailable:" + reason: 1}


@pytest.mark.parametrize("selected", [[], ["location"], ["capture_date"], ["capture_time"]])
def test_export_metadata_categories_remain_independent(export_env, selected):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    env = export_env
    location = env["db"].keywords.add("Réserve", kw_type="location")
    env['db'].commit()
    env["db"].set_photo_location(env["p1"], location)
    env["db"].conn.execute("UPDATE photos SET exif_data=?, latitude=?, longitude=? WHERE id=?", (
        json.dumps({"EXIF": {"DateTimeOriginal": "2024:06:15 14:30:22", "OffsetTimeOriginal": "-07:00"}}),
        32.7, -117.2, env["p1"],
    ))
    env["db"].commit()
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"], options={
        "metadata_fields": selected, "collect_files": True,
    })
    assert result["errors"] == []
    path = result["files"][0]
    metadata = extract_metadata([path])[path]
    assert ("GPSLatitude" in metadata.get("EXIF", {})) == ("location" in selected)
    assert ("Location" in metadata.get("XMP", {})) == ("location" in selected)
    assert ("DateCreated" in metadata.get("IPTC", {})) == ("capture_date" in selected)
    assert ("TimeCreated" in metadata.get("IPTC", {})) == ("capture_time" in selected)
    assert "DateTimeOriginal" not in metadata.get("EXIF", {})
    if "location" in selected:
        assert metadata["XMP"]["Location"] == metadata["IPTC"]["Sub-location"] == "Réserve"
        assert result["metadata_summary"]["location_city"] == {"unavailable:untyped_or_missing": 1}
    if not selected:
        assert "metadata_summary" not in result


def test_export_long_location_keeps_complete_name_without_silent_iptc_truncation(export_env):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    env = export_env
    name = "Réserve naturelle nationale des oiseaux"
    leaf = env["db"].get_or_create_text_location(name)
    env["db"].set_photo_location(env["p1"], leaf)
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"], options={
        "metadata_fields": ["location"], "collect_files": True,
    })
    assert result["errors"] == []
    path = result["files"][0]
    metadata = extract_metadata([path])[path]
    assert metadata["XMP"]["Location"] == name
    assert "Sub-location" not in metadata.get("IPTC", {})
    assert result["metadata_summary"]["iptc_location_place_name"] == {"unavailable:exceeds_32_bytes": 1}


def test_export_metadata_batch_uses_utf8_input(tmp_path, monkeypatch):
    import export as export_module
    import metadata

    out_path = tmp_path / "Mésange.jpg"
    out_path.write_bytes(b"rendered")
    monkeypatch.setattr(metadata, "find_exiftool", lambda: "exiftool")
    monkeypatch.setattr(
        metadata, "_exiftool_command", lambda _path: ["exiftool"]
    )

    def fake_run(command, **kwargs):
        assert command == ["exiftool", "-@", "-"]
        assert kwargs["encoding"] == "utf-8"
        assert "Mésange.jpg" in kwargs["input"]
        return export_module.subprocess.CompletedProcess(
            command, 0, "VIREO_METADATA_STATUS_1_0\n", ""
        )

    monkeypatch.setattr(export_module.subprocess, "run", fake_run)

    exported, errors, successes = export_module._write_export_metadata_batch([
        (str(out_path), out_path.name, ["-XMP-dc:Subject=Mésange bleue"]),
    ])

    assert exported == 1
    assert errors == []
    assert successes == [str(out_path)]
    assert out_path.exists()


@pytest.mark.parametrize(
    ("process_error", "expected_detail"),
    [
        (OSError("executable missing"), "ExifTool could not start"),
        (
            UnicodeEncodeError("ascii", "é", 0, 1, "ordinal not in range"),
            "ExifTool metadata could not be encoded",
        ),
    ],
)
def test_export_metadata_batch_cleans_up_process_failures(
    tmp_path, monkeypatch, process_error, expected_detail,
):
    import export as export_module
    import metadata

    out_path = tmp_path / "bird.jpg"
    out_path.write_bytes(b"rendered")
    monkeypatch.setattr(metadata, "find_exiftool", lambda: "exiftool")
    monkeypatch.setattr(
        metadata, "_exiftool_command", lambda _path: ["exiftool"]
    )

    def fail_run(*_args, **_kwargs):
        raise process_error

    monkeypatch.setattr(export_module.subprocess, "run", fail_run)

    exported, errors, successes = export_module._write_export_metadata_batch([
        (str(out_path), out_path.name, ["-XMP-dc:Subject=Bird"]),
    ])

    assert exported == 0
    assert len(errors) == 1
    assert expected_detail in errors[0]
    assert successes == []
    assert not out_path.exists()


def test_export_photos_resize(export_env):
    """export_photos resizes photos to max_size."""
    env = export_env
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 400},
    )
    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird2.jpg")
    with Image.open(out_path) as img:
        assert max(img.size) <= 400


def test_export_photos_applies_edit_recipe(export_env):
    """export_photos applies the stored non-destructive edit recipe."""
    env = export_env
    env["db"].set_photo_edit_recipe(
        env["p1"],
        {
            "rotation": 90,
            "crop": {"x": 0, "y": 0, "w": 0.5, "h": 1},
        },
    )
    env['db'].commit()

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        assert img.size == (300, 800)


def test_export_photos_applies_adjustment_recipe(export_env):
    """export_photos applies stored adjustment recipes."""
    env = export_env
    Image.new("RGB", (80, 60), color=(100, 100, 100)).save(
        str(env["src"] / "bird1.jpg"), "JPEG", quality=95,
    )
    env["db"].set_photo_edit_recipe(
        env["p1"],
        {
            "adjustments": {
                "exposure": 0.5,
                "contrast": 15,
                "white_balance": {"temperature": 80, "tint": -20},
                "saturation": 10,
            },
        },
    )
    env['db'].commit()

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        r, g, b = img.getpixel((0, 0))
    assert r > b
    assert max(r, g, b) > 100


@pytest.mark.parametrize("key", ["texture", "clarity", "dehaze"])
def test_export_photos_applies_presence_recipe(export_env, key):
    import numpy as np
    from presence import apply_presence

    env = export_env
    x = np.arange(192, dtype=np.float32)
    row = 140 + 35 * np.sin(2 * np.pi * x / 24)
    pixels = np.broadcast_to(row[None, :, None], (120, 192, 3)).astype(np.uint8)
    source_path = env["src"] / "bird1.jpg"
    Image.fromarray(pixels).save(source_path, quality=95)
    env["db"].set_photo_edit_recipe(env["p1"], {"adjustments": {key: 75}})
    env['db'].commit()

    result = export_photos(
        db=env["db"], vireo_dir=env["vireo_dir"], photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "png"},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(source_path) as source:
        expected = np.asarray(apply_presence(source, **{key: 75}))
        assert not np.array_equal(expected, np.asarray(source))
    with Image.open(os.path.join(env["dest"], "bird1.png")) as exported:
        np.testing.assert_array_equal(np.asarray(exported), expected)


def test_export_non_crop_recipe_loads_with_requested_size(export_env, monkeypatch):
    import export as export_module

    env = export_env
    env["db"].set_photo_edit_recipe(env["p2"], {"rotation": 90})
    env['db'].commit()
    original_load_image = export_module.load_image
    seen_max_sizes = []

    def tracking_load_image(file_path, max_size=1024):
        seen_max_sizes.append(max_size)
        return original_load_image(file_path, max_size=max_size)

    monkeypatch.setattr(export_module, "load_image", tracking_load_image)

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 400},
    )

    assert result["exported"] == 1
    assert seen_max_sizes == [400]


def test_export_cropped_recipe_avoids_undersized_working_copy(export_env):
    """Cropped resized exports use the original when a capped WC is too small."""
    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_path = os.path.join(working_dir, f"{env['p1']}.jpg")
    Image.new("RGB", (400, 300), color="red").save(wc_path, "JPEG", quality=95)
    db.conn.execute(
        "UPDATE photos SET width=800, height=600, working_copy_path=? WHERE id=?",
        (f"working/{env['p1']}.jpg", env["p1"]),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 300,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        assert img.size == (300, 225)


def test_export_falls_back_to_original_when_working_copy_evicted(
    export_env, monkeypatch,
):
    """Working-copy sources evicted by quota mid-export retry the original.

    Quota enforcement (concurrent scanner/on-demand writes, config-driven
    shrinks) can unlink ``working/<id>.jpg`` after ``_select_export_source``
    picked it but before ``load_image`` opens it. Without a retry the
    otherwise valid export sporadically records "failed to load image".
    """
    import export as export_module

    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    wc_path = os.path.join(working_dir, f"{env['p1']}.jpg")
    Image.new("RGB", (800, 600), color="green").save(wc_path, "JPEG", quality=95)
    db.conn.execute(
        "UPDATE photos SET width=800, height=600, working_copy_path=? WHERE id=?",
        (wc_rel, env["p1"]),
    )
    db.conn.commit()

    original_load_image = export_module.load_image
    load_calls = []

    def evicting_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append(str(file_path))
        # Simulate a concurrent quota eviction that unlinks the working
        # copy between _select_export_source's validation and load_image.
        if os.path.abspath(str(file_path)) == os.path.abspath(wc_path):
            with contextlib.suppress(FileNotFoundError):
                os.unlink(wc_path)
            return None
        return original_load_image(file_path, max_size=max_size, **kwargs)

    monkeypatch.setattr(export_module, "load_image", evicting_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 400},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    # First attempt hits the working copy, then falls back to the original.
    assert len(load_calls) == 2
    assert os.path.abspath(load_calls[0]) == os.path.abspath(wc_path)
    assert os.path.abspath(load_calls[1]) == os.path.abspath(
        os.path.join(str(env["src"]), "bird1.jpg"),
    )
    assert os.path.isfile(os.path.join(env["dest"], "bird1.jpg"))


@pytest.mark.parametrize("template", ["{original}", "{original}_{seq}"])
def test_export_falls_back_when_working_copy_evicted_before_isfile_check(
    export_env, monkeypatch, template,
):
    """Eviction that hits the microsecond window between
    _select_export_source and the pre-loop isfile check must not drop the
    photo — the primary source is still on disk and can satisfy the export.
    """
    import export as export_module

    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    wc_path = os.path.join(working_dir, f"{env['p1']}.jpg")
    Image.new("RGB", (800, 600), color="green").save(
        wc_path, "JPEG", quality=95,
    )
    db.conn.execute(
        "UPDATE photos SET width=800, height=600, working_copy_path=? WHERE id=?",
        (wc_rel, env["p1"]),
    )
    db.conn.commit()

    original_select = export_module._select_export_source

    def selecting_then_evicting(**kwargs):
        selected = original_select(**kwargs)
        if selected and os.path.abspath(selected) == os.path.abspath(wc_path):
            os.unlink(wc_path)
        return selected

    monkeypatch.setattr(
        export_module, "_select_export_source", selecting_then_evicting,
    )

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": template, "max_size": 400},
    )

    assert result["errors"] == [], result
    assert result["exported"] == 1
    expected = "bird1_0001.jpg" if "{seq}" in template else "bird1.jpg"
    assert os.path.isfile(os.path.join(env["dest"], expected))


def test_export_does_not_retry_when_working_copy_still_present(
    export_env, monkeypatch,
):
    """A non-eviction load failure keeps its original "failed to load" error.

    The mid-export fallback must not mask genuine decode failures on
    working-copy sources that are still on disk.
    """
    import export as export_module

    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    wc_path = os.path.join(working_dir, f"{env['p1']}.jpg")
    Image.new("RGB", (800, 600), color="green").save(wc_path, "JPEG", quality=95)
    db.conn.execute(
        "UPDATE photos SET width=800, height=600, working_copy_path=? WHERE id=?",
        (wc_rel, env["p1"]),
    )
    db.conn.commit()

    load_calls = []

    def failing_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append(str(file_path))
        return None

    monkeypatch.setattr(export_module, "load_image", failing_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 400},
    )

    assert result["exported"] == 0
    assert any("failed to load image" in err for err in result["errors"])
    # No fallback attempt because the working copy is still on disk.
    assert len(load_calls) == 1


@pytest.mark.parametrize(("online", "size"), [(True, 400), (True, None), (False, 400)])
def test_unedited_raw_preview_and_export_agree_on_source(export_env, monkeypatch, online, size):
    import image_loader

    env = export_env
    raw = env["src"] / "source.NEF"
    if online:
        raw.touch()
    working = Path(env["vireo_dir"]) / "working"
    working.mkdir(exist_ok=True)
    cached = working / "source.jpg"
    Image.new("RGB", (800, 600), "black").save(cached)
    db = env["db"]
    db.conn.execute(
        """UPDATE photos SET filename='source.NEF', extension='.nef',
           working_copy_path='working/source.jpg', width=800, height=600 WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()

    def decode_raw(path, max_size, raw_decode):
        assert raw_decode == image_loader.RAW_DECODE_CAMERA_RENDERED
        return Image.new("RGB", (800, 600), "white")

    monkeypatch.setattr(image_loader, "_load_raw", decode_raw)
    options = {"max_size": size, "vireo_dir": env["vireo_dir"]}
    preview = export_mod.preview_export(db, [env["p1"]], env["dest"], options)
    assert Path(preview["files"][0]["source_path"]) == (raw if online else cached)
    result = export_photos(db, env["vireo_dir"], [env["p1"]], env["dest"], options)
    assert result["errors"] == []
    with Image.open(preview["files"][0]["path"]) as jpeg:
        assert jpeg.size == ((400, 300) if size else (800, 600))
        assert jpeg.getpixel((0, 0))[0] == (255 if online else 0)


def test_export_edited_raw_skips_companion_jpeg_substitution(
    export_env, monkeypatch,
):
    """Edited RAW+JPEG exports must decode the RAW, not the clipped companion JPEG.

    Companion JPEGs are camera-baked: their highlights are already clipped.
    Substituting the companion would silently bypass the RAW_DECODE_LINEAR
    decode mode and apply edits to clipped data.
    """
    import export as export_module
    from image_loader import RAW_DECODE_LINEAR

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='bird1.jpg',
               working_copy_path=NULL,
               width=800, height=600
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    load_calls = []

    def tracking_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append((str(file_path), kwargs))
        return Image.new("RGB", (800, 600), color="red")

    monkeypatch.setattr(export_module, "load_image", tracking_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 300,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    assert len(load_calls) == 1
    loaded_path, loaded_kwargs = load_calls[0]
    assert loaded_path.lower().endswith(".nef"), (
        f"export should load the RAW primary, got {loaded_path!r}"
    )
    assert loaded_kwargs.get("raw_decode") == RAW_DECODE_LINEAR


def test_export_edited_raw_uses_working_copy_when_source_missing(export_env):
    """Resized edited RAW exports may use a sufficient working copy offline."""
    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    Image.new("RGB", (800, 600), color="red").save(
        os.path.join(env["vireo_dir"], wc_rel), "JPEG", quality=95,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=?,
               companion_path=NULL,
               width=800, height=600
           WHERE id=?""",
        (wc_rel, env["p1"]),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(env["p1"], {"rotation": 90})
    db.commit()

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 400,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "offline.jpg")) as img:
        assert img.size == (300, 400)


def test_export_pins_working_copy_decode_when_source_missing(
    export_env, monkeypatch,
):
    """Offline resized exports pin their only local source through decode."""
    import working_copy_cache

    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    wc_abs = os.path.join(env["vireo_dir"], wc_rel)
    Image.new("RGB", (800, 600), color="red").save(
        wc_abs, "JPEG", quality=95,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=?, companion_path=NULL,
               width=800, height=600
           WHERE id=?""",
        (wc_rel, env["p1"]),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(env["p1"], {"rotation": 90})
    db.commit()

    real_load_image = export_mod.load_image
    held_during_decode = False

    def probing_load_image(path, *args, **kwargs):
        nonlocal held_during_decode
        if os.path.abspath(path) == os.path.abspath(wc_abs):
            probe = {"acquired": None}

            def try_evict_lock():
                acquired = working_copy_cache._eviction_lock.acquire(
                    blocking=False,
                )
                probe["acquired"] = acquired
                if acquired:
                    working_copy_cache._eviction_lock.release()

            thread = threading.Thread(target=try_evict_lock)
            thread.start()
            thread.join()
            held_during_decode = probe["acquired"] is False
        return real_load_image(path, *args, **kwargs)

    monkeypatch.setattr(export_mod, "load_image", probing_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 400,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    assert held_during_decode, (
        "offline export must prevent quota eviction until the working copy "
        "has been decoded"
    )


def test_export_edited_raw_uses_working_copy_when_folder_missing(export_env):
    """Missing-folder RAW exports may still use a sufficient local working copy."""
    env = export_env
    db = env["db"]
    working_dir = os.path.join(env["vireo_dir"], "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{env['p1']}.jpg"
    Image.new("RGB", (800, 600), color="red").save(
        os.path.join(env["vireo_dir"], wc_rel), "JPEG", quality=95,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=?,
               companion_path=NULL,
               width=800, height=600
           WHERE id=?""",
        (wc_rel, env["p1"]),
    )
    db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (env["fid"],))
    db.conn.commit()
    db.set_photo_edit_recipe(env["p1"], {"rotation": 90})
    db.commit()

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 400,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "offline.jpg")) as img:
        assert img.size == (300, 400)


def test_export_edited_raw_uses_companion_when_source_missing(export_env):
    """Offline edited RAW+JPEG exports may use a full-size companion."""
    env = export_env
    db = env["db"]
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=NULL,
               companion_path='bird1.jpg',
               width=800, height=600
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(env["p1"], {"rotation": 90})
    db.commit()

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 400,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "offline.jpg")) as img:
        assert img.size == (300, 400)


def test_export_falls_back_to_companion_when_raw_decode_fails(
    export_env, monkeypatch,
):
    """When the RAW primary fails to decode, fall back to the companion JPEG.

    A camera JPEG with clipped highlights still beats a failed export. The
    unconditional RAW skip in `_companion_can_satisfy_export` would otherwise
    leave RAW+JPEG photos with no usable source whenever libraw can't
    demosaic the RAW.
    """
    import export as export_module
    from image_loader import RAW_DECODE_LINEAR

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='bird1.jpg',
               working_copy_path=NULL,
               width=800, height=600
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    load_calls = []

    def flaky_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append((str(file_path), kwargs))
        if str(file_path).lower().endswith(".nef"):
            return None
        return Image.new("RGB", (800, 600), color="green")

    monkeypatch.setattr(export_module, "load_image", flaky_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 300,
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    # RAW first (preserve-highlights), then companion as fallback.
    assert len(load_calls) == 2
    assert load_calls[0][0].lower().endswith(".nef")
    # The failed RAW attempt must still request preserve-highlights so the
    # fallback path can't quietly downgrade the RAW-first contract by
    # passing the default JPEG-first decode mode.
    assert (
        load_calls[0][1].get("raw_decode") == RAW_DECODE_LINEAR
    )
    assert load_calls[1][0].lower().endswith(".jpg")
    # The fallback companion load must NOT pass raw_decode (it's a JPEG).
    assert "raw_decode" not in load_calls[1][1]


def test_export_falls_back_to_companion_when_raw_returns_undersized_image(
    export_env, monkeypatch,
):
    """Undersized RAW results (embedded preview) trigger the companion fallback.

    ``image_loader._load_raw`` returns ``raw.extract_thumb()`` when libraw
    cannot demosaic the RAW. That preview can be much smaller than the
    full-size companion JPEG, so a non-None ``img`` here would silently
    produce a downscaled export. Compare against the source's expected
    long edge and prefer the companion when the RAW result falls short.
    """
    import export as export_module

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    # Overwrite the fixture's 800x600 JPEG with a full-size companion so
    # _companion_can_satisfy_export accepts it for a crop against the
    # 6000x4000 source.
    Image.new("RGB", (6000, 4000), color="green").save(
        str(env["src"] / "bird1.jpg"), "JPEG", quality=85,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='bird1.jpg',
               working_copy_path=NULL,
               width=6000, height=4000
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    # Crop recipe so load_max_size is None and we ask for the full source.
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    load_calls = []

    def fake_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append((str(file_path), kwargs))
        if str(file_path).lower().endswith(".nef"):
            # Stand in for _load_raw returning an undersized embedded JPEG
            # when libraw fails to demosaic the RAW.
            return Image.new("RGB", (1600, 1067), color="red")
        # Companion JPEG is the actual full-size source.
        return Image.new("RGB", (6000, 4000), color="green")

    monkeypatch.setattr(export_module, "load_image", fake_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            # No max_size so the recipe's crop runs against the full source.
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    # RAW first (preserve-highlights), companion as fallback since the RAW
    # load returned an undersized result.
    assert len(load_calls) == 2
    assert load_calls[0][0].lower().endswith(".nef")
    assert load_calls[1][0].lower().endswith(".jpg")
    # Final export must be the full-resolution cropped output (3000x2000),
    # not the downscaled embedded preview's crop (800x533).
    with Image.open(os.path.join(env["dest"], "source.jpg")) as img:
        assert img.size == (3000, 2000)


def test_export_falls_back_to_companion_when_raw_short_edge_is_smaller(
    export_env, monkeypatch,
):
    """Companion replaces RAW even when long edges tie.

    Codex's regression case: a 6000x3376 embedded preview for a 6000x4000
    RAW has the same long edge as the companion JPEG. A long-edge-only
    swap gate (``max(companion.size) > max(img.size)``) would keep the
    embedded preview and crop from pixels missing short-edge content. The
    swap must compare both axes.
    """
    import export as export_module

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    Image.new("RGB", (6000, 4000), color="green").save(
        str(env["src"] / "bird1.jpg"), "JPEG", quality=85,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='bird1.jpg',
               working_copy_path=NULL,
               width=6000, height=4000
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    load_calls = []

    def fake_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append((str(file_path), kwargs))
        if str(file_path).lower().endswith(".nef"):
            # Long edge ties the companion (6000), but the short edge
            # falls short of the 4000 sensor height.
            return Image.new("RGB", (6000, 3376), color="red")
        return Image.new("RGB", (6000, 4000), color="green")

    monkeypatch.setattr(export_module, "load_image", fake_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    # Both loads happen and the companion wins despite the long-edge tie.
    assert len(load_calls) == 2
    assert load_calls[0][0].lower().endswith(".nef")
    assert load_calls[1][0].lower().endswith(".jpg")
    with Image.open(os.path.join(env["dest"], "source.jpg")) as img:
        # 50% crop of full-size companion (6000x4000 -> 3000x2000), not
        # the undersized embedded preview's crop (6000x3376 -> 3000x1688)
        # that a long-edge-only gate would have kept.
        assert img.size == (3000, 2000)


def test_export_rejects_reduced_companion_when_raw_decode_fails(
    export_env, monkeypatch,
):
    """A reduced/aspect-cropped sidecar must not satisfy RAW fallback export."""
    import export as export_module

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    Image.new("RGB", (6000, 3376), color="green").save(
        env["src"] / "source.jpg", "JPEG", quality=95,
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='source.jpg',
               working_copy_path=NULL,
               width=6000, height=4000
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(env["p1"], {"rotation": 0})
    db.commit()

    load_calls = []

    def tracking_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append(str(file_path))
        if str(file_path).lower().endswith(".nef"):
            return None
        return Image.new("RGB", (3000, 1688), color="green")

    monkeypatch.setattr(export_module, "load_image", tracking_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 3000,
        },
    )

    assert result["exported"] == 0
    assert result["errors"] == ["source.NEF: failed to load image"]
    assert len(load_calls) == 1
    assert load_calls[0].lower().endswith(".nef")


def test_export_keeps_raw_when_decode_succeeds_at_full_size(
    export_env, monkeypatch,
):
    """A successful preserve-highlights RAW decode is not replaced by companion."""
    import export as export_module

    env = export_env
    db = env["db"]
    raw_path = env["src"] / "source.NEF"
    raw_path.write_bytes(b"\x00")
    db.conn.execute(
        """UPDATE photos
           SET filename='source.NEF', extension='.nef',
               companion_path='bird1.jpg',
               working_copy_path=NULL,
               width=6000, height=4000
           WHERE id=?""",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    load_calls = []

    def fake_load_image(file_path, max_size=1024, **kwargs):
        load_calls.append((str(file_path), kwargs))
        # RAW decode succeeds at full sensor dimensions.
        return Image.new("RGB", (6000, 4000), color="red")

    monkeypatch.setattr(export_module, "load_image", fake_load_image)

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    # Only the RAW load; no companion fallback when the RAW result is
    # already full-size.
    assert len(load_calls) == 1
    assert load_calls[0][0].lower().endswith(".nef")


def test_export_cropped_recipe_avoids_undersized_developed_output(export_env):
    """Cropped resized exports skip developed files that lack source pixels."""
    env = export_env
    db = env["db"]
    db.conn.execute(
        "UPDATE photos SET width=800, height=600 WHERE id=?",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}},
    )
    db.commit()

    developed = env["tmp_path"] / "developed"
    developed_subdir = developed / developed_folder_key(str(env["src"]))
    developed_subdir.mkdir(parents=True)
    Image.new("RGB", (400, 300), color="red").save(
        str(developed_subdir / "bird1.jpg"), "JPEG", quality=95,
    )

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 300,
            "developed_dir": str(developed),
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        assert img.size == (300, 225)


def test_export_cropped_recipe_uses_sufficient_developed_output(export_env):
    """Cropped exports keep developed files that satisfy the cropped output."""
    env = export_env
    db = env["db"]
    db.conn.execute(
        "UPDATE photos SET width=8000, height=6000 WHERE id=?",
        (env["p1"],),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.1, "h": 0.1}},
    )
    db.commit()

    developed = env["tmp_path"] / "developed"
    developed_subdir = developed / developed_folder_key(str(env["src"]))
    developed_subdir.mkdir(parents=True)
    Image.new("RGB", (8000, 6000), color="green").save(
        str(developed_subdir / "bird1.jpg"), "JPEG", quality=95,
    )
    os.remove(env["src"] / "bird1.jpg")

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 4000,
            "developed_dir": str(developed),
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        assert img.size == (800, 600)
        r, g, b = img.resize((1, 1)).getpixel((0, 0))
    assert g > r and g > b


def test_export_cropped_recipe_uses_exif_oriented_original_dimensions(export_env):
    """Crop-aware export sizing must match load_image's EXIF-transposed source."""
    env = export_env
    db = env["db"]
    src_path = env["src"] / "bird1.jpg"
    original = Image.new("RGB", (600, 400), color="red")
    exif = original.getexif()
    exif[0x0112] = 6
    original.save(str(src_path), "JPEG", quality=95, exif=exif.tobytes())
    db.conn.execute(
        "UPDATE photos SET width=?, height=?, exif_data=? WHERE id=?",
        (
            600,
            400,
            json.dumps({"EXIF": {"Orientation": 6}}),
            env["p1"],
        ),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        env["p1"],
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}},
    )
    db.commit()

    developed = env["tmp_path"] / "developed"
    developed_subdir = developed / developed_folder_key(str(env["src"]))
    developed_subdir.mkdir(parents=True)
    Image.new("RGB", (400, 400), color="green").save(
        str(developed_subdir / "bird1.jpg"), "JPEG", quality=95,
    )

    result = export_photos(
        db=db,
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "max_size": 500,
            "developed_dir": str(developed),
        },
    )

    assert result["exported"] == 1
    assert result["errors"] == []
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as img:
        assert max(img.size) == 500
        r, g, b = img.resize((1, 1)).getpixel((0, 0))
    assert r > g and r > b


def test_export_photos_subdirectories(export_env):
    """export_photos creates subdirectories from template."""
    env = export_env
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{species}/{date}_{seq}"},
    )
    assert result["exported"] == 2
    # p1 has species keyword
    assert os.path.isfile(os.path.join(env["dest"], "Red-tailed Hawk", "2024-06-15_0001.jpg"))
    # p2 has no species
    assert os.path.isfile(os.path.join(env["dest"], "unknown", "2024-06-16_0001.jpg"))


def test_export_photos_collision_renames(export_env):
    """export_photos appends _2, _3 on filename collisions."""
    env = export_env
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "photo"},
    )
    assert result["exported"] == 2
    assert os.path.isfile(os.path.join(env["dest"], "photo.jpg"))
    assert os.path.isfile(os.path.join(env["dest"], "photo_2.jpg"))


def test_concurrent_exports_claim_distinct_output_paths(export_env, monkeypatch):
    """Concurrent jobs must never select and overwrite the same filename."""
    env = export_env
    save_barrier = threading.Barrier(2)
    real_save_export_image = export_mod._save_export_image

    def synchronized_save(img, output, format_info, quality):
        save_barrier.wait(timeout=10)
        return real_save_export_image(img, output, format_info, quality)

    monkeypatch.setattr(
        export_mod, "_save_export_image", synchronized_save,
    )
    db_path = str(env["tmp_path"] / "test.db")
    workspace_id = env["db"]._active_workspace_id

    def run_export(photo_id):
        thread_db = Database(db_path)
        thread_db.set_active_workspace(workspace_id)
        try:
            return export_photos(
                db=thread_db,
                vireo_dir=env["vireo_dir"],
                photo_ids=[photo_id],
                destination=env["dest"],
                options={"naming_template": "photo"},
            )
        finally:
            thread_db.close()

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(run_export, [env["p1"], env["p2"]]))

    assert all(result["exported"] == 1 for result in results)
    assert all(result["errors"] == [] for result in results)
    assert sorted(os.listdir(env["dest"])) == ["photo.jpg", "photo_2.jpg"]


def test_preview_export_renames_reports_existing_file(export_env):
    """The export preflight exposes the numbered name before rendering."""
    env = export_env
    os.makedirs(env["dest"])
    existing = os.path.join(env["dest"], "bird1.jpg")
    Image.new("RGB", (20, 20), color="green").save(existing, "JPEG")

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert renames == [{
        "photo_id": env["p1"],
        "requested_name": "bird1.jpg",
        "export_name": "bird1_2.jpg",
        "destination": env["dest"],
    }]


def test_preview_export_renames_treats_dangling_symlinks_as_occupied(export_env):
    """Preflight must match exclusive creation for dangling directory entries."""
    env = export_env
    os.makedirs(env["dest"])
    requested = os.path.join(env["dest"], "bird1.jpg")
    numbered = os.path.join(env["dest"], "bird1_2.jpg")
    try:
        os.symlink("missing-requested-target", requested)
        os.symlink("missing-numbered-target", numbered)
    except OSError as exc:
        pytest.skip(f"symlinks are unavailable: {exc}")

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert renames == [{
        "photo_id": env["p1"],
        "requested_name": "bird1.jpg",
        "export_name": "bird1_3.jpg",
        "destination": env["dest"],
    }]


def test_preview_export_renames_reports_same_batch_collision(export_env):
    """Preflight also predicts collisions created by earlier batch entries."""
    env = export_env

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "photo", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("photo.jpg", "photo_2.jpg"),
    ]


@pytest.mark.parametrize("beside_originals", [False, True])
def test_export_preview_matches_numbering_and_batch_sequences(export_env, beside_originals):
    """Preflight and rendering agree across species directories and repeated runs."""
    env = export_env
    destination = None if beside_originals else env["dest"]
    base = env["src"] if beside_originals else Path(env["dest"])
    output = base / "shared"
    for species in ("Red-tailed Hawk", "unknown"):
        folder = output / species
        folder.mkdir(parents=True)
        (folder / "0001.jpg").write_bytes(b"existing export")
    photo_ids = [env["p1"], env["p2"], env["p1"]]
    options = {
        "naming_template": "{species}/{seq}",
        "format": "jpeg",
        "export_to_subfolder": True,
        "subfolder_name": "shared",
        "collect_files": True,
    }

    preview = export_mod.preview_export(env["db"], photo_ids, destination, options)
    result = export_photos(env["db"], env["vireo_dir"], photo_ids, destination, options)

    assert preview["destination_folders"] == [str(base)]
    assert result["errors"] == []
    assert result["exported"] == 3
    assert result["files"] == [
        str(output / "Red-tailed Hawk" / "0001_2.jpg"),
        str(output / "unknown" / "0001_2.jpg"),
        str(output / "Red-tailed Hawk" / "0002.jpg"),
    ]
    assert result["renames"] == [
        {key: value for key, value in rename.items() if key not in ("photo_id", "destination")}
        for rename in preview["renames"]
    ]
    for species in ("Red-tailed Hawk", "unknown"):
        assert (output / species / "0001.jpg").read_bytes() == b"existing export"

    # A subsequent export starts a fresh sequence while respecting files
    # written by the earlier batch.
    again = export_photos(env["db"], env["vireo_dir"], [env["p1"]], destination, options)
    assert again["errors"] == []
    assert again["files"] == [str(output / "Red-tailed Hawk" / "0001_3.jpg")]


def test_export_preview_and_render_reject_symlink_escape(export_env, tmp_path):
    env = export_env
    outside = tmp_path / "outside"
    outside.mkdir()
    destination = Path(env["dest"])
    destination.mkdir()
    try:
        (destination / "escape").symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlinks are unavailable: {exc}")
    options = {"naming_template": "escape/{original}"}
    photo_ids = [env["p1"]]

    preview = export_mod.preview_export(env["db"], photo_ids, str(destination), options)
    result = export_photos(env["db"], env["vireo_dir"], photo_ids, str(destination), options)

    assert preview["renames"] == preview["destination_folders"] == preview["files"] == []
    assert preview["skipped"] == [{"photo_id": env["p1"], "reason": "unsafe output path"}]
    assert result["exported"] == 0
    assert result["errors"] == ["bird1.jpg: unsafe output path rejected"]
    assert list(outside.iterdir()) == []


def _mock_destination_reservations(monkeypatch, key):
    """Install an in-memory destination with a chosen filename comparison."""

    class FakeReservations:
        def __init__(self, destination):
            self.destination = destination
            self.paths = set()

        def contains(self, candidate, destination=None):
            destination = destination or self.destination
            return key(os.path.relpath(candidate, destination)) in self.paths

        def add(self, candidate, destination=None):
            destination = destination or self.destination
            self.paths.add(key(os.path.relpath(candidate, destination)))

        def close(self):
            pass

    monkeypatch.setattr(
        export_mod, "_DestinationPathReservations", FakeReservations,
    )


def _ntfs_test_key(path):
    """Model the NTFS distinctions exercised by these regression tests."""
    return "".join(
        "σ" if character in {"Σ", "σ", "ς"} else character.lower()
        for character in path
    )


def test_preview_export_renames_respects_case_insensitive_destination(
    export_env, monkeypatch,
):
    """Case-only batch twins are collisions when the target folds case."""
    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'Photo.jpg' WHERE id = ?",
        (env["p1"],),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'photo.jpg' WHERE id = ?",
        (env["p2"],),
    )
    env["db"].conn.commit()
    _mock_destination_reservations(monkeypatch, _ntfs_test_key)
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("photo.jpg", "photo_2.jpg"),
    ]


def test_preview_export_renames_probes_nested_output_filesystem(
    export_env, monkeypatch,
):
    """A mounted template subdirectory supplies its own filename semantics."""
    env = export_env
    destination = env["tmp_path"] / "export_out"
    mounted_output = destination / "mounted"
    mounted_output.mkdir(parents=True)
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'Photo.jpg' WHERE id = ?",
        (env["p1"],),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'photo.jpg' WHERE id = ?",
        (env["p2"],),
    )
    env["db"].conn.commit()
    observed_destinations = []

    class MountedReservations:
        def __init__(self, reservation_destination):
            self.destination = os.path.realpath(reservation_destination)
            self.paths = set()
            observed_destinations.append(self.destination)

        def contains(self, candidate, destination=None):
            relative = os.path.relpath(candidate, destination or self.destination)
            return relative.lower() in self.paths

        def add(self, candidate, destination=None):
            relative = os.path.relpath(candidate, destination or self.destination)
            self.paths.add(relative.lower())

        def close(self):
            pass

    monkeypatch.setattr(
        export_mod, "_DestinationPathReservations", MountedReservations,
    )
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=str(destination),
        options={"naming_template": "mounted/{original}", "format": "jpg"},
    )

    assert observed_destinations == [os.path.realpath(mounted_output)]
    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("photo.jpg", "photo_2.jpg"),
    ]


def test_preview_export_renames_keeps_case_twins_on_empty_linux_target(
    export_env, monkeypatch,
):
    """An empty case-sensitive target must not produce a phantom rename."""
    env = export_env
    empty_destination = env["tmp_path"] / "empty-export"
    empty_destination.mkdir()
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'Photo.jpg' WHERE id = ?",
        (env["p1"],),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = 'photo.jpg' WHERE id = ?",
        (env["p2"],),
    )
    env["db"].conn.commit()
    _mock_destination_reservations(monkeypatch, lambda path: path)
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=str(empty_destination),
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert renames == []


def test_destination_reservations_match_empty_volume(tmp_path):
    """Batch reservations use the selected volume's filename behavior."""
    destination = tmp_path / "empty-destination"
    destination.mkdir()

    probe = destination / "VireoÉCaseCheck"
    probe.write_text("probe")
    try:
        observed_case = (destination / "vIREOécASEcHECK").exists()
        observed_normalization = (
            destination / unicodedata.normalize("NFD", probe.name)
        ).exists()
    finally:
        probe.unlink()

    with export_mod._DestinationPathReservations(str(destination)) as reservations:
        reservations.add(probe)
        detected_case = reservations.contains(
            destination / "vIREOécASEcHECK"
        )
        detected_normalization = reservations.contains(
            destination / unicodedata.normalize("NFD", probe.name)
        )

    assert detected_case is observed_case
    assert detected_normalization is observed_normalization
    assert list(destination.iterdir()) == []


def test_destination_reservations_fail_when_volume_cannot_be_probed(
    tmp_path, monkeypatch,
):
    """Preflight must not claim no collision after losing volume semantics."""
    destination = tmp_path / "destination"
    destination.mkdir()

    def deny_temporary_directory(*_args, **_kwargs):
        raise PermissionError("directory creation denied")

    monkeypatch.setattr(
        export_mod.tempfile,
        "TemporaryDirectory",
        deny_temporary_directory,
    )

    with pytest.raises(
        export_mod.ExportPreflightError,
        match="could not verify filename collisions",
    ):
        export_mod._DestinationPathReservations(str(destination))


def test_destination_reservations_resolve_directory_symlinks(tmp_path):
    """A real directory and its symlink reserve the same export path."""
    destination = tmp_path / "destination"
    real_directory = destination / "real"
    alias_directory = destination / "alias"
    real_directory.mkdir(parents=True)
    try:
        alias_directory.symlink_to(real_directory, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlinks are unavailable: {exc}")

    with export_mod._DestinationPathReservations(str(destination)) as reservations:
        reservations.add(real_directory / "photo.jpg")
        assert reservations.contains(alias_directory / "photo.jpg")

    assert set(destination.iterdir()) == {real_directory, alias_directory}


def test_destination_identity_matches_volume_equivalent_root_spellings(tmp_path):
    """Case/normalization aliases share identity when the volume equates them."""
    destination = tmp_path / "VireoÉRoot"
    destination.mkdir()
    aliases = {
        tmp_path / destination.name.lower(),
        tmp_path / unicodedata.normalize("NFD", destination.name),
    }
    equivalent_aliases = [
        alias for alias in aliases
        if alias != destination
        and alias.exists()
        and os.path.samefile(alias, destination)
    ]
    if not equivalent_aliases:
        pytest.skip("test volume preserves case and Unicode normalization")

    expected = export_mod._destination_path_identity(destination)
    assert all(
        export_mod._destination_path_identity(alias) == expected
        for alias in equivalent_aliases
    )


def test_preview_export_renames_verifies_colliding_directory_identities(
    tmp_path, monkeypatch,
):
    """Non-unique directory inodes must not merge unrelated export folders."""
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    Image.new("RGB", (20, 20), color="red").save(first / "bird.jpg", "JPEG")
    Image.new("RGB", (20, 20), color="blue").save(second / "bird.jpg", "JPEG")
    db = Database(str(tmp_path / "identity.db"))
    workspace_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(workspace_id)
    first_folder = workspace_folders.add_folder(db, str(first), name="First")
    second_folder = workspace_folders.add_folder(db, str(second), name="Second")
    first_photo = photo_ingest.add_photo(
        db, folder_id=first_folder,
        filename="bird.jpg",
        extension=".jpg",
        file_size=1,
        file_mtime=1,
        timestamp="2024-01-01T00:00:00",
    )
    second_photo = photo_ingest.add_photo(
        db, folder_id=second_folder,
        filename="bird.jpg",
        extension=".jpg",
        file_size=1,
        file_mtime=1,
        timestamp="2024-01-01T00:00:00",
    )
    monkeypatch.setattr(
        export_mod,
        "_destination_path_identity",
        lambda _path: ("filesystem", 1, 0),
    )

    renames = preview_export_renames(
        db=db,
        photo_ids=[first_photo, second_photo],
        destination=None,
        options={"naming_template": "photo", "format": "jpg"},
    )

    assert renames == []


def test_preview_export_renames_shares_aliased_destination_roots(export_env):
    """Beside-original aliases share one set of planned export paths."""
    env = export_env
    alias_directory = env["tmp_path"] / env["src"].name.upper()
    if not (
        alias_directory != env["src"]
        and alias_directory.exists()
        and os.path.samefile(alias_directory, env["src"])
    ):
        alias_directory = env["tmp_path"] / "src-alias"
        try:
            alias_directory.symlink_to(env["src"], target_is_directory=True)
        except OSError as exc:
            pytest.skip(f"directory aliases are unavailable: {exc}")
    alias_folder_id = workspace_folders.add_folder(
        env["db"], str(alias_directory), name="Safari alias",
    )
    env["db"].conn.execute(
        "UPDATE photos SET folder_id = ?, filename = ? WHERE id = ?",
        (alias_folder_id, "bird1.jpg", env["p2"]),
    )
    env["db"].conn.commit()

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=None,
        options={"naming_template": "photo", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("photo.jpg", "photo_2.jpg"),
    ]


def test_preview_export_renames_respects_unicode_equivalent_destination(
    export_env, monkeypatch,
):
    """NFC/NFD batch twins collide when the target treats them as aliases."""
    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("é.jpg", env["p1"]),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("e\u0301.jpg", env["p2"]),
    )
    env["db"].conn.commit()
    _mock_destination_reservations(
        monkeypatch,
        lambda path: unicodedata.normalize("NFC", path),
    )
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("e\u0301.jpg", "e\u0301_2.jpg"),
    ]


def test_preview_export_renames_preserves_non_equivalent_casefold_names(
    export_env, monkeypatch,
):
    """Case-insensitive targets do not equate linguistic ß/ss spellings."""
    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("straße.jpg", env["p1"]),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("strasse.jpg", env["p2"]),
    )
    env["db"].conn.commit()
    _mock_destination_reservations(monkeypatch, _ntfs_test_key)
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert renames == []


def test_preview_export_renames_detects_ntfs_sigma_aliases(
    export_env, monkeypatch,
):
    """NTFS-equivalent sigma spellings are reserved as one destination."""
    env = export_env
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("Σ.jpg", env["p1"]),
    )
    env["db"].conn.execute(
        "UPDATE photos SET filename = ? WHERE id = ?",
        ("ς.jpg", env["p2"]),
    )
    env["db"].conn.commit()
    _mock_destination_reservations(monkeypatch, _ntfs_test_key)
    monkeypatch.setattr(
        export_mod,
        "_select_export_source",
        lambda **_kwargs: str(env["src"] / "bird1.jpg"),
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("ς.jpg", "ς_2.jpg"),
    ]


def test_preview_export_renames_skips_missing_source_before_sequence(
    export_env,
):
    """Missing photos do not shift sequence numbers used by real exports."""
    env = export_env
    missing_id = photo_ingest.add_photo(
        env["db"], folder_id=env["fid"],
        filename="missing.jpg",
        extension=".jpg",
        file_size=0,
        file_mtime=0,
        timestamp="2024-06-14T10:00:00",
    )
    os.makedirs(env["dest"])
    Image.new("RGB", (20, 20)).save(
        os.path.join(env["dest"], "bird1_0001.jpg"), "JPEG",
    )

    renames = preview_export_renames(
        db=env["db"],
        photo_ids=[missing_id, env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}_{seq}", "format": "jpg"},
    )

    assert [(item["requested_name"], item["export_name"]) for item in renames] == [
        ("bird1_0001.jpg", "bird1_0001_2.jpg"),
    ]

    result = export_photos(
        env["db"], env["vireo_dir"], [missing_id, env["p1"]], env["dest"],
        options={"naming_template": "{original}_{seq}", "format": "jpg", "collect_files": True},
    )
    assert result["errors"] == ["missing.jpg: source file missing"]
    assert result["files"] == [os.path.join(env["dest"], renames[0]["export_name"])]
    assert result["renamed"] == 1


def test_export_preserves_preview_numbering_after_decode_failure(export_env):
    """A present file gets a number at preflight even if it later fails to decode."""
    env = export_env
    (env["src"] / "bird1.jpg").write_bytes(b"unreadable image")
    ids = [env["p1"], env["p2"]]
    options = {"naming_template": "{seq}", "collect_files": True}
    preview = export_mod.preview_export(env["db"], ids, env["dest"], options)
    result = export_photos(env["db"], env["vireo_dir"], ids, env["dest"], options)

    assert len(result["errors"]) == 1
    assert result["files"] == [preview["files"][1]["path"]]


def test_export_photos_convert_png_batch_deduplicates_extension(export_env):
    """Batch conversion uses the selected extension for every output/collision."""
    env = export_env
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "converted", "format": "png"},
    )

    assert result["exported"] == 2
    first = os.path.join(env["dest"], "converted.png")
    second = os.path.join(env["dest"], "converted_2.png")
    assert os.path.isfile(first)
    assert os.path.isfile(second)
    assert not os.path.exists(os.path.join(env["dest"], "converted.jpg"))
    with Image.open(first) as img:
        assert img.format == "PNG"
    with Image.open(second) as img:
        assert img.format == "PNG"


def test_export_photos_convert_tiff_applies_recipe_and_resize(export_env):
    """Converted exports still apply edit recipes before final resizing."""
    env = export_env
    env["db"].set_photo_edit_recipe(
        env["p1"],
        {
            "rotation": 90,
            "crop": {"x": 0, "y": 0, "w": 0.5, "h": 1},
        },
    )
    env['db'].commit()

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "format": "tiff",
            "max_size": 400,
        },
    )

    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird1.tiff")
    with Image.open(out_path) as img:
        assert img.format == "TIFF"
        assert img.size == (150, 400)


def test_export_rejects_unknown_output_format(export_env):
    """Unknown export formats fail before writing partial outputs."""
    env = export_env
    with pytest.raises(ValueError, match="format must be one of"):
        export_photos(
            db=env["db"],
            vireo_dir=env["vireo_dir"],
            photo_ids=[env["p1"]],
            destination=env["dest"],
            options={"naming_template": "{original}", "format": "bmp"},
        )


def test_export_photos_quality(export_env):
    """export_photos respects quality setting."""
    env = export_env
    # Export at low quality
    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "quality": 20},
    )
    low_q = os.path.getsize(os.path.join(env["dest"], "bird1.jpg"))

    # Export at high quality to a different dest
    dest2 = env["dest"] + "_hq"
    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=dest2,
        options={"naming_template": "{original}", "quality": 95},
    )
    high_q = os.path.getsize(os.path.join(dest2, "bird1.jpg"))
    assert high_q > low_q


def test_export_photos_progress_callback(export_env):
    """export_photos calls progress callback with current, total, filename."""
    env = export_env
    calls = []
    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
        progress_cb=lambda c, t, f: calls.append((c, t, f)),
    )
    assert len(calls) == 2
    assert calls[0] == (1, 2, "bird1.jpg")
    assert calls[1] == (2, 2, "bird2.jpg")


def test_export_photos_missing_source(export_env):
    """export_photos reports error for missing source files."""
    env = export_env
    os.remove(str(env["src"] / "bird1.jpg"))
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )
    assert result["exported"] == 0
    assert len(result["errors"]) == 1


def test_export_traversal_template_is_sanitized(export_env, tmp_path):
    """Templates with '..' segments are sanitized so output stays inside destination."""
    env = export_env
    # A template like "../escaped/{original}" must not write outside destination.
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "../escaped/{original}"},
    )
    assert result["exported"] == 1
    # The file must exist inside the destination, not outside it.
    for root, _dirs, files in os.walk(env["dest"]):
        for f in files:
            full = os.path.join(root, f)
            assert os.path.realpath(full).startswith(os.path.realpath(env["dest"]))
    # Confirm the sibling directory was NOT created
    sibling = os.path.join(os.path.dirname(env["dest"]), "escaped")
    assert not os.path.exists(sibling), "path traversal escaped the destination directory"


def test_export_no_resize_uses_original_not_working_copy(export_env, tmp_path):
    """When no resize is requested, export uses the original file, not the working copy."""
    env = export_env
    # Create a fake (smaller) working copy
    wc_dir = os.path.join(env["vireo_dir"], "thumbnails")
    os.makedirs(wc_dir, exist_ok=True)
    small_wc = os.path.join(wc_dir, "bird1_wc.jpg")
    small_img = Image.new("RGB", (100, 75), color="green")
    small_img.save(small_wc, "JPEG")

    # Patch the DB to return a photo row that has working_copy_path set
    # We update the photo record directly via the DB connection
    env["db"].conn.execute(
        "UPDATE photos SET working_copy_path = ? WHERE id = ?",
        ("thumbnails/bird1_wc.jpg", env["p1"]),
    )
    env["db"].conn.commit()

    # Export without resize — must use original (800x600), not working copy (100x75)
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": None},
    )
    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird1.jpg")
    with Image.open(out_path) as img:
        assert img.size == (800, 600)  # original dimensions, not the 100x75 working copy


def test_export_with_resize_may_use_working_copy(export_env):
    """When resize is requested and a working copy exists, it is used as the source."""
    env = export_env
    # Create a fake working copy larger than the requested max_size
    wc_dir = os.path.join(env["vireo_dir"], "thumbnails")
    os.makedirs(wc_dir, exist_ok=True)
    small_wc = os.path.join(wc_dir, "bird1_wc.jpg")
    wc_img = Image.new("RGB", (600, 400), color="blue")
    wc_img.save(small_wc, "JPEG")

    env["db"].conn.execute(
        "UPDATE photos SET working_copy_path = ? WHERE id = ?",
        ("thumbnails/bird1_wc.jpg", env["p1"]),
    )
    env["db"].conn.commit()

    # Export with resize — working copy should be preferred
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 300},
    )
    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird1.jpg")
    with Image.open(out_path) as img:
        assert max(img.size) <= 300


def test_export_large_max_size_uses_original(export_env):
    """When max_size exceeds working copy cap, export uses the original file."""
    env = export_env
    wc_dir = os.path.join(env["vireo_dir"], "thumbnails")
    os.makedirs(wc_dir, exist_ok=True)
    small_wc = os.path.join(wc_dir, "bird1_wc.jpg")
    # Simulate a capped working copy (100x75)
    Image.new("RGB", (100, 75), color="green").save(small_wc, "JPEG")

    env["db"].conn.execute(
        "UPDATE photos SET working_copy_path = ? WHERE id = ?",
        ("thumbnails/bird1_wc.jpg", env["p1"]),
    )
    env["db"].conn.commit()

    # Request max_size=8000, well above the default working_copy_max_size (4096)
    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 8000},
    )
    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird1.jpg")
    with Image.open(out_path) as img:
        # Should use original (800x600), not working copy (100x75)
        assert img.size == (800, 600)


def _avg_rgb(path):
    """Return the average RGB tuple of an image across a small sample grid."""
    with Image.open(path) as img:
        rgb = img.convert("RGB")
        w, h = rgb.size
        xs = (w // 10, w // 4, w // 2, 3 * w // 4, 9 * w // 10)
        ys = (h // 10, h // 4, h // 2, 3 * h // 4, 9 * h // 10)
        rs, gs, bs, n = 0, 0, 0, 0
        for x in xs:
            for y in ys:
                r, g, b = rgb.getpixel((x, y))
                rs += r
                gs += g
                bs += b
                n += 1
        return (rs // n, gs // n, bs // n)


def test_export_prefers_developed_jpg_when_present(export_env):
    """When <folder>/developed/<stem>.jpg exists, export uses it, not the original.

    Motivation: darktable produces the user's intended rendering; export has
    historically re-decoded the RAW via libraw, discarding that rendering.
    """
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    # Visually distinct from the red original.
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, f"expected green-dominant from developed JPG, got rgb=({r},{g},{b})"


def test_export_prefers_developed_tiff_when_jpg_absent(export_env):
    """Developed output may be .tiff — export prefers it over the RAW."""
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(20, 30, 220)).save(
        str(developed_dir / "bird1.tiff"), "TIFF",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert b > r and b > g, f"expected blue-dominant from developed TIFF, got rgb=({r},{g},{b})"


def test_export_tiff_prefers_developed_tiff_over_developed_jpg(export_env):
    """TIFF exports use the TIFF developed source when both formats exist."""
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(20, 30, 220)).save(
        str(developed_dir / "bird1.tiff"), "TIFF",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "tiff"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.tiff"))
    assert b > r and b > g, (
        f"expected blue-dominant from developed TIFF, got rgb=({r},{g},{b})"
    )


def test_export_png_prefers_developed_tiff_over_developed_jpg(export_env):
    """PNG exports use the best developed source instead of stale JPEG."""
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(20, 30, 220)).save(
        str(developed_dir / "bird1.tiff"), "TIFF",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "png"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.png"))
    assert b > r and b > g, (
        f"expected blue-dominant from developed TIFF, got rgb=({r},{g},{b})"
    )


def test_export_tries_next_developed_candidate_when_preferred_is_too_small(export_env):
    """A too-small preferred developed file should not hide a usable fallback."""
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (200, 150), color=(20, 30, 220)).save(
        str(developed_dir / "bird1.tiff"), "TIFF",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "format": "png", "max_size": 400},
    )

    assert result["exported"] == 1
    out_path = os.path.join(env["dest"], "bird1.png")
    with Image.open(out_path) as img:
        assert max(img.size) == 400
    r, g, b = _avg_rgb(out_path)
    assert g > r and g > b, (
        f"expected green-dominant from sufficient developed JPG, got rgb=({r},{g},{b})"
    )


def test_export_falls_back_to_original_when_no_developed(export_env):
    """No developed output → export uses the original file (existing behavior)."""
    env = export_env
    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert r > g and r > b, f"expected red-dominant from original, got rgb=({r},{g},{b})"


def test_export_honors_configured_developed_dir(export_env):
    """When developed_dir option is passed, export looks there, not in <folder>/developed/.

    Mirrors the darktable_output_dir config: users who configure a custom
    output location expect export to find the developed outputs at that
    location. Files are looked up under a per-folder subdir keyed by a
    hash of the source folder's path (see `developed_folder_key`); that
    matches the develop job's write convention and keeps lookups
    one-to-one when two source folders share a basename.
    """
    env = export_env
    # Decoy in the default location — export must NOT pick this.
    decoy_dir = env["src"] / "developed"
    decoy_dir.mkdir()
    Image.new("RGB", (800, 600), color=(200, 200, 0)).save(
        str(decoy_dir / "bird1.jpg"), "JPEG",
    )
    # Real output in the configured dir, under the per-folder subdir.
    configured = env["tmp_path"] / "darktable_out"
    configured.mkdir()
    folder_subdir = configured / developed_folder_key(str(env["src"]))
    folder_subdir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(folder_subdir / "bird1.jpg"), "JPEG",
    )

    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "developed_dir": str(configured),
        },
    )

    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, f"expected green-dominant from configured dir, got rgb=({r},{g},{b})"


def test_export_developed_matches_uppercase_extension(export_env):
    """Developed files with uppercase extensions are still matched.

    Regression: `_find_developed_output` previously probed only lowercase
    extensions, so on case-sensitive filesystems a developed file written
    as IMG_0001.JPG (or .TIFF) silently fell through to the RAW fallback.
    That can happen when darktable_output_format is configured uppercase
    or for files placed manually.
    """
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.JPG"), "JPEG", quality=95,
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, (
        f"expected green-dominant from uppercase-ext developed JPG, got rgb=({r},{g},{b})"
    )


def test_export_developed_matches_uppercase_tiff(export_env):
    """Uppercase TIFF extensions also match when no JPG is present."""
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(20, 30, 220)).save(
        str(developed_dir / "bird1.TIFF"), "TIFF",
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert b > r and b > g, (
        f"expected blue-dominant from uppercase-ext developed TIFF, got rgb=({r},{g},{b})"
    )


def test_export_configured_developed_dir_disambiguates_same_basename(tmp_path):
    """Two folders with the same basename resolve to distinct developed outputs.

    Regression: previously the configured developed_dir lookup used only the
    filename stem, so two photos named IMG_0001.CR3 in different source
    folders both resolved to <developed_dir>/IMG_0001.jpg — silently mixing
    developed outputs. Each photo's developed file now lives under a
    per-source-folder subdir keyed by a hash of the folder's path
    (see `developed_folder_key`), so matches are one-to-one.
    """
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    # Two source folders, each with a photo that shares the same basename.
    src_a = tmp_path / "folderA"
    src_a.mkdir()
    src_b = tmp_path / "folderB"
    src_b.mkdir()
    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    dest = tmp_path / "export_out"

    # Originals are visually distinct so we can tell them apart in the output.
    Image.new("RGB", (800, 600), color=(200, 0, 0)).save(
        str(src_a / "IMG_0001.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(0, 0, 200)).save(
        str(src_b / "IMG_0001.jpg"), "JPEG", quality=95,
    )

    fid_a = workspace_folders.add_folder(db, str(src_a), name="A")
    fid_b = workspace_folders.add_folder(db, str(src_b), name="B")
    pid_a = photo_ingest.add_photo(db, folder_id=fid_a, filename="IMG_0001.jpg", extension=".jpg",
                         file_size=1, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid_b, filename="IMG_0001.jpg", extension=".jpg",
                         file_size=1, file_mtime=1.0)

    # Developed outputs under <developed_dir>/<path_key>/<stem>.jpg — two
    # distinct files, each a different solid color. Keys derive from each
    # folder's path, so the two folders get distinct subdirs.
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    key_a = developed_folder_key(str(src_a))
    key_b = developed_folder_key(str(src_b))
    assert key_a != key_b
    (developed / key_a).mkdir()
    (developed / key_b).mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed / key_a / "IMG_0001.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(200, 200, 10)).save(
        str(developed / key_b / "IMG_0001.jpg"), "JPEG", quality=95,
    )

    export_photos(
        db=db,
        vireo_dir=str(vireo_dir),
        photo_ids=[pid_a, pid_b],
        destination=str(dest),
        options={
            "naming_template": "{folder}/{original}",
            "developed_dir": str(developed),
        },
    )

    # {folder} in the naming template resolves to the source folder's
    # basename (folderA / folderB), so outputs land under those dirs.
    r_a, g_a, b_a = _avg_rgb(os.path.join(str(dest), "folderA", "IMG_0001.jpg"))
    r_b, g_b, b_b = _avg_rgb(os.path.join(str(dest), "folderB", "IMG_0001.jpg"))
    # Folder A got the green-dominant developed output.
    assert g_a > r_a and g_a > b_a, f"A: expected green-dominant, got rgb=({r_a},{g_a},{b_a})"
    # Folder B got the yellow-dominant (red+green) developed output.
    assert r_b > b_b and g_b > b_b, f"B: expected yellow-dominant, got rgb=({r_b},{g_b},{b_b})"


def _fs_is_case_sensitive(path):
    """Return True if creating 'x' and 'X' in path yields two distinct files."""
    probe_lo = os.path.join(str(path), "_case_probe_a")
    probe_up = os.path.join(str(path), "_CASE_PROBE_A")
    try:
        open(probe_lo, "w").close()
        result = not os.path.exists(probe_up)
        return result
    finally:
        with contextlib.suppress(OSError):
            os.remove(probe_lo)


def test_export_developed_stem_match_is_case_sensitive(tmp_path):
    """Two photos whose filenames differ only by case resolve to distinct developed files.

    Regression: `_find_developed_output` used to lowercase the search stem
    as well as the directory entries, so on case-sensitive filesystems
    Bird1.CR3 and bird1.CR3 in the same source folder silently collided
    on the same developed file. Stems must match case-sensitively.
    """
    if not _fs_is_case_sensitive(tmp_path):
        pytest.skip("filesystem is case-insensitive; scenario cannot occur here")

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "src"
    src.mkdir()
    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    dest = tmp_path / "export_out"

    # Two originals in the same folder with stems that differ only by case.
    Image.new("RGB", (800, 600), color=(200, 0, 0)).save(
        str(src / "Bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(0, 0, 200)).save(
        str(src / "bird1.jpg"), "JPEG", quality=95,
    )

    fid = workspace_folders.add_folder(db, str(src), name="Mixed")
    pid_upper = photo_ingest.add_photo(db, folder_id=fid, filename="Bird1.jpg", extension=".jpg",
                             file_size=1, file_mtime=1.0)
    pid_lower = photo_ingest.add_photo(db, folder_id=fid, filename="bird1.jpg", extension=".jpg",
                             file_size=1, file_mtime=2.0)

    # Developed outputs with matching cases. If the lookup lowercases the
    # stem, both photos resolve to whichever entry os.listdir happens to
    # return first — a silent data-correctness bug.
    developed = src / "developed"
    developed.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed / "Bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(200, 200, 10)).save(
        str(developed / "bird1.jpg"), "JPEG", quality=95,
    )

    # Export one at a time so the two output filenames don't collide on
    # a case-insensitive destination view; they land with their own cases.
    export_photos(
        db=db,
        vireo_dir=str(vireo_dir),
        photo_ids=[pid_upper],
        destination=str(dest),
        options={"naming_template": "{original}"},
    )
    export_photos(
        db=db,
        vireo_dir=str(vireo_dir),
        photo_ids=[pid_lower],
        destination=str(dest),
        options={"naming_template": "{original}"},
    )

    r_u, g_u, b_u = _avg_rgb(os.path.join(str(dest), "Bird1.jpg"))
    r_l, g_l, b_l = _avg_rgb(os.path.join(str(dest), "bird1.jpg"))
    # Bird1.jpg (upper) → green-dominant developed output.
    assert g_u > r_u and g_u > b_u, (
        f"Bird1: expected green-dominant developed, got rgb=({r_u},{g_u},{b_u})"
    )
    # bird1.jpg (lower) → yellow-dominant developed output.
    assert r_l > b_l and g_l > b_l, (
        f"bird1: expected yellow-dominant developed, got rgb=({r_l},{g_l},{b_l})"
    )


def test_export_legacy_flat_developed_dir_fallback(export_env):
    """Developed outputs written flat to <developed_dir>/<stem>.<ext> still light up.

    Before the per-folder nesting convention existed, the develop job wrote
    directly into `darktable_output_dir` with no per-folder subdir. Users
    who upgraded would otherwise silently regress to RAW export; the flat
    path is still probed as a last-resort fallback.
    """
    env = export_env
    configured = env["tmp_path"] / "darktable_out"
    configured.mkdir()
    # Legacy flat layout — no <folder_id>/ subdir.
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(configured / "bird1.jpg"), "JPEG", quality=95,
    )

    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "developed_dir": str(configured),
        },
    )

    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, (
        f"expected green-dominant from legacy flat developed dir, got rgb=({r},{g},{b})"
    )


def test_export_folder_scoped_developed_wins_over_legacy_flat(export_env):
    """When both folder-scoped and legacy flat outputs exist, folder-scoped wins.

    The legacy flat fallback exists only to avoid regressing libraries that
    predate the per-folder nesting. Any newly-developed file (written under
    <path_key>/) must still take precedence so same-basename collisions
    across folders stay resolved one-to-one.
    """
    env = export_env
    configured = env["tmp_path"] / "darktable_out"
    configured.mkdir()
    # Legacy flat (yellow) — should NOT be picked when a folder-scoped file exists.
    Image.new("RGB", (800, 600), color=(200, 200, 10)).save(
        str(configured / "bird1.jpg"), "JPEG", quality=95,
    )
    # Folder-scoped (green) — wins.
    folder_subdir = configured / developed_folder_key(str(env["src"]))
    folder_subdir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(folder_subdir / "bird1.jpg"), "JPEG", quality=95,
    )

    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={
            "naming_template": "{original}",
            "developed_dir": str(configured),
        },
    )

    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, (
        f"expected green-dominant folder-scoped output to win, got rgb=({r},{g},{b})"
    )


def test_export_caches_developed_dir_scans(export_env, monkeypatch):
    """os.listdir is called at most once per developed directory across the export.

    Regression guard: without caching, `_find_developed_output` rescans the
    same folder for every photo, turning a single-directory export of N
    photos into N×cost(listdir). The per-export index collapses that back
    to one listdir per distinct base directory.
    """
    env = export_env
    # Develop both photos into a shared directory so every photo probes
    # the same developed folder(s).
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed_dir / "bird2.jpg"), "JPEG", quality=95,
    )

    import export as export_module

    counts = {}
    real_listdir = os.listdir

    def counting_listdir(path):
        counts[path] = counts.get(path, 0) + 1
        return real_listdir(path)

    monkeypatch.setattr(export_module.os, "listdir", counting_listdir)

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 2
    assert counts.get(str(developed_dir), 0) == 1, (
        f"expected 1 listdir of {developed_dir}, got {counts.get(str(developed_dir), 0)}"
    )
    # Sanity: any directory we scanned, we scanned at most once.
    for path, n in counts.items():
        assert n <= 1, f"{path} was scanned {n} times; expected ≤1 after caching"


def test_export_reused_folder_id_does_not_inherit_stale_developed(tmp_path):
    """A freshly-added folder that happens to reuse a deleted folder's row id
    must not inherit the deleted folder's developed files.

    Regression: when the configured developed_dir was nested by folder_id,
    a SQLite row-id reuse (folders.id is INTEGER PRIMARY KEY, not
    AUTOINCREMENT) silently cross-wired the new folder's export onto
    stale pixels left on disk by the deleted folder. Nesting by a hash
    of the folder path instead makes distinct paths always resolve to
    distinct on-disk keys, so the stale files never match.
    """
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    dest = tmp_path / "export_out"
    developed = tmp_path / "darktable_out"
    developed.mkdir()

    # Step 1: add a folder, add a photo, lay down a developed file for it,
    # then delete the folder. The external developed file is intentionally
    # left on disk (delete_folder does not reach into darktable_output_dir),
    # mirroring the real-world scenario.
    src_old = tmp_path / "old_folder"
    src_old.mkdir()
    Image.new("RGB", (800, 600), color=(200, 0, 0)).save(
        str(src_old / "IMG_0001.jpg"), "JPEG", quality=95,
    )
    fid_old = workspace_folders.add_folder(db, str(src_old), name="Old")
    pid_old = photo_ingest.add_photo(db, folder_id=fid_old, filename="IMG_0001.jpg", extension=".jpg",
                           file_size=1, file_mtime=1.0)
    # Yellow stale file under the OLD folder's path key — must not bleed
    # into the new folder's export.
    stale_key = developed_folder_key(str(src_old))
    (developed / stale_key).mkdir()
    Image.new("RGB", (800, 600), color=(200, 200, 10)).save(
        str(developed / stale_key / "IMG_0001.jpg"), "JPEG", quality=95,
    )
    catalog_deletion.delete_folder(db, fid_old)
    _ = pid_old  # photo row is cascaded away with its folder

    # Step 2: add a NEW folder at a different path, with a photo that has
    # the same basename as the deleted one. The new folder should receive
    # a distinct on-disk key and never see the stale yellow file.
    src_new = tmp_path / "new_folder"
    src_new.mkdir()
    # Blue original so we can tell in the output whether we got the stale
    # yellow developed file (regression) or fell back to the fresh blue
    # original (correct behavior when no developed file exists yet).
    Image.new("RGB", (800, 600), color=(0, 0, 200)).save(
        str(src_new / "IMG_0001.jpg"), "JPEG", quality=95,
    )
    fid_new = workspace_folders.add_folder(db, str(src_new), name="New")
    pid_new = photo_ingest.add_photo(db, folder_id=fid_new, filename="IMG_0001.jpg", extension=".jpg",
                           file_size=1, file_mtime=2.0)

    # The path-based key for the new folder must differ from the stale key.
    new_key = developed_folder_key(str(src_new))
    assert new_key != stale_key

    export_photos(
        db=db,
        vireo_dir=str(vireo_dir),
        photo_ids=[pid_new],
        destination=str(dest),
        options={
            "naming_template": "{original}",
            "developed_dir": str(developed),
        },
    )

    r, g, b = _avg_rgb(os.path.join(str(dest), "IMG_0001.jpg"))
    # Blue-dominant = fell back to the fresh original, not the stale
    # yellow file left behind by the deleted folder.
    assert b > r and b > g, (
        f"expected blue-dominant from fresh original (not stale yellow "
        f"developed file), got rgb=({r},{g},{b})"
    )


def test_export_case_variant_developed_prefers_lowercase_extension(tmp_path):
    """When both bird1.jpg and bird1.JPG exist, export picks the lowercase one deterministically.

    Regression: the developed directory index previously used
    `setdefault` keyed on the lowercased extension, so whichever entry
    `os.listdir` returned first won. That made the exported pixels
    nondeterministic across filesystems and between runs. The index now
    breaks ties in favour of the canonical lowercase extension — which
    is what `darktable-cli` writes when `darktable_output_format` is
    left at its default — so the winner is stable.
    """
    if not _fs_is_case_sensitive(tmp_path):
        pytest.skip("filesystem is case-insensitive; scenario cannot occur here")

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "src"
    src.mkdir()
    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    dest = tmp_path / "export_out"

    Image.new("RGB", (800, 600), color=(200, 0, 0)).save(
        str(src / "bird1.jpg"), "JPEG", quality=95,
    )
    fid = workspace_folders.add_folder(db, str(src), name="Src")
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="bird1.jpg", extension=".jpg",
                        file_size=1, file_mtime=1.0)

    developed = src / "developed"
    developed.mkdir()
    # Two developed files for the same stem, differing only by extension
    # case. The lowercase .jpg file encodes green; the uppercase .JPG
    # file encodes yellow. A deterministic winner is the lowercase one.
    Image.new("RGB", (800, 600), color=(10, 200, 40)).save(
        str(developed / "bird1.jpg"), "JPEG", quality=95,
    )
    Image.new("RGB", (800, 600), color=(200, 200, 10)).save(
        str(developed / "bird1.JPG"), "JPEG", quality=95,
    )

    export_photos(
        db=db,
        vireo_dir=str(vireo_dir),
        photo_ids=[pid],
        destination=str(dest),
        options={"naming_template": "{original}"},
    )

    r, g, b = _avg_rgb(os.path.join(str(dest), "bird1.jpg"))
    assert g > r and g > b, (
        f"expected green-dominant (lowercase .jpg) developed output to win "
        f"the tie over yellow (.JPG), got rgb=({r},{g},{b})"
    )


def test_relocate_developed_dir_renames_subdir_on_path_change(tmp_path):
    """After a folder move, its developed subdir is rebased to the new path key."""
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/birds"
    new_path = "/srv/photos/archive/birds"

    old_key = developed_folder_key(old_path)
    new_key = developed_folder_key(new_path)
    assert old_key != new_key

    old_subdir = developed / old_key
    old_subdir.mkdir()
    (old_subdir / "IMG_0001.jpg").write_bytes(b"developed-bytes")

    assert relocate_developed_dir(str(developed), old_path, new_path) is True

    assert not old_subdir.exists()
    new_subdir = developed / new_key
    assert new_subdir.is_dir()
    assert (new_subdir / "IMG_0001.jpg").read_bytes() == b"developed-bytes"


def test_relocate_developed_dir_noop_when_nothing_to_move(tmp_path):
    """No-ops when developed_dir is unset, old subdir is absent, or paths match."""
    developed = tmp_path / "darktable_out"
    developed.mkdir()

    # No developed_dir configured.
    assert relocate_developed_dir("", "/a", "/b") is False
    # Old subdir missing.
    assert relocate_developed_dir(str(developed), "/missing", "/other") is False
    # Same path on both sides.
    assert relocate_developed_dir(str(developed), "/same", "/same") is False


def test_relocate_developed_dir_merges_empty_source_into_existing_target(tmp_path):
    """Empty source + existing target: merge succeeds, empty source is removed.

    With the merge semantics in place (relocation into an existing target
    is a merge, not a skip), an empty source directory is a no-op merge:
    there's nothing to move in, and the empty source is cleaned up so
    callers don't leak orphaned directories.
    """
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/a"
    new_path = "/srv/photos/b"

    (developed / developed_folder_key(old_path)).mkdir()
    (developed / developed_folder_key(new_path)).mkdir()

    assert relocate_developed_dir(str(developed), old_path, new_path) is True
    assert not (developed / developed_folder_key(old_path)).exists()
    assert (developed / developed_folder_key(new_path)).is_dir()


def test_relocate_developed_file_moves_matching_stem(tmp_path):
    """Per-photo relocation moves every extension whose stem matches the photo.

    Used by ``move_photos`` for date-organized moves where a single source
    folder's photos fan out to many destinations, so the whole-subdir
    rename that ``relocate_developed_dir`` does can't apply.
    """
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/card"
    new_path = "/srv/photos/archive/2026-07-12"
    old_key = developed_folder_key(old_path)
    new_key = developed_folder_key(new_path)
    (developed / old_key).mkdir()
    (developed / old_key / "IMG_0001.jpg").write_bytes(b"jpg")
    (developed / old_key / "IMG_0001.tiff").write_bytes(b"tiff")
    # A sibling photo's render stays behind — it isn't part of this move.
    (developed / old_key / "IMG_0002.jpg").write_bytes(b"sibling")

    moved = relocate_developed_file(
        str(developed), old_path, new_path, "IMG_0001",
    )
    assert moved == 2
    assert (developed / new_key / "IMG_0001.jpg").read_bytes() == b"jpg"
    assert (developed / new_key / "IMG_0001.tiff").read_bytes() == b"tiff"
    # Sibling stays under the old key; old subdir remains because it isn't
    # empty yet.
    assert (developed / old_key / "IMG_0002.jpg").read_bytes() == b"sibling"


def test_relocate_developed_file_removes_old_subdir_when_empty(tmp_path):
    """When the last matching file is moved, the old key's dir is cleaned up
    — matches ``relocate_developed_dir``'s post-rename semantics.
    """
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/card"
    new_path = "/srv/photos/archive/2026-07-12"
    old_key = developed_folder_key(old_path)
    (developed / old_key).mkdir()
    (developed / old_key / "only.jpg").write_bytes(b"only")

    assert relocate_developed_file(
        str(developed), old_path, new_path, "only",
    ) == 1
    assert not (developed / old_key).exists()


def test_relocate_developed_file_preserves_existing_target(tmp_path):
    """A collision at the destination is preserved — matches the photo-file
    collision policy in ``move_photos``.
    """
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/card"
    new_path = "/srv/photos/archive/2026-07-12"
    old_key = developed_folder_key(old_path)
    new_key = developed_folder_key(new_path)
    (developed / old_key).mkdir()
    (developed / new_key).mkdir()
    (developed / old_key / "IMG_0001.jpg").write_bytes(b"src")
    (developed / new_key / "IMG_0001.jpg").write_bytes(b"dst")

    moved = relocate_developed_file(
        str(developed), old_path, new_path, "IMG_0001",
    )
    assert moved == 0
    assert (developed / old_key / "IMG_0001.jpg").read_bytes() == b"src"
    assert (developed / new_key / "IMG_0001.jpg").read_bytes() == b"dst"


def test_relocate_developed_file_falls_back_across_filesystems(
    tmp_path, monkeypatch,
):
    """EXDEV falls back to copy+remove for mounted archive destinations."""
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/card"
    new_path = "/mnt/archive/2026-07-12"
    old_key = developed_folder_key(old_path)
    new_key = developed_folder_key(new_path)
    old_subdir = developed / old_key
    old_subdir.mkdir()
    source = old_subdir / "IMG_0001.jpg"
    source.write_bytes(b"developed")

    real_rename = os.rename

    def cross_device_rename(src, dst):
        if os.fspath(src) == str(source):
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        return real_rename(src, dst)

    monkeypatch.setattr(os, "rename", cross_device_rename)

    moved = relocate_developed_file(
        str(developed), old_path, new_path, "IMG_0001",
    )

    assert moved == 1
    assert not source.exists()
    assert (developed / new_key / "IMG_0001.jpg").read_bytes() == b"developed"


def test_relocate_developed_file_noop_without_configuration(tmp_path):
    """Missing developed_dir, missing stem, or identical paths is a no-op."""
    assert relocate_developed_file("", "/a", "/b", "stem") == 0
    assert relocate_developed_file(str(tmp_path), "", "/b", "stem") == 0
    assert relocate_developed_file(str(tmp_path), "/a", "/b", "") == 0
    assert relocate_developed_file(str(tmp_path), "/same", "/same", "stem") == 0


def test_move_folder_rebases_configured_developed_dir(tmp_path):
    """End-to-end: `move_folder` relocates the darktable output subdir to match the new path.

    Before this fix, a folder move updated `folders.path` in the DB
    without touching the external `darktable_output_dir` layout, so
    every previously-developed photo in the moved folder would silently
    fall back to RAW on export until re-developed.
    """
    from move import move_folder

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src_parent = tmp_path / "old_parent"
    src_parent.mkdir()
    src = src_parent / "birds"
    src.mkdir()
    # One photo in the source folder (contents don't matter for this test).
    (src / "IMG_0001.jpg").write_bytes(b"raw-bytes")

    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    (developed / old_key / "IMG_0001.jpg").write_bytes(b"developed-bytes")

    fid = workspace_folders.add_folder(db, str(src), name="birds")

    dest_parent = tmp_path / "new_parent"
    dest_parent.mkdir()

    result = move_folder(
        db=db,
        folder_id=fid,
        destination=str(dest_parent),
        developed_dir=str(developed),
    )

    assert not result["errors"], result["errors"]
    new_src = dest_parent / "birds"
    assert new_src.is_dir()

    new_key = developed_folder_key(str(new_src))
    assert old_key != new_key
    # Old key subdir gone; new key subdir carries the developed file.
    assert not (developed / old_key).exists()
    assert (developed / new_key / "IMG_0001.jpg").read_bytes() == b"developed-bytes"


def test_export_skips_smaller_developed_for_full_res(export_env):
    """Full-res export must not silently use a down-scaled developed file.

    Regression: export_photos preferred the developed file whenever one
    existed, but `/api/jobs/develop` lets users pass `--width`, which
    writes a smaller JPEG/TIFF. A subsequent full-resolution export
    (max_size unset) would silently ship that smaller file instead of
    decoding the full-resolution original, dropping resolution without
    warning.
    """
    env = export_env
    # Record the original's true dimensions so the size-aware guard can
    # detect that the developed file is smaller than the original. In
    # production this is populated by the scan job.
    env["db"].conn.execute(
        "UPDATE photos SET width = ?, height = ? WHERE id = ?",
        (800, 600, env["p1"]),
    )
    env["db"].conn.commit()

    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    # Smaller than the 800x600 original the fixture writes to disk.
    Image.new("RGB", (200, 150), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}"},
    )

    assert result["exported"] == 1
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as out:
        assert out.size == (800, 600), (
            f"full-res export should ship the 800x600 original, not the "
            f"200x150 developed file; got {out.size}"
        )


def test_export_skips_developed_when_max_size_exceeds_developed_dims(export_env):
    """Export with max_size larger than the developed file's long edge skips it.

    If the developed output can't satisfy the requested max_size, using
    it silently downscales the output below the user's requested cap.
    """
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    # Developed long-edge is 200; user asks for max_size=400.
    Image.new("RGB", (200, 150), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )

    result = export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 400},
    )

    assert result["exported"] == 1
    with Image.open(os.path.join(env["dest"], "bird1.jpg")) as out:
        # Original (800x600) resized to max=400 → 400x300.
        # Developed would have silently capped at 200x150.
        assert max(out.size) == 400, (
            f"expected 400 long edge (from 800x600 original), got {out.size}"
        )


def test_export_uses_developed_when_max_size_fits(export_env):
    """Resize exports still use developed when it can satisfy max_size.

    Guardrail for the primary feature: resize workflows with max_size
    <= developed's long edge must ship the perfected rendering.
    """
    env = export_env
    developed_dir = env["src"] / "developed"
    developed_dir.mkdir()
    Image.new("RGB", (600, 450), color=(10, 200, 40)).save(
        str(developed_dir / "bird1.jpg"), "JPEG", quality=95,
    )

    export_photos(
        db=env["db"],
        vireo_dir=env["vireo_dir"],
        photo_ids=[env["p1"]],
        destination=env["dest"],
        options={"naming_template": "{original}", "max_size": 300},
    )

    r, g, b = _avg_rgb(os.path.join(env["dest"], "bird1.jpg"))
    assert g > r and g > b, (
        f"expected green-dominant (developed used for fitting resize), "
        f"got rgb=({r},{g},{b})"
    )


def test_relocate_developed_dir_merges_into_existing_target(tmp_path):
    """When target exists, merge source files in; don't strand them at old key.

    Regression: relocate_developed_dir used to bail out when the target
    subdir existed, but `db.folders.merge_into_existing` (hit by
    /api/folders/<id>/relocate when the new path is already tracked)
    reassigns source photos to the target folder — their developed files
    belong under the target's key after the merge. The previous behaviour
    left them stranded under the old key, so export silently fell back
    to RAW for every merged photo.
    """
    developed = tmp_path / "darktable_out"
    developed.mkdir()
    old_path = "/srv/photos/source"
    new_path = "/srv/photos/target"

    old_key = developed_folder_key(old_path)
    new_key = developed_folder_key(new_path)

    old_subdir = developed / old_key
    new_subdir = developed / new_key
    old_subdir.mkdir()
    new_subdir.mkdir()

    # Source-only file (must move into target).
    (old_subdir / "unique_src.jpg").write_bytes(b"src-only")
    # Collision: target-side wins (matches merge semantics where target
    # folder's photos are authoritative on filename collisions).
    (old_subdir / "collision.jpg").write_bytes(b"src-version")
    (new_subdir / "collision.jpg").write_bytes(b"target-wins")
    # Target-only file (must stay untouched).
    (new_subdir / "unique_tgt.jpg").write_bytes(b"tgt-only")

    assert relocate_developed_dir(str(developed), old_path, new_path) is True

    assert not old_subdir.exists(), "source subdir must be removed after merge"
    assert (new_subdir / "unique_src.jpg").read_bytes() == b"src-only"
    assert (new_subdir / "unique_tgt.jpg").read_bytes() == b"tgt-only"
    # Collision: target's version must survive.
    assert (new_subdir / "collision.jpg").read_bytes() == b"target-wins"


def test_move_folder_descendant_query_ignores_like_wildcard_matches(tmp_path, monkeypatch):
    """LIKE wildcards in dest_path must not drag unrelated folders into the rebase.

    Regression: `move_folder`'s descendant query used `WHERE path LIKE ?`
    with `dest_path + "/%"`. SQL LIKE treats `_` and `%` inside `dest_path`
    as wildcards (valid characters on POSIX paths), so unrelated folders
    whose paths happen to match the wildcard pattern were returned and
    fed into `relocate_developed_dir` with a bogus computed old_path.
    """
    import export
    from db import Database
    from move import move_folder

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src_parent = tmp_path / "src"
    src_parent.mkdir()
    src = src_parent / "birds"
    src.mkdir()
    (src / "IMG_0001.jpg").write_bytes(b"raw")
    fid = workspace_folders.add_folder(db, str(src), name="birds")

    # Destination dir whose name contains `_`: SQL LIKE treats `_` as any
    # single char. Final moved path becomes `<tmp>/d_st/birds`.
    dest_parent = tmp_path / "d_st"
    dest_parent.mkdir()

    # Unrelated folder whose path matches the buggy LIKE pattern
    # `<tmp>/d_st/birds/%` because `_` matches the literal `X`. The folder
    # is NOT a descendant of the moved folder and must be left alone.
    unrelated_parent = tmp_path / "dXst" / "birds"
    unrelated_parent.mkdir(parents=True)
    unrelated = unrelated_parent / "fake"
    unrelated.mkdir()
    workspace_folders.add_folder(db, str(unrelated), name="fake")

    developed = tmp_path / "darktable_out"
    developed.mkdir()

    calls = []
    real_fn = export.relocate_developed_dir

    def spy(devdir, old, new):
        calls.append((old, new))
        return real_fn(devdir, old, new)

    monkeypatch.setattr(export, "relocate_developed_dir", spy)

    result = move_folder(
        db=db,
        folder_id=fid,
        destination=str(dest_parent),
        developed_dir=str(developed),
    )
    assert not result["errors"], result["errors"]

    # Only the parent rebase should have fired; no call should reference
    # the unrelated path on either side.
    unrelated_str = str(unrelated)
    touched = {old for old, _ in calls} | {new for _, new in calls}
    assert unrelated_str not in touched, (
        f"relocate_developed_dir was called against the unrelated folder; "
        f"calls={calls}"
    )


def test_cancelled_export_discards_derivatives_awaiting_metadata(export_env, monkeypatch):
    import export as export_module

    env = export_env
    cancelled = False

    def progress(*_args):
        nonlocal cancelled
        cancelled = True

    def unexpected_start(*_args, **_kwargs):
        pytest.fail("cancelled export started ExifTool")

    monkeypatch.setattr(export_module.subprocess, "Popen", unexpected_start)
    result = export_photos(
        db=env["db"], vireo_dir=env["vireo_dir"], photo_ids=[env["p1"], env["p2"]],
        destination=env["dest"], options={"metadata_fields": ["capture_date"], "collect_files": True},
        progress_cb=progress, cancel_check=lambda: cancelled,
    )
    assert result["exported"] == 0
    assert result["files"] == []
    assert not list(Path(env["dest"]).glob("*.jpg"))
    assert result["metadata"]["categories"]["capture_date"] == {
        "requested": 2, "written": 0, "unavailable": 0,
        "failed": 1, "not_attempted": 1,
    }


@pytest.mark.parametrize("cancel", [False, True])
def test_export_metadata_subprocess_can_be_cancelled(tmp_path, monkeypatch, cancel):
    import export as export_module
    import metadata

    ready = tmp_path / "ready"
    output = tmp_path / "bird.jpg"
    output.write_bytes(b"rendered")
    script = (
        "import pathlib, sys, time; sys.stdin.read(); "
        f"pathlib.Path({str(ready)!r}).write_text('ready'); "
        + ("time.sleep(30)" if cancel else "print('VIREO_METADATA_STATUS_1_0')")
    )
    monkeypatch.setattr(metadata, "find_exiftool", lambda: "test-exiftool")
    monkeypatch.setattr(metadata, "_exiftool_command", lambda _: [sys.executable, "-c", script])
    started = time.monotonic()
    count, errors, successes = export_module._write_export_metadata_batch(
        [(str(output), output.name, ["-XMP-dc:Subject=Bird"])],
        cancel_check=lambda: cancel and ready.exists(),
    )
    assert ready.exists()
    assert time.monotonic() - started < 10
    assert count == (0 if cancel else 1)
    assert bool(errors) == cancel
    assert successes == ([] if cancel else [str(output)])
    assert output.exists() != cancel


def test_export_keeps_metadata_subprocess_polling_cancel_only(export_env, monkeypatch):
    """A pause request cannot park the parent while ExifTool still writes."""
    import export as export_module

    env = export_env
    metadata_running = False
    polls = []

    def photo_checkpoint():
        assert not metadata_running, "reported paused with metadata still active"
        return False

    def cancel_only():
        polls.append("cancel")
        return False

    def write_metadata(jobs, cancel_check=None):
        nonlocal metadata_running
        metadata_running = True
        # Simulate the active subprocess's repeated cancellation polls.
        assert cancel_check() is False
        assert cancel_check() is False
        metadata_running = False
        return len(jobs), [], [out_path for out_path, _f, _a in jobs]

    monkeypatch.setattr(export_module, "_write_export_metadata_batch", write_metadata)
    result = export_photos(
        db=env["db"], vireo_dir=env["vireo_dir"], photo_ids=[env["p1"]],
        destination=env["dest"], options={"metadata_fields": ["capture_date"]},
        cancel_check=photo_checkpoint, cancel_only_check=cancel_only,
    )
    assert result["exported"] == 1
    assert polls == ["cancel", "cancel"]


def test_export_applies_point_curves_and_sampled_color(export_env):
    env = export_env
    Image.new('RGB', (80, 60), (180, 40, 40)).save(env['src'] / 'bird1.jpg', quality=100)
    env['db'].set_photo_edit_recipe(env['p1'], {'adjustments': {
        'point_curves': {'red': [[0, 0], [100, 75]]},
        'point_color': [{'sample': [0, 55, 35], 'hue_range': 60, 'hue': 120}],
    }})
    env['db'].commit()
    result = export_photos(db=env['db'], vireo_dir=env['vireo_dir'],
                           photo_ids=[env['p1']], destination=env['dest'],
                           options={'naming_template': '{original}'})
    assert result['exported'] == 1
    assert result['errors'] == []
    with Image.open(os.path.join(env['dest'], 'bird1.jpg')) as rendered:
        r, g, b = rendered.getpixel((40, 30))
        assert g > r + 30 and g > b + 30, (r, g, b)
        assert g < 160, 'the red-channel curve must reduce brightness before the hue shift'


def test_export_reports_collision_created_after_preflight(export_env):
    from job_summaries import describe_result
    env = export_env
    assert not preview_export_renames(env["db"], [env["p1"]], env["dest"],
                                     {"naming_template": "{original}"})
    occupied = Path(env["dest"]) / "bird1.jpg"
    occupied.parent.mkdir(parents=True, exist_ok=True)
    occupied.write_bytes(b"another process owns this file")
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"],
                           {"naming_template": "{original}"})
    assert occupied.read_bytes() == b"another process owns this file"
    assert result["renamed"] == 1
    assert result["renames"] == [{"requested_name": "bird1.jpg", "export_name": "bird1_2.jpg"}]
    visible = describe_result("export", result)
    assert "1 file renamed to avoid overwriting" in visible["summary"]
    assert "bird1.jpg → bird1_2.jpg" in visible["details"]


@pytest.mark.parametrize("reason", ["metadata failed", "export cancelled"])
def test_export_does_not_report_renames_for_failed_metadata(export_env, monkeypatch, reason):
    env = export_env
    occupied = Path(env["dest"]) / "bird1.jpg"
    occupied.parent.mkdir(parents=True, exist_ok=True)
    occupied.write_bytes(b"existing")
    monkeypatch.setattr(export_mod, "_write_export_metadata_batch",
                        lambda jobs, **_: export_mod._fail_export_metadata_jobs(jobs, reason))
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"],
                           {"naming_template": "{original}", "metadata_fields": ["species", "capture_date", "capture_time"],
                            "collect_files": True})
    assert result["exported"] == 0
    assert result["errors"]
    assert result["renamed"] == 0
    assert result["renames"] == []
    assert result["metadata_summary"] == {}
    assert result["metadata_details"] == []
    assert not (occupied.parent / "bird1_2.jpg").exists()
    assert occupied.read_bytes() == b"existing"


def test_export_does_not_report_renames_when_failed_cleanup_leaves_file(export_env, monkeypatch):
    """A failed-metadata output whose cleanup unlink was swallowed (e.g.
    Windows file lock) must still be excluded from reported renames so
    the summary never reads '0 photos exported, 1 file renamed'."""
    env = export_env
    occupied = Path(env["dest"]) / "bird1.jpg"
    occupied.parent.mkdir(parents=True, exist_ok=True)
    occupied.write_bytes(b"existing")

    def failing_batch(jobs, cancel_check=None):
        # Metadata failed, but every unlink was swallowed, so the renamed
        # output still exists on disk when export_photos builds the summary.
        return 0, [f"{f}: metadata failed" for _p, f, _a in jobs], []

    monkeypatch.setattr(export_mod, "_write_export_metadata_batch", failing_batch)
    result = export_photos(env["db"], env["vireo_dir"], [env["p1"]], env["dest"],
                           {"naming_template": "{original}", "metadata_fields": ["species"]})
    assert result["exported"] == 0
    assert result["errors"]
    assert result["renamed"] == 0
    assert result["renames"] == []
    assert (occupied.parent / "bird1_2.jpg").exists()
    assert occupied.read_bytes() == b"existing"


def test_metadata_free_export_reports_explicit_empty_selection(export_env, monkeypatch):
    monkeypatch.setattr(export_mod, '_write_export_metadata_batch',
                        lambda *a, **k: pytest.fail('metadata-free export must not write metadata'))
    env = export_env
    result = export_photos(env['db'], env['vireo_dir'], [env['p1']], env['dest'],
                           {'metadata_fields': []})
    assert result['exported'] == 1
    assert result['metadata'] == {
        'requested_fields': [], 'metadata_free': True, 'categories': {},
        'description': 'None selected — metadata-free export',
    }


def test_selected_unavailable_metadata_is_not_reported_as_written(export_env, monkeypatch):
    monkeypatch.setattr(export_mod, '_write_export_metadata_batch',
                        lambda *a, **k: pytest.fail('no source metadata to write'))
    env = export_env
    result = export_photos(env['db'], env['vireo_dir'], [env['p2']], env['dest'],
                           {'metadata_fields': ['species', 'location', 'camera']})
    assert result['exported'] == 1
    assert not result['metadata']['metadata_free']
    for counts in result['metadata']['categories'].values():
        assert counts == {'requested': 1, 'written': 0, 'unavailable': 1,
                          'failed': 0, 'not_attempted': 0}


def test_metadata_report_tracks_partial_batch_write_failure(export_env, monkeypatch):
    def partial_write(jobs, **kwargs):
        failed_path, failed_name, _ = jobs[1]
        os.unlink(failed_path)
        return 1, [f'{failed_name}: metadata write failed'], [jobs[0][0]]
    monkeypatch.setattr(export_mod, '_write_export_metadata_batch', partial_write)
    env = export_env
    result = export_photos(env['db'], env['vireo_dir'], [env['p1'], env['p2']], env['dest'],
                           {'metadata_fields': ['capture_date', 'species', 'location']})
    assert result['exported'] == 1
    assert len(result['errors']) == 1
    assert result['metadata']['categories'] == {
        'capture_date': {'requested': 2, 'written': 1, 'unavailable': 0,
                         'failed': 1, 'not_attempted': 0},
        'species': {'requested': 2, 'written': 1, 'unavailable': 1,
                    'failed': 0, 'not_attempted': 0},
        'location': {'requested': 2, 'written': 0, 'unavailable': 2,
                     'failed': 0, 'not_attempted': 0},
    }


def test_metadata_report_does_not_count_render_failure_as_write_failure(export_env, monkeypatch):
    def fail_render(*args, **kwargs):
        raise OSError('render failed')
    monkeypatch.setattr(export_mod, 'load_export_image', fail_render)
    env = export_env
    result = export_photos(env['db'], env['vireo_dir'], [env['p1']], env['dest'],
                           {'metadata_fields': ['capture_date']})
    assert result['exported'] == 0
    assert result['metadata']['categories']['capture_date'] == {
        'requested': 1, 'written': 0, 'unavailable': 0, 'failed': 0, 'not_attempted': 1,
    }


@pytest.mark.parametrize(('fields', 'timestamp', 'available'), [
    (['capture_date', 'capture_time'], '2024-06-15T14:30:22', {'capture_date', 'capture_time'}),
    (['capture_date', 'capture_time'], '2024-06-15T14:30:22-07:00', {'capture_date', 'capture_time'}),
    (['capture_time'], '2024-06-15T14:30:22', set()),
    (['capture_time'], '2024-06-15T14:30:22-07:00', {'capture_time'}),
    (['capture_date', 'capture_time'], None, set()),
    (['species', 'capture_time'], '2024-06-15T14:30:22', {'species'}),
])
def test_metadata_availability_uses_combined_assignments(fields, timestamp, available):
    report = export_mod._ExportMetadataReport(fields, 1)
    provenance = {}
    report.prepare('output.jpg', {'timestamp': timestamp}, ['Hawk'], {}, None,
                   report=provenance)
    report.finish('output.jpg', True)
    for field, counts in report.summary['categories'].items():
        assert counts == {
            'requested': 1, 'written': int(field in available),
            'unavailable': int(field not in available), 'failed': 0, 'not_attempted': 0,
        }
    if 'capture_time' in fields and timestamp and timestamp.endswith('-07:00'):
        assert provenance['capture_offset'] == 'catalog'


def test_combined_capture_time_without_offset_is_reported_written(export_env):
    from metadata import exiftool_available, extract_metadata
    if not exiftool_available():
        pytest.skip('ExifTool is not available')
    env = export_env
    result = export_photos(env['db'], env['vireo_dir'], [env['p1']], env['dest'],
                           {'metadata_fields': ['capture_date', 'capture_time']})
    assert result['exported'] == 1
    assert result['errors'] == []
    for field in ('capture_date', 'capture_time'):
        assert result['metadata']['categories'][field] == {
            'requested': 1, 'written': 1, 'unavailable': 0, 'failed': 0, 'not_attempted': 0,
        }
    output = os.path.join(env['dest'], 'bird1.jpg')
    metadata = extract_metadata([output])[output]
    assert metadata['EXIF']['DateTimeOriginal'] == '2024:06:15 14:30:22'
    assert 'TimeCreated' not in metadata.get('IPTC', {})



def test_offline_export_uses_folder_scoped_developed_image(export_env, monkeypatch):
    env = export_env
    db = env["db"]
    configured = env["tmp_path"] / "developed"
    developed = configured / developed_folder_key(str(env["src"]))
    developed.mkdir(parents=True)
    Image.new("RGB", (800, 600), "green").save(developed / "bird1.jpg")
    (env["src"] / "bird1.jpg").unlink()
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (env["fid"],))
    db.commit()
    monkeypatch.chdir(env["tmp_path"])
    Image.new("RGB", (40, 30), "blue").save("bird1.jpg")
    destination = Path(env["dest"])
    (destination / "src").mkdir(parents=True)
    (destination / "src" / "bird1.jpg").write_bytes(b"existing output")
    options = {"developed_dir": str(configured), "naming_template": "{folder}/{original}"}

    preview = export_mod.preview_export(db, [env["p1"]], env["dest"], options)
    assert preview["renames"] == [{
        "photo_id": env["p1"], "requested_name": "bird1.jpg",
        "export_name": "bird1_2.jpg", "destination": str(destination / "src"),
    }]
    result = export_photos(db, env["vireo_dir"], [env["p1"]], env["dest"], options)
    assert result["exported"] == 1
    assert result["errors"] == []
    output = destination / "src" / "bird1_2.jpg"
    with Image.open(output) as rendered:
        assert rendered.size == (800, 600)
        r, g, b = rendered.getpixel((0, 0))
        assert g > r and g > b
    assert (destination / "src" / "bird1.jpg").read_bytes() == b"existing output"


def test_offline_export_never_uses_same_named_working_directory_file(export_env, monkeypatch):
    env = export_env
    db = env["db"]
    (env["src"] / "bird1.jpg").unlink()
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (env["fid"],))
    db.commit()
    monkeypatch.chdir(env["tmp_path"])
    Image.new("RGB", (40, 30), "blue").save("bird1.jpg")

    preview = export_mod.preview_export(db, [env["p1"]], env["dest"])
    assert preview["renames"] == preview["destination_folders"] == preview["files"] == []
    assert preview["skipped"] == [{"photo_id": env["p1"], "reason": "no readable original or working copy"}]
    result = export_photos(db, env["vireo_dir"], [env["p1"]], env["dest"])
    assert result["exported"] == 0
    assert result["errors"] == ["bird1.jpg: source file missing"]
    assert not (Path(env["dest"]) / "bird1.jpg").exists()


def test_export_renderer_rejects_unknown_source_folder(export_env, monkeypatch):
    env = export_env
    monkeypatch.chdir(env["src"])
    photo = env["db"].photos.get_by_ids([env["p1"]])[env["p1"]]
    with pytest.raises(FileNotFoundError, match="source file missing"):
        export_mod.load_export_image(photo, env["vireo_dir"], {})


@pytest.mark.parametrize("original", ["camera", "gpx", "pin"])
def test_export_uses_reviewed_gps(export_env, original):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    env = export_env
    db, pid = env["db"], env["p1"]
    if original != "camera":
        place = db.get_or_create_text_location("Lagoon")
        db.conn.execute("UPDATE keywords SET latitude=44, longitude=-117 WHERE id=?", (place,))
        db.set_photo_location(pid, place)
        db.audit.apply_gps_review([pid], f"{original}:test", latitude=44.02, longitude=-117.03)
    else:
        db.conn.execute("UPDATE photos SET latitude=44, longitude=-117 WHERE id=?", (pid,))
        db.audit.apply_gps_review([pid], "test evidence", latitude=44.02, longitude=-117.03)
    db.commit()
    result = export_photos(db, env["vireo_dir"], [pid], env["dest"], options={
        "collect_files": True, "metadata_fields": ["location"],
    })
    assert result["errors"] == []
    path, = result["files"]
    metadata = extract_metadata([path])[path]
    assert metadata["Composite"]["GPSPosition"] == "44.02 -117.03"
    if original != "camera":
        assert metadata["XMP"]["Location"] == metadata["IPTC"]["Sub-location"] == "Lagoon"
    assert result["metadata_summary"]["location_coordinates"] == {"catalog_reviewed_gps": 1}
