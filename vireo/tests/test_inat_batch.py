"""Local iNaturalist staging and review, without an account or network access."""

import json
import sys
from io import StringIO
from pathlib import Path

import pytest
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import inat_batch


def photo(tmp_path, name, scientific, shade=100):
    path = tmp_path / f"{name}.jpg"
    exif = Image.Exif()
    exif[36867] = "2026:12:27 09:34:09"
    Image.new("RGB", (8, 8), (shade, 0, 0)).save(path, exif=exif)
    return {"source": str(path), "common": name, "scientific": scientific}


def test_staging_keeps_metadata_and_audits_observed_species_in_any_order(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(inat_batch.tempfile, "tempdir", str(tmp_path))
    rows = [
        photo(tmp_path, "Red-winged Blackbird", "Agelaius phoeniceus"),
        photo(tmp_path, "Red-breasted Nuthatch", "Sitta canadensis"),
        photo(tmp_path, "White-breasted Nuthatch", "Sitta carolinensis"),
    ]
    originals = [Path(row["source"]).read_bytes() for row in rows]
    monkeypatch.setattr(sys, "argv", ["inat_batch", "stage"])
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(rows)))
    assert inat_batch.main() == 0
    folder = Path(capsys.readouterr().out.strip())
    manifest = folder / "manifest.json"
    entries = json.loads(manifest.read_text())
    assert len(entries) == 3
    for row, original in zip(rows, originals, strict=True):
        assert (folder / "photos" / f"{row['scientific']}.jpg").read_bytes() == original
        assert Path(row["source"]).read_bytes() == original

    cards = [{"filename": entry["filename"], "species": wrong} for entry, wrong in zip(
        entries, ["Common Blackbird", "Eurasian Nuthatch", "Eurasian Nuthatch"], strict=True,
    )]
    monkeypatch.setattr(sys, "argv", ["inat_batch", "audit", str(manifest)])
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(cards)))
    assert inat_batch.main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["verified"] == 0
    assert [issue["expected"] for issue in result["issues"]] == [row["scientific"] for row in rows]
    for i, card in enumerate(cards):
        card["species"] = rows[i]["common" if i else "scientific"]
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(cards[::-1])))
    assert inat_batch.main() == 0
    assert json.loads(capsys.readouterr().out) == {"expected": 3, "verified": 3, "issues": []}


def test_distinct_views_have_distinct_names_and_exact_ids(tmp_path):
    batch = inat_batch.UploadBatch(str(tmp_path))
    for index in range(2):
        row = photo(tmp_path, f"Cardinal {index}", "Cardinalis cardinalis", 50 + index * 100)
        batch.add(Path(row["source"]), dict(row, taxon_id=9083), photo_id=index + 1)
    expected = json.loads(batch.finish().read_text())
    assert [entry["filename"] for entry in expected] == ["Cardinalis cardinalis.jpg", "Cardinalis cardinalis 002.jpg"]
    assert all("source" not in entry for entry in expected)
    cards = [{"filename": entry["filename"], "species": "Cardinalis cardinalis", "taxon_id": 9083}
             for entry in expected]
    assert inat_batch.audit(expected, cards)["verified"] == 2
    for incorrect in [dict(cards[0], species=""), dict(cards[0], taxon_id=123)]:
        assert inat_batch.audit(expected, [incorrect, cards[1]])["verified"] == 1
    result = inat_batch.audit(expected, [cards[0], cards[0], {"filename": "extra.jpg"}])
    assert result["verified"] == 0
    assert result["issues"] == [{"filename": cards[0]["filename"], "occurrences": 2},
                                {"filename": cards[1]["filename"], "occurrences": 0},
                                {"unexpected": "extra.jpg"}]


@pytest.mark.parametrize("change", [
    {}, {"scientific": "../outside"}, {"taxon_id": True}, {"common": ""}, {"source": "missing.jpg"},
])
def test_invalid_or_duplicate_input_leaves_no_partial_batch(tmp_path, monkeypatch, change):
    monkeypatch.setattr(inat_batch.tempfile, "tempdir", str(tmp_path))
    row = photo(tmp_path, "Mallard", "Anas platyrhynchos")
    with pytest.raises((ValueError, OSError)):
        inat_batch.stage([row, {**row, **change}])
    assert list(tmp_path.iterdir()) == [Path(row["source"])]


def test_failed_copy_verification_keeps_source_and_cleans_destination(tmp_path, monkeypatch):
    batch = inat_batch.UploadBatch(str(tmp_path))
    row = photo(tmp_path, "Mallard", "Anas platyrhynchos")
    src = Path(row["source"])
    original = src.read_bytes()
    monkeypatch.setattr(inat_batch.shutil, "copyfileobj", lambda _src, out: out.write(b"partial"))
    with pytest.raises(ValueError, match="verification failed"):
        batch.add(src, row)
    assert src.read_bytes() == original
    assert not list(batch.photos.iterdir())
    assert not batch.entries
