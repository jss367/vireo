"""A scan given ``remote_files`` catalogs NAS files without touching their paths.

The rows it writes must equal what an ordinary scan of the same files
writes, because a later scan through the share compares against them.
"""

import json
import os
import shutil
from datetime import datetime
from pathlib import Path

import pytest
from db import Database
from metadata import find_exiftool
from PIL import Image
from scanner import ScanOptions, scan
from scanner.file_source import FileSource, RemoteFile, current_source, using_source
from scanner.hashing import compute_file_hash

_COLUMNS = ("file_size", "file_mtime", "file_hash", "timestamp", "width", "height",
            "phash", "xmp_mtime")


def _make_files(folder: Path) -> list[str]:
    folder.mkdir(parents=True)
    names = []
    for i, color in enumerate(("red", "green", "blue")):
        name = f"DSC_{i:04d}.jpg"
        img = Image.new("RGB", (24 + i, 16), color)
        exif = Image.Exif()
        exif[0x0132] = f"2026:12:06 10:0{i}:00"
        img.save(folder / name, exif=exif)
        ts = datetime(2026, 12, 6, 10, i, 0).timestamp()
        os.utime(folder / name, ns=(int(ts * 1e9) + 123_456_789, int(ts * 1e9) + 123_456_789))
        names.append(name)
    (folder / "DSC_0000.xmp").write_text(
        '<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">'
        '<rdf:Description xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:subject><rdf:Bag>'
        "<rdf:li>Toucan</rdf:li></rdf:Bag></dc:subject></rdf:Description></rdf:RDF></x:xmpmeta>")
    return names


def _rows(db: Database) -> dict[str, dict]:
    rows = db.conn.execute(
        f"SELECT p.filename, {', '.join('p.' + c for c in _COLUMNS)}, p.exif_data "
        "FROM photos p").fetchall()
    out = {}
    for r in rows:
        exif = json.loads(r["exif_data"] or "{}")
        file_group = exif.get("File", {})
        for volatile in ("FileAccessDate", "FileInodeChangeDate", "FilePermissions", "Directory"):
            file_group.pop(volatile, None)
        out[r["filename"]] = {**{c: r[c] for c in _COLUMNS}, "exif": exif}
    kw = db.conn.execute(
        "SELECT p.filename, k.name FROM photo_keywords pk JOIN photos p ON p.id = pk.photo_id "
        "JOIN keywords k ON k.id = pk.keyword_id").fetchall()
    for r in kw:
        out[r["filename"]].setdefault("keywords", []).append(r["name"])
    return out


@pytest.fixture
def nas_and_card(tmp_path):
    nas = tmp_path / "nas" / "2026-12-06"
    names = _make_files(nas)
    card = tmp_path / "card"
    card.mkdir()
    for n in names:
        shutil.copy2(nas / n, card / n)
    return nas, card, names


def test_remote_scan_matches_an_ordinary_scan(tmp_path, nas_and_card, monkeypatch):
    nas, card, names = nas_and_card
    db_a = Database(str(tmp_path / "a.db"))
    scan(str(nas.parent), db_a, options=ScanOptions(
        restrict_dirs=[str(nas)], restrict_files=[str(nas / n) for n in names]))

    # The catalog path is under a mount that does not exist at all, so any
    # touch of it fails loudly instead of quietly reading the NAS copy.
    mount = tmp_path / "Volumes" / "Photography"
    folder = mount / "2026-12-06"
    sidecar_copy = tmp_path / "fetched.xmp"
    shutil.copy2(nas / "DSC_0000.xmp", sidecar_copy)
    remote = {}
    for n in names:
        st = os.stat(nas / n)
        remote[str(folder / n)] = RemoteFile(
            size=st.st_size, mtime_ns=st.st_mtime_ns, sha256=compute_file_hash(nas / n),
            content_path=str(card / n),
            sidecar_path=str(sidecar_copy) if n == "DSC_0000.jpg" else None,
            sidecar_mtime_ns=os.stat(nas / "DSC_0000.xmp").st_mtime_ns if n == "DSC_0000.jpg" else None,
        )
    touched = _trap_paths_under(monkeypatch, str(mount))
    db_b = Database(str(tmp_path / "b.db"))
    scan(str(mount), db_b, options=ScanOptions(
        restrict_dirs=[str(folder)], restrict_files=list(remote),
        discovered_files=list(remote), remote_files=remote))

    assert touched == []
    rows_a = _rows(db_a)
    assert rows_a["DSC_0000.jpg"]["keywords"] == ["Toucan"]
    assert _rows(db_b) == rows_a
    folders = {r["path"] for r in db_b.conn.execute("SELECT path FROM folders")}
    assert str(folder) in folders
    if find_exiftool() is not None:
        # Only ExifTool reports the ``File`` group the remote scan rewrites
        # from the card copy to the catalog path.
        assert rows_a["DSC_0001.jpg"]["exif"]["File"]["FileModifyDate"]
        exif_b = db_b.conn.execute("SELECT exif_data FROM photos WHERE filename='DSC_0001.jpg'").fetchone()[0]
        assert '"FileName": "DSC_0001.jpg"' in exif_b
        assert str(folder) in exif_b


def test_remote_scan_rewrites_the_exiftool_file_group(tmp_path, nas_and_card):
    """Without ExifTool on the runner the comparison above cannot see the
    ``File`` group; check the rewrite of ExifTool's results directly."""
    nas, card, names = nas_and_card
    folder = tmp_path / "Volumes" / "Photography" / "2026-12-06"
    n = names[1]
    st = os.stat(nas / n)
    entry = RemoteFile(size=st.st_size, mtime_ns=st.st_mtime_ns, sha256=None,
                       content_path=str(card / n))
    src = FileSource({str(folder / n): entry})
    out = src.catalog_metadata(
        [folder / n], {str(card / n): {"File": {"FileName": n, "Directory": str(card)}}})
    assert out[str(folder / n)]["File"]["FileName"] == n
    assert out[str(folder / n)]["File"]["Directory"] == str(folder)


def test_changed_local_copy_is_not_cataloged(tmp_path, nas_and_card):
    nas, card, names = nas_and_card
    mount = tmp_path / "mount"
    folder = mount / "d"
    Image.new("RGB", (8, 8), "white").save(card / names[1])
    remote = {
        str(folder / n): RemoteFile(
            size=os.stat(nas / n).st_size, mtime_ns=os.stat(nas / n).st_mtime_ns,
            sha256=compute_file_hash(nas / n), content_path=str(card / n))
        for n in names
    }
    db = Database(str(tmp_path / "c.db"))
    counts = scan(str(mount), db, options=ScanOptions(
        restrict_dirs=[str(folder)], restrict_files=list(remote),
        discovered_files=list(remote), remote_files=remote))
    assert set(_rows(db)) == {names[0], names[2]}
    assert counts["vanished"] == 1


def test_source_is_local_outside_a_remote_scan(tmp_path):
    assert not current_source().remote
    entry = RemoteFile(size=1, mtime_ns=5, sha256=None, content_path="/x")
    with using_source(FileSource({str(tmp_path / "a.jpg"): entry})) as src:
        assert current_source() is src
        assert src.covers(tmp_path)
        assert src.covers(str(tmp_path / "a.jpg"))
        assert not src.covers(str(tmp_path / "b.jpg"))
    assert not current_source().remote


def _trap_paths_under(monkeypatch, root: str) -> list[str]:
    """Record every stat, open or listing of a path under ``root``."""
    touched: list[str] = []

    def wrap(mod, name):
        real = getattr(mod, name)

        def trapped(path, *a, **kw):
            p = os.fspath(path) if isinstance(path, (str, os.PathLike)) else ""
            if isinstance(p, str) and p.startswith(root):
                touched.append(f"{name}:{p}")
            return real(path, *a, **kw)
        monkeypatch.setattr(mod, name, trapped)

    for name in ("stat", "lstat", "listdir", "scandir"):
        wrap(os, name)
    import builtins
    wrap(builtins, "open")
    return touched
