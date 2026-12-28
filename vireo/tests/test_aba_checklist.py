"""ABA rarity codes: reading the checklist, matching species, and the Life List checklist."""

import csv
import io
import json
import os
import zipfile
from types import SimpleNamespace

import aba_checklist
import file_replace
import pytest

# A few rows in the layout of the ABA's CSV: a notice with the version, family
# headings, species rows (English name, French name, scientific name, banding
# code, ABA code), and a provisional list whose rows carry no code.
ROWS = [
    ["", "Version 9.99 - 01/2030 - 8 species - The ABA Checklist is a test fixture here", "", "", "", ""],
    ["", "", "", "", "", ""],
    ["Ducks, Geese, and Swans (Anatidae)", "", "", "", "", ""],
    ["", "Snow Goose", "Nom français", "Anser caerulescens", "SNGO", "1"],
    ["", "Graylag Goose", "Nom français", "Anser anser", "GRGO", "5"],
    ["", "Labrador Duck (extinct, 1858)", "Nom français", "Camptorhynchus labradorius", "LABD", "6"],
    ["Sandpipers (Scolopacidae)", "", "", "", "", ""],
    ["", "Hudsonian Whimbrel", "Nom français", "Numenius hudsonicus (phaeopus)", "WHIM", "1"],
    ["", "Eurasian Whimbrel (Whimbrel)", "Nom français", "Numenius phaeopus", "EUWH", "4"],
    ["", "Purple Gallinule", "Nom français", "Porphyrio martinica (martinicus)", "PUGA", "1"],
    ["", "Winter Wren", "Nom français", "Troglodytes hiemalis", "WIWR", "1"],
    ["", "Rustic Bunting", "Nom français", "Emberiza rustica", "RUBU", "3"],
    ["Provisional List", "", "", "", "", ""],
    ["", "Hooded Crow", "", "Corvus cornix", "", ""],
    ["", "* Accepted outright by eBird", "", "", "", ""],
]


def checklist_csv(rows=ROWS):
    out = io.StringIO()
    csv.writer(out).writerows(rows)
    return out.getvalue().encode("utf-8")


def checklist_zip(data=None):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        archive.writestr("__MACOSX/._ABA_Checklist-9.99.csv", b"\x00\x05")
        archive.writestr("ABA_Checklist-9.99.csv", checklist_csv() if data is None else data)
    return out.getvalue()


@pytest.fixture
def data_root(tmp_path, monkeypatch):
    import config as cfg

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(aba_checklist, "load_scientific_synonyms", lambda: {})
    return tmp_path


def test_parse_reads_species_rows_and_the_version():
    parsed = aba_checklist.parse(checklist_csv())
    assert (parsed["version"], parsed["published"]) == ("9.99", "01/2030")
    assert len(parsed["species"]) == 8
    assert parsed["species"][0] == ["Snow Goose", "Anser caerulescens", 1]
    assert ["Hooded Crow", "Corvus cornix"] not in [row[:2] for row in parsed["species"]]


def test_parse_reads_the_zip_the_aba_publishes():
    assert aba_checklist.parse(checklist_zip()) == aba_checklist.parse(checklist_csv())


@pytest.mark.parametrize("data", [
    b"name,value\nfoo,1\n",
    b"\xff\xfe\x00not text",
    checklist_csv([row for row in ROWS if not row[5]]),
])
def test_parse_refuses_a_file_that_is_not_the_checklist(data):
    with pytest.raises(aba_checklist.ChecklistError):
        aba_checklist.parse(data)


def test_parse_refuses_a_zip_without_a_csv():
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        archive.writestr("readme.txt", "ABA Checklist")
    with pytest.raises(aba_checklist.ChecklistError, match="no CSV"):
        aba_checklist.parse(out.getvalue())
    with pytest.raises(aba_checklist.ChecklistError, match="could not be opened"):
        aba_checklist.parse(b"PK\x03\x04 not a zip")


def test_parse_bounds_what_it_reads_from_a_zip(monkeypatch):
    """A member's declared size is not trusted, and only bounded decompressors run."""
    monkeypatch.setattr(aba_checklist, "MAX_BYTES", 64)
    with pytest.raises(aba_checklist.ChecklistError, match="too large"):
        aba_checklist.parse(checklist_zip())
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_BZIP2) as archive:
        archive.writestr("ABA_Checklist-9.99.csv", checklist_csv())
    with pytest.raises(aba_checklist.ChecklistError, match="compression method"):
        aba_checklist.parse(out.getvalue())


def test_fetch_never_leaves_aba_org(monkeypatch):
    """Neither the first address nor a redirect may name another host or plain http."""
    import urllib.request

    def refuse(*_args, **_kwargs):
        raise AssertionError("a request was built for an address outside aba.org")

    monkeypatch.setattr(urllib.request, "build_opener", refuse)
    for url in ("https://example.com/ABA_Checklist.csv", "http://www.aba.org/aba-checklist/",
                "https://aba.org.example.com/", "file:///etc/hosts"):
        with pytest.raises(aba_checklist.ChecklistUnavailable, match="outside aba.org"):
            aba_checklist._fetch(url)
    redirects = aba_checklist._AbaOnlyRedirects()
    request = urllib.request.Request(aba_checklist.CHECKLIST_PAGE)
    for target in ("https://example.com/list.csv", "http://www.aba.org/list.csv", "http://169.254.169.254/"):
        with pytest.raises(aba_checklist.ChecklistUnavailable, match="redirected"):
            redirects.redirect_request(request, io.BytesIO(), 302, "Found", {}, target)
    followed = redirects.redirect_request(request, io.BytesIO(), 302, "Found", {}, "https://aba.org/aba-checklist/")
    assert followed.full_url == "https://aba.org/aba-checklist/"


def test_match_by_scientific_name_and_the_alternate_in_parentheses(data_root):
    checklist = aba_checklist.install(checklist_csv(), "test")
    assert checklist.match("Anser anser").code == 5
    assert checklist.match("  anser   ANSER ").code == 5
    assert checklist.match("Porphyrio martinicus").common_name == "Purple Gallinule"
    assert checklist.match("Corvus cornix") is None
    assert checklist.match(None) is None


def test_an_alternate_never_takes_another_species_own_name(data_root):
    """The Hudsonian Whimbrel's AOS name is the Eurasian Whimbrel's own name."""
    checklist = aba_checklist.install(checklist_csv(), "test")
    assert checklist.match("Numenius phaeopus").common_name == "Eurasian Whimbrel (Whimbrel)"
    assert checklist.match("Numenius hudsonicus").code == 1


def test_match_through_a_packaged_synonym_in_either_direction(data_root, monkeypatch):
    monkeypatch.setattr(aba_checklist, "load_scientific_synonyms", lambda: {
        "chen caerulescens": "Anser caerulescens",
        "troglodytes hiemalis": "Nannus hiemalis",
    })
    checklist = aba_checklist.install(checklist_csv(), "test")
    assert checklist.match("Chen caerulescens").code == 1
    assert checklist.match("Nannus hiemalis").common_name == "Winter Wren"


def test_match_by_english_name_needs_the_same_epithet(data_root):
    """iNaturalist and the checklist put the same bird in different genera."""
    checklist = aba_checklist.install(checklist_csv(), "test")
    assert checklist.match("Schoeniclus rusticus", ["Rustic Bunting"]).code == 3
    assert checklist.match("Nannus hiemalis", [None, "winter wren"]).code == 1
    assert checklist.match("Schoeniclus rusticus", ["Little Bunting"]) is None
    assert checklist.match("Aix sponsa", ["Rustic Bunting"]) is None
    assert checklist.match("Camptorhynchus niger", ["Labrador Duck"]) is None


def test_install_keeps_the_last_readable_checklist(data_root):
    assert aba_checklist.installed() is None
    assert aba_checklist.status() == {"installed": False}
    checklist = aba_checklist.install(checklist_zip(), "ABA_Checklist-9.99.csv.zip")
    assert checklist.label == "ABA Checklist 9.99"
    with pytest.raises(aba_checklist.ChecklistError):
        aba_checklist.install(b"not the checklist", "wrong.csv")
    status = aba_checklist.status()
    assert status["installed"] and status["species"] == 8
    assert status["source"] == "ABA_Checklist-9.99.csv.zip"
    assert {row["code"]: row["species"] for row in status["codes"]} == {1: 4, 2: 0, 3: 1, 4: 1, 5: 1, 6: 1}
    saved = json.loads((data_root / aba_checklist.FILE_NAME).read_text(encoding="utf-8"))
    assert saved["version"] == "9.99" and len(saved["species"]) == 8


def test_overlapping_installs_each_write_their_own_file(data_root, monkeypatch):
    import threading

    barrier = threading.Barrier(2, timeout=10)
    dump = json.dump

    def overlapping_dump(*args, **kwargs):
        barrier.wait()
        dump(*args, **kwargs)

    monkeypatch.setattr(aba_checklist.json, "dump", overlapping_dump)
    errors = []

    def run():
        try:
            aba_checklist.install(checklist_csv(), "ABA_Checklist-9.99.csv")
        except BaseException as exc:  # noqa: BLE001 - reported by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=run) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    checklist = aba_checklist.installed()
    assert checklist is not None and len(checklist.entries) == 8
    assert list(data_root.glob("*.tmp")) == [] and list(data_root.glob(".*.tmp")) == []


@pytest.mark.parametrize("content", [b"{", b"\xff\xfe", b"{}"])
def test_an_unreadable_saved_file_reads_as_not_installed(data_root, content):
    (data_root / aba_checklist.FILE_NAME).write_bytes(content)
    assert aba_checklist.installed() is None
    assert aba_checklist.status() == {"installed": False}


def _refuse_opens(monkeypatch, count):
    """Refuse the next ``count`` opens the way Windows does while a file is replaced."""
    refusals = iter(range(count))

    def guarded_open(*args, **kwargs):
        if next(refusals, None) is not None:
            raise PermissionError(13, "Permission denied")
        return open(*args, **kwargs)

    monkeypatch.setattr(aba_checklist, "open", guarded_open, raising=False)


def test_a_file_that_opens_later_is_not_remembered_as_missing(data_root, monkeypatch, caplog):
    aba_checklist.install(checklist_csv(), "ABA_Checklist-9.99.csv")
    aba_checklist._load.cache_clear()
    monkeypatch.setattr(file_replace, "sys", SimpleNamespace(platform="linux"))
    _refuse_opens(monkeypatch, 1)
    assert aba_checklist.installed() is None
    assert "could not be opened" in caplog.text
    assert len(aba_checklist.installed().entries) == 8


def test_windows_waits_for_a_file_being_replaced(data_root, monkeypatch):
    monkeypatch.setattr(file_replace, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(file_replace.time, "sleep", lambda _delay: None)
    _refuse_opens(monkeypatch, 2)
    assert len(aba_checklist.install(checklist_csv(), "ABA_Checklist-9.99.csv").entries) == 8


def test_csv_link_finds_the_download_and_stays_on_aba_org():
    page = '<a href="/wp-content/uploads/2030/01/ABA_Checklist-9.99.csv.zip">CSV</a>'
    assert aba_checklist.csv_link(page) == "https://www.aba.org/wp-content/uploads/2030/01/ABA_Checklist-9.99.csv.zip"
    with pytest.raises(aba_checklist.ChecklistUnavailable, match="links no CSV"):
        aba_checklist.csv_link("<a href='/aba-checklist.pdf'>PDF</a>")
    for href in ("https://example.com/ABA_Checklist-9.99.csv", "http://www.aba.org/ABA_Checklist-9.99.csv"):
        with pytest.raises(aba_checklist.ChecklistUnavailable, match="outside aba.org"):
            aba_checklist.csv_link(f'<a href="{href}">CSV</a>')


def test_download_asks_only_for_the_page_and_its_csv(data_root, monkeypatch):
    link = "https://www.aba.org/files/ABA_Checklist-9.99.csv.zip"
    answers = {aba_checklist.CHECKLIST_PAGE: f'<a href="{link}">CSV</a>'.encode(), link: checklist_zip()}
    asked = []
    monkeypatch.setattr(aba_checklist, "_fetch", lambda url: asked.append(url) or answers[url])
    checklist = aba_checklist.download()
    assert asked == [aba_checklist.CHECKLIST_PAGE, link]
    assert (checklist.version, checklist.source) == ("9.99", link)


@pytest.fixture
def client(app_and_db, monkeypatch):
    app, db = app_and_db
    monkeypatch.setattr(aba_checklist, "load_scientific_synonyms", lambda: {})

    def refuse(url):
        raise AssertionError(f"A test asked aba.org for {url}. Replace aba_checklist._fetch with a fake.")

    monkeypatch.setattr(aba_checklist, "_fetch", refuse)
    return app.test_client(), db


def upload(client, data, name="ABA_Checklist-9.99.csv"):
    return client.post("/api/life-list/aba-checklist/import",
                       data={"file": (io.BytesIO(data), name)}, content_type="multipart/form-data")


def test_import_route_saves_a_chosen_file(client):
    http, _ = client
    assert http.get("/api/life-list/aba-checklist").get_json() == {"installed": False}
    assert http.post("/api/life-list/aba-checklist/import").status_code == 400
    refused = upload(http, b"name,value\n")
    assert refused.status_code == 400 and "not the ABA Checklist" in refused.get_json()["error"]
    assert http.get("/api/life-list/aba-checklist").get_json() == {"installed": False}
    saved = upload(http, checklist_zip(), "ABA_Checklist-9.99.csv.zip")
    assert saved.status_code == 200
    status = http.get("/api/life-list/aba-checklist").get_json()
    assert status["label"] == "ABA Checklist 9.99" and status["source"] == "ABA_Checklist-9.99.csv.zip"
    assert os.path.exists(aba_checklist.path())


def test_download_route_reports_why_aba_org_gave_nothing(client, monkeypatch):
    http, _ = client

    def unavailable(url):
        raise aba_checklist.ChecklistUnavailable(f"aba.org did not answer for {url} (timed out).")

    monkeypatch.setattr(aba_checklist, "_fetch", unavailable)
    failed = http.post("/api/life-list/aba-checklist/download")
    assert failed.status_code == 502 and "did not answer" in failed.get_json()["error"]
    monkeypatch.setattr(aba_checklist, "_fetch", lambda url: b"<html>no links</html>")
    assert "links no CSV" in http.post("/api/life-list/aba-checklist/download").get_json()["error"]
    assert http.get("/api/life-list/aba-checklist").get_json() == {"installed": False}


def view(**kw):
    return {"version": 1, "source": {"kind": "library"}, **kw}


def checklist_page(http, **opts):
    return http.post("/api/library/resolve", json=dict(view=view(), tool="life-list", life_mode="checklist", **opts))


@pytest.fixture
def birds(client):
    """Four confirmed species: three birds and a moth that shares a bird's scientific name."""
    http, db = client
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany("INSERT INTO taxa(id,name,rank,parent_id) VALUES (?,?,?,?)", [
            (900, "Aves", "class", None), (901, "Insecta", "class", None),
        ])
        db.conn.executemany("INSERT INTO taxa(id,name,common_name,rank,parent_id) VALUES (?,?,?,'species',?)", [
            (911, "Anser anser", "Greylag Goose", 900),
            (912, "Anser caerulescens", "Snow Goose", 900),
            (913, "Schoeniclus rusticus", "Rustic Bunting", 900),
            (914, "Passer domesticus", "House Sparrow", 900),
            (915, "Numenius phaeopus", "Whimbrel Moth", 901),
        ])
        db.conn.executemany("INSERT INTO keywords(id,name,type,taxon_id) VALUES (?,?,'taxonomy',?)", [
            (711, "Greylag Goose", 911), (712, "Snow Goose", 912), (713, "Rustic Bunting", 913),
            (714, "House Sparrow", 914), (715, "Whimbrel Moth", 915),
        ])
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", [
            (1, 711), (2, 712), (3, 713), (3, 714), (1, 715),
        ])
        db.conn.execute("UPDATE photos SET timestamp = '2024-0' || id || '-01T08:00:00'")
    return http, db


def codes(page):
    return [(group["label"], group["aba_code"]) for group in page["groups"]]


def test_checklist_without_a_saved_copy_has_no_codes_and_says_so(birds):
    http, _ = birds
    page = checklist_page(http).get_json()
    assert page["aba_checklist"] == {"installed": False}
    assert all("aba_code" not in group for group in page["groups"])
    for choice in ({"life_order": "aba"}, {"life_aba": "3+"}):
        refused = checklist_page(http, **choice)
        assert refused.status_code == 400 and "Download the ABA Checklist" in refused.get_json()["error"]


def test_checklist_shows_each_birds_code_and_the_entry_it_came_from(birds):
    http, _ = birds
    upload(http, checklist_csv())
    page = checklist_page(http).get_json()
    assert page["aba_checklist"]["label"] == "ABA Checklist 9.99"
    assert codes(page) == [
        ("Greylag Goose", 5), ("House Sparrow", None), ("Rustic Bunting", 3),
        ("Snow Goose", 1), ("Whimbrel Moth", None),
    ]
    entries = {group["label"]: group["aba_entry"] for group in page["groups"]}
    assert entries["Greylag Goose"] == "Graylag Goose (Anser anser)"
    assert entries["Rustic Bunting"] == "Rustic Bunting (Emberiza rustica)"
    assert entries["Whimbrel Moth"] is None
    assert "species_total" not in page


def test_checklist_sorts_rarest_first_with_uncoded_species_last(birds):
    http, _ = birds
    upload(http, checklist_csv())
    page = checklist_page(http, life_order="aba").get_json()
    assert codes(page) == [
        ("Greylag Goose", 5), ("Rustic Bunting", 3), ("Snow Goose", 1),
        ("House Sparrow", None), ("Whimbrel Moth", None),
    ]
    assert (page["card_total"], page["species_total"]) == (5, 5)
    second = checklist_page(http, life_order="aba", size=2, page=2).get_json()
    assert codes(second) == [("Snow Goose", 1), ("House Sparrow", None)]


@pytest.mark.parametrize("choice, kept", [
    ("3+", ["Greylag Goose", "Rustic Bunting"]),
    ("1", ["Snow Goose"]),
    ("4", []),
    ("none", ["House Sparrow", "Whimbrel Moth"]),
])
def test_checklist_filter_counts_what_it_keeps_and_the_whole_list(birds, choice, kept):
    http, _ = birds
    upload(http, checklist_csv())
    page = checklist_page(http, life_aba=choice).get_json()
    assert [group["label"] for group in page["groups"]] == kept
    assert (page["card_total"], page["species_total"]) == (len(kept), 5)
    assert checklist_page(http, life_aba="rare").status_code == 400


def test_a_filtered_checklist_keeps_each_species_life_number(birds):
    http, _ = birds
    upload(http, checklist_csv())
    numbered = {g["label"]: g["life_number"] for g in checklist_page(http, life_order="first").get_json()["groups"]}
    page = checklist_page(http, life_order="first", life_aba="3+").get_json()
    assert [(g["label"], g["life_number"]) for g in page["groups"]] == [
        (label, numbered[label]) for label in ("Greylag Goose", "Rustic Bunting")
    ]
    assert numbered["Rustic Bunting"] > 2
