"""ABA rarity codes for the Life List, read from the user's own copy of the checklist.

The American Birding Association gives every species on the ABA Checklist a
code from 1 (regular and widespread) to 6 (cannot be found). The checklist is
the ABA's copyrighted work and may not be reproduced without its written
permission, so Vireo ships none of it. The user asks Vireo to download the CSV
from aba.org, or chooses a copy they downloaded, and ``install`` keeps the
species, their names and their codes in ``aba_checklist.json`` beside
``config.json``.

A code describes the whole ABA Area (the United States and Canada), never one
place. It is a label on a species: nothing here reads a photo's position, and
no identification or cull decision reads a code.

``Checklist.match`` finds a species by its scientific name. The catalog's names
come from iNaturalist and the checklist follows eBird/Clements, so a name is
also tried through the checklist's own alternate (the AOS name it prints in
parentheses), through the packaged scientific-name synonyms, and last by
English name when the species epithet agrees (a genus the two sources assign
differently). A name on neither side of those gets no code.
"""

from __future__ import annotations

import contextlib
import csv
import functools
import html
import io
import json
import logging
import os
import re
import ssl
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from http.client import HTTPMessage
from typing import IO

import certifi
import config as cfg
from file_replace import read_replaceable, replace_file
from taxonomy import load_scientific_synonyms

log = logging.getLogger(__name__)

CHECKLIST_PAGE = "https://www.aba.org/aba-checklist/"
FILE_NAME = "aba_checklist.json"
# The checklist is about 80 KB. A larger answer is not the checklist.
MAX_BYTES = 5 * 1024 * 1024

# One line per code, in Vireo's words. The ABA's own definitions are on
# CHECKLIST_PAGE.
CODE_MEANINGS = {
    1: "Regular and widespread in the ABA Area",
    2: "Regular, with a restricted range or in low numbers",
    3: "Rare: seen every year, in very low numbers",
    4: "Casual: not seen every year",
    5: "Accidental: five or fewer records, or fewer than three in 30 years",
    6: "Cannot be found: extinct, extirpated or only in captivity",
}

_VERSION = re.compile(r"Version\s+(?P<version>\d+(?:\.\d+)*)\s*-\s*(?P<published>\d{1,2}/\d{4})")
_CSV_LINK = re.compile(r"""href=["']([^"']*ABA[_-]Checklist[^"']*\.csv(?:\.zip)?)["']""", re.IGNORECASE)
_SCIENTIFIC = re.compile(r"^(\S+)\s+(\S+)(?:\s+\((.+)\))?$")
_GENDER_ENDING = re.compile(r"(us|um|a|is|e)$")


class ChecklistError(ValueError):
    """The bytes are not an ABA Checklist CSV."""


class ChecklistUnavailable(RuntimeError):
    """aba.org did not give Vireo the checklist."""


@dataclass(frozen=True)
class Entry:
    """One species as the checklist writes it."""

    common_name: str
    scientific_name: str
    code: int

    @property
    def binomial(self) -> str:
        """The scientific name without the alternate the checklist adds in parentheses."""
        found = _SCIENTIFIC.match(self.scientific_name)
        return f"{found.group(1)} {found.group(2)}" if found else self.scientific_name

    def alternate(self) -> str | None:
        """The second scientific name the checklist gives, as a whole binomial."""
        found = _SCIENTIFIC.match(self.scientific_name)
        other = found.group(3) if found else None
        if not other:
            return None
        if " " in other:
            return other
        return f"{found.group(1)} {other}" if found and other.isalpha() else None


def _name_key(name: str | None) -> str:
    return " ".join((name or "").lower().split())


def _common_key(name: str | None) -> str:
    """English names compare without notes in parentheses, punctuation or the gray/grey spelling."""
    plain = re.sub(r"\([^)]*\)", " ", (name or "").lower()).replace("grey", "gray")
    return re.sub(r"[^a-z]", "", plain)


def _epithet_stem(binomial: str) -> str:
    """A species epithet without its gender ending, which follows the genus."""
    return _GENDER_ENDING.sub("", _name_key(binomial).rsplit(" ", 1)[-1])


class Checklist:
    """The installed checklist and the lookups ``match`` reads."""

    def __init__(
        self, entries: list[Entry], *, version: str | None, published: str | None,
        downloaded_at: str | None, source: str | None,
    ) -> None:
        self.entries = entries
        self.version = version
        self.published = published
        self.downloaded_at = downloaded_at
        self.source = source
        self._by_scientific = {_name_key(entry.binomial): entry for entry in entries}
        self._by_other_name = self._other_names()
        self._by_common = self._unique((_common_key(entry.common_name), entry) for entry in entries)

    def _unique(self, pairs: Iterable[tuple[str, Entry]]) -> dict[str, Entry]:
        """Keep a name only when it names one entry and is no entry's own scientific name."""
        found: dict[str, Entry] = {}
        shared = set()
        for key, entry in pairs:
            if not key or key in self._by_scientific:
                continue
            if key in found and found[key] is not entry:
                shared.add(key)
            found[key] = entry
        return {key: entry for key, entry in found.items() if key not in shared}

    def _other_names(self) -> dict[str, Entry]:
        """The checklist's alternates and the synonym map, read in both directions."""
        synonyms = load_scientific_synonyms()
        pairs = [(_name_key(entry.alternate()), entry) for entry in self.entries]
        for old, current in synonyms.items():
            for name, other in ((old, current), (current, old)):
                entry = self._by_scientific.get(_name_key(name))
                if entry is not None:
                    pairs.append((_name_key(other), entry))
        return self._unique(pairs)

    @property
    def label(self) -> str:
        """How every sentence about the checklist names it."""
        return f"ABA Checklist {self.version}" if self.version else "ABA Checklist"

    def match(self, scientific_name: str | None, common_names: Iterable[str | None] = ()) -> Entry | None:
        """The checklist's entry for a species, or None when no name of it is listed."""
        key = _name_key(scientific_name)
        if not key:
            return None
        entry = self._by_scientific.get(key) or self._by_other_name.get(key)
        if entry is not None:
            return entry
        stem = _epithet_stem(key)
        for name in common_names:
            entry = self._by_common.get(_common_key(name))
            if entry is not None and _epithet_stem(entry.binomial) == stem:
                return entry
        return None

    def status(self) -> dict[str, object]:
        """What the Life List says about the installed checklist."""
        counts = {code: 0 for code in CODE_MEANINGS}
        for entry in self.entries:
            counts[entry.code] += 1
        return {
            "installed": True, "label": self.label, "version": self.version,
            "published": self.published, "downloaded_at": self.downloaded_at,
            "source": self.source, "species": len(self.entries),
            "codes": [{"code": code, "meaning": meaning, "species": counts[code]}
                      for code, meaning in CODE_MEANINGS.items()],
        }


def _csv_from_zip(data: bytes) -> bytes:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            members = [info for info in archive.infolist()
                       if info.filename.lower().endswith(".csv") and not info.filename.startswith("__MACOSX/")]
            if not members:
                raise ChecklistError("The zip file holds no CSV file.")
            # The size a member declares is not trusted: the read itself is
            # bounded, and only for the two methods whose decompressors
            # honor the bound.
            if members[0].compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
                raise ChecklistError("The zip file uses a compression method the ABA's download does not.")
            with archive.open(members[0]) as member:
                data = member.read(MAX_BYTES + 1)
    except zipfile.BadZipFile as exc:
        raise ChecklistError("The zip file could not be opened.") from exc
    if len(data) > MAX_BYTES:
        raise ChecklistError("The CSV in the zip file is too large to be the ABA Checklist.")
    return data


def parse(data: bytes) -> dict[str, object]:
    """Read the ``.csv.zip`` the ABA publishes, or the CSV inside it.

    A species row has the English name in its second cell, the scientific
    name in its fourth and the code in its sixth. Family headings, the
    provisional lists and notes have no code and are left out.
    """
    if data[:2] == b"PK":
        data = _csv_from_zip(data)
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ChecklistError("The file is not UTF-8 text, so it is not the ABA Checklist CSV.") from exc
    version = published = None
    species = []
    try:
        rows = list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error as exc:
        raise ChecklistError("The file is not a readable CSV file.") from exc
    for row in rows:
        cells = [cell.strip() for cell in row]
        if version is None:
            stated = _VERSION.search(" ".join(cells))
            if stated:
                version, published = stated.group("version"), stated.group("published")
        if len(cells) >= 6 and cells[1] and _SCIENTIFIC.match(cells[3]) and cells[5] in {"1", "2", "3", "4", "5", "6"}:
            species.append([cells[1], cells[3], int(cells[5])])
    if not species or "aba checklist" not in text.lower():
        raise ChecklistError(
            "This is not the ABA Checklist CSV. Download the CSV from " + CHECKLIST_PAGE + " and choose that file."
        )
    return {"version": version, "published": published, "species": species}


def path() -> str:
    """Beside config.json, in the data root of either storage layout."""
    return os.path.join(os.path.dirname(cfg.CONFIG_PATH), FILE_NAME)


def install(data: bytes, source: str) -> Checklist:
    """Parse the checklist and keep it, replacing any earlier copy only when this one reads."""
    record = {**parse(data), "source": source,
              "downloaded_at": datetime.now(UTC).isoformat(timespec="seconds")}
    target = path()
    os.makedirs(os.path.dirname(target), exist_ok=True)
    # A unique temporary file per call, so overlapping installs never share one.
    fd, pending = tempfile.mkstemp(dir=os.path.dirname(target), prefix=".aba_checklist.", suffix=".json.tmp")
    replaced = False
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(record, handle, ensure_ascii=False)
        replace_file(pending, target)
        replaced = True
    finally:
        if not replaced:
            with contextlib.suppress(OSError):
                os.unlink(pending)
    checklist = installed()
    if checklist is None:
        raise ChecklistError("The checklist was saved but could not be read back.")
    log.info("Installed %s: %d species from %s", checklist.label, len(checklist.entries), source)
    return checklist


@functools.lru_cache(maxsize=2)
def _load(target: str, _stamp: int) -> Checklist | None:
    """The checklist in ``target``, or None when its contents are not one.

    A file that cannot be opened raises, because the cache would keep a None
    after the file became readable again.
    """
    try:
        with open(target, encoding="utf-8") as handle:
            record = json.load(handle)
        entries = [Entry(str(common), str(scientific), int(code))
                   for common, scientific, code in record["species"]]
        if any(entry.code not in CODE_MEANINGS for entry in entries):
            raise ValueError("a code outside 1 to 6")
        return Checklist(
            entries, version=record.get("version"), published=record.get("published"),
            downloaded_at=record.get("downloaded_at"), source=record.get("source"),
        )
    except (ValueError, KeyError, TypeError) as exc:
        log.warning("The saved ABA Checklist at %s could not be read (%s). Download it again from the Life List.",
                    target, exc)
        return None


def installed() -> Checklist | None:
    """The saved checklist, or None when the user has not downloaded one."""
    target = path()
    try:
        return read_replaceable(lambda: _load(target, os.stat(target).st_mtime_ns))
    except FileNotFoundError:
        return None
    except OSError as exc:
        log.warning("The saved ABA Checklist at %s could not be opened: %s", target, exc)
        return None


def status() -> dict[str, object]:
    checklist = installed()
    return checklist.status() if checklist else {"installed": False}


def _on_aba_org(url: str) -> bool:
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    return parts.scheme == "https" and (host == "aba.org" or host.endswith(".aba.org"))


class _AbaOnlyRedirects(urllib.request.HTTPRedirectHandler):
    """Follow a redirect only to another https address on aba.org."""

    def redirect_request(
        self, req: urllib.request.Request, fp: IO[bytes], code: int, msg: str,
        headers: HTTPMessage, newurl: str,
    ) -> urllib.request.Request | None:
        if not _on_aba_org(newurl):
            raise ChecklistUnavailable(f"aba.org redirected to {newurl}, which Vireo will not fetch.")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _fetch(url: str) -> bytes:
    """One request, to aba.org over https at every hop."""
    if not _on_aba_org(url):
        raise ChecklistUnavailable(f"{url} is outside aba.org, which Vireo will not fetch.")
    request = urllib.request.Request(url, headers={"User-Agent": "Vireo/1.0"})
    context = ssl.create_default_context(cafile=certifi.where())
    opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=context), _AbaOnlyRedirects())
    try:
        with opener.open(request, timeout=20) as response:
            data = response.read(MAX_BYTES + 1)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise ChecklistUnavailable(f"aba.org did not answer for {url} ({exc}).") from exc
    if len(data) > MAX_BYTES:
        raise ChecklistUnavailable(f"{url} is too large to be the ABA Checklist.")
    return data


def csv_link(page: str) -> str:
    """The CSV download the checklist page links, which changes with each version."""
    found = _CSV_LINK.search(page)
    if not found:
        raise ChecklistUnavailable(
            "The checklist page on aba.org links no CSV download. Download the CSV there and choose the file."
        )
    url = urllib.parse.urljoin(CHECKLIST_PAGE, html.unescape(found.group(1)))
    if not _on_aba_org(url):
        raise ChecklistUnavailable(f"The checklist page links a download outside aba.org ({url}), which Vireo will not fetch.")
    return url


def download() -> Checklist:
    """Fetch the current checklist from aba.org. Two requests, neither carrying anything about the library."""
    url = csv_link(_fetch(CHECKLIST_PAGE).decode("utf-8", "replace"))
    return install(_fetch(url), url)
