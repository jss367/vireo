"""Prepare and check local iNaturalist uploads, without contacting iNaturalist.

Run "python -m vireo.inat_batch --help" for already exported JPEGs. The
export job uses the same batch writer after applying its metadata choices.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
import tempfile
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Any

Row = dict[str, Any]


def _id(row: Row) -> int | None:
    value = row.get("taxon_id")
    if value is not None and (type(value) is not int or value <= 0):
        raise ValueError("Expected a positive iNaturalist taxon ID")
    return value


def _text(row: Row, key: str) -> str:
    value = row.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing or invalid {key}")
    return value.strip()


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@contextmanager
def _new_file(path: Path) -> Iterator[IO[bytes]]:
    """Only remove a failed write if this call created the file."""
    stream = path.open("xb")
    complete = False
    try:
        with stream:
            yield stream
        complete = True
    finally:
        if not complete:
            path.unlink(missing_ok=True)


class UploadBatch:
    """One private folder. Only the photos subdirectory goes to the uploader."""

    def __init__(self, parent: str | None = None) -> None:
        if parent is not None:
            Path(parent).mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="iNaturalist-", dir=parent))
        self.photos = self.root / "photos"
        self.entries: list[Row] = []
        self._counts: Counter[str] = Counter()
        self._seen: set[tuple[str, str]] = set()

    def add(self, source: Path, identity: Row, *, photo_id: int | None = None) -> str:
        """Copy an approved JPEG verbatim. Catalog renders use a stable photo ID."""
        name = _text(identity, "scientific")
        if not re.fullmatch(r"[A-Z][a-z]+ [a-z]+(?:-[a-z]+)*(?: [a-z]+(?:-[a-z]+)*)?", name):
            raise ValueError(f"Check the scientific name for {source.name}")
        entry: Row = {"common": _text(identity, "common"), "scientific": name}
        if taxon_id := _id(identity):
            entry["taxon_id"] = taxon_id
        if photo_id is None:
            entry["source"] = str(source)
        else:
            entry["photo_id"] = photo_id
        if source.suffix.lower() not in (".jpg", ".jpeg") or not source.is_file():
            raise ValueError(f"Expected a JPEG file at {source}")
        with source.open("rb") as stream:
            if stream.read(3) != b"\xff\xd8\xff":
                raise ValueError(f"Invalid JPEG header in {source.name}")
        checksum = _digest(source)
        if (checksum, name) in self._seen:
            raise ValueError(f"Duplicate photo and species for {source.name}")
        number = self._counts[name] + 1
        suffix = f" {number:03d}" if number > 1 else ""
        self.photos.mkdir(exist_ok=True)
        dest = self.photos / f"{name}{suffix}.jpg"
        with source.open("rb") as src, _new_file(dest) as out:
            shutil.copyfileobj(src, out)
            out.flush()
            if _digest(dest) != checksum:
                raise ValueError(f"Copy verification failed for {source.name}")
        self._counts[name] = number
        self._seen.add((checksum, name))
        self.entries.append(dict(entry, filename=dest.name, sha256=checksum))
        return str(dest)

    def finish(self) -> Path:
        if not self.entries:
            raise ValueError("No photos selected")
        manifest = self.root / "manifest.json"
        with _new_file(manifest) as stream:
            stream.write(json.dumps(self.entries, indent=2, ensure_ascii=False).encode("utf-8"))
        return manifest


def stage(rows: list[Row]) -> Path:
    """A failed attempt must not leave a partial selection ready for upload."""
    batch = UploadBatch()
    complete = False
    try:
        for row in rows:
            batch.add(Path(_text(row, "source")).resolve(strict=True), row)
        batch.finish()
        complete = True
        return batch.root
    finally:
        if not complete:
            shutil.rmtree(batch.root)


def _normalize(name: str) -> str:
    return " ".join(name.replace("’", "'").casefold().split())


def audit(expected: list[Row], actual: list[Row]) -> Row:
    """Compare one selected identification per JPEG, independent of card order."""
    if not expected or len({_text(row, "filename") for row in expected}) != len(expected):
        raise ValueError("Expected a nonempty manifest with unique filenames")
    by_file: dict[str, list[Row]] = defaultdict(list)
    for row in actual:
        by_file[_text(row, "filename")].append(row)
    verified = 0
    issues = []
    for item in expected:
        filename = _text(item, "filename")
        matches = by_file.pop(filename, [])
        if len(matches) != 1:
            issues.append({"filename": filename, "occurrences": len(matches)})
            continue
        card = matches[0]
        observed = card.get("species")
        names = {_normalize(_text(item, key)) for key in ("common", "scientific")}
        expected_id, observed_id = _id(item), _id(card)
        conflict = expected_id and observed_id and expected_id != observed_id
        if isinstance(observed, str) and _normalize(observed) in names and not conflict:
            verified += 1
        else:
            issues.append({"filename": filename, "expected": item["scientific"],
                           "expected_id": expected_id, "observed": card})
    issues.extend({"unexpected": filename} for filename in by_file)
    return {"expected": len(expected), "verified": verified, "issues": issues}


def _rows(data: object) -> list[Row]:
    if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
        raise ValueError("Expected a JSON array of objects")
    return data


def main() -> int:
    parser = argparse.ArgumentParser(description="Prepare or check a local iNaturalist batch. Read JSON from stdin.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("stage", help="Copy reviewed JPEGs with scientific filenames into a new temporary folder")
    commands.add_parser("audit", help="Check uploader identifications against a batch").add_argument(
        "manifest", type=Path,
    )
    args = parser.parse_args()
    try:
        inputs = _rows(json.load(sys.stdin))
        if args.command == "stage":
            print(stage(inputs))
            return 0
        with args.manifest.open(encoding="utf-8") as stream:
            result = audit(_rows(json.load(stream)), inputs)
        print(json.dumps(result, indent=2))
        return int(bool(result["issues"]))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    sys.exit(main())
