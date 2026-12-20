"""One directory listing per folder when analyzing an archive, including sidecars."""

import os
import stat
import unicodedata
from collections import defaultdict
from functools import lru_cache
from pathlib import Path

from export import developed_folder_key
from move.contents import files_match
from move.mounted_verify import _file_signature
from move.paths import _unsafe_destination_directory

SIDE = {".xmp", ".acr", ".jpg_acr", ".jpeg_acr"}


def key(name):
    return unicodedata.normalize("NFC", name).casefold()


def signature(path):
    result = list(_file_signature(path))
    if not stat.S_ISREG(result[-1]) or os.path.isjunction(path):
        raise ValueError(f"Linked or special file: {path}")
    return result


def safe_directory(path):
    directory = Path(path)
    if not directory.is_absolute() or ".." in directory.parts:
        raise ValueError("Choose an absolute folder without parent references.")
    blocked = _unsafe_destination_directory(directory.anchor, path, allow_missing=True)
    if blocked:
        raise ValueError(f"Linked or non-directory path: {blocked}")


def guard_root(path):
    """Pin the reviewed volume and any existing root, including on removable drives."""
    root = Path(path)
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError("Choose an absolute destination folder.")
    while not root.exists():
        if root.parent == root:
            raise ValueError("Destination volume unavailable.")
        root = root.parent
    if not root.is_dir() or str(root) in ("/Volumes", "/mnt", "/media"):
        raise ValueError("Connect the destination drive before planning.")
    info = root.stat()
    return [str(root), info.st_dev, info.st_ino]


def validate_name(name):
    if (not name or name in (".", "..") or name.endswith((".", " "))
            or any(c in '<>:"/\\|?*\x00' or ord(c) < 32 for c in name)
            or (hasattr(os.path, "isreserved") and os.path.isreserved(name))):
        raise ValueError(f"Unsupported file or folder name: {name!r}")


def stem(name):
    return key(os.path.splitext(name)[0])


class Listing:
    def __init__(self, db, directory):
        self.by_stem = defaultdict(set)
        self.tracked = defaultdict(set)
        self.directory = directory
        try:
            with os.scandir(directory) as entries:
                for item in entries:
                    self.by_stem[stem(item.name)].add(item.name)
        except FileNotFoundError:
            pass
        for row in db.archive.directory(directory):
            for name in (row["filename"], row["companion_path"]):
                if name:
                    self.tracked[stem(name)].add(row["id"])

    def related(self, names):
        """Both stem.xmp and filename.ext.xmp, with conservative case matching."""
        keys = {part for name in names for part in (stem(name), key(name))}
        return {n for part in keys for n in self.by_stem.get(part, ())}

    def occupied(self, names):
        return any(self.tracked.get(stem(n)) for n in names) or bool(self.related(names))


def render_dirs(folder, developed):
    paths = [os.path.join(folder, "developed")]
    if developed:
        paths.append(os.path.join(developed, developed_folder_key(folder)))
    return paths


class Inventory:
    """Never infer ownership when two originals could share a sidecar or render."""

    def __init__(self, db, developed):
        self.db = db
        self.developed = developed
        self.listing = lru_cache(maxsize=128)(lambda path: Listing(db, path))
        self.validate_dir = lru_cache(maxsize=512)(safe_directory)
        self.root = lru_cache(maxsize=512)(guard_root)
        self.reserved = set()

    def originals(self, row):
        directory, name = row["path"], row["filename"]
        validate_name(name)
        pair = row["companion_path"]
        names = [name]
        if pair:
            validate_name(pair)
            if stem(pair) != stem(name) or key(pair) == key(name):
                raise ValueError("Check the RAW/JPEG pairing before organizing.")
            names.append(pair)
        listing = self.listing(directory)
        if listing.tracked[stem(name)] != {row["id"]}:
            raise ValueError("Multiple catalog photos share this name. Review their files together.")
        for extra in sorted(listing.related(names) - set(names)):
            if Path(extra).suffix.lower() not in SIDE:
                raise ValueError(f"Unrecognized companion: {extra}")
            validate_name(extra)
            names.append(extra)
        return names

    def files(self, row):
        """Each entry carries a stable source snapshot and a relative target suffix."""
        source, name = row["path"], row["filename"]
        names = self.originals(row)
        entries = [(source, n, 0) for n in names]
        for index, directory in enumerate(render_dirs(source, self.developed), 1):
            self.validate_dir(directory)
            listing = self.listing(directory)
            for render in sorted(listing.by_stem.get(stem(name), ())):
                if Path(render).suffix.lower() not in {".jpg", ".jpeg", ".tif", ".tiff", ".png", ".webp", ".avif"}:
                    raise ValueError(f"Unrecognized developed file: {render}")
                if listing.tracked.get(stem(name)):
                    raise ValueError(f"Developed output is separately cataloged: {render}")
                validate_name(render)
                entries.append((directory, render, index))
        result = []
        for directory, filename, index in entries:
            src = os.path.join(directory, filename)
            result.append({"source": src, "signature": signature(src), "kind": index})
        return result

    def destinations(self, row, files, directory, new_stem=None):
        dirs = [directory, *render_dirs(directory, self.developed)]
        old_stem = os.path.splitext(row["filename"])[0]
        for item in files:
            name = os.path.basename(item["source"])
            if new_stem:
                if key(name[:len(old_stem)]) != key(old_stem):
                    raise ValueError("Cannot safely rename this companion.")
                name = new_stem + name[len(old_stem):]
            validate_name(name)
            item["target"] = os.path.join(dirs[item["kind"]], name)
        main = os.path.basename(files[0]["target"])
        names = [os.path.basename(f["target"]) for f in files if not f["kind"]]
        if len({key(f["target"]) for f in files}) < len(files):
            raise ValueError("Two files would have the same name.")
        for index, parent in enumerate(dirs):
            self.validate_dir(parent)
            if ((key(parent), stem(main)) in self.reserved or
                    self.listing(parent).occupied([main] if index else names)):
                return False
        for parent in dirs:
            self.reserved.add((key(parent), stem(main)))
        return True

    def place(self, row, record, directory, rename, desired=None):
        files = self.files(row)
        record["files"] = files
        if not self.destinations(row, files, directory, desired):
            main = files[0]
            dest = main["target"]
            if (os.path.isfile(dest) and not os.path.islink(dest)
                    and os.path.getsize(dest) == main["signature"][2]
                    and files_match(main["source"], dest)):
                return "identical", "Original bytes match. Review companions separately. Both copies kept."
            if not rename:
                return "conflict", "A filename, companion, render or catalog entry conflicts."
            base = os.path.splitext(row["filename"])[0]
            for number in range(2, 10002):
                if self.destinations(row, files, directory, f"{base}-{number}"):
                    break
            else:
                raise ValueError("No available name for this photo.")
        for item in files:
            item["root"] = self.root(os.path.dirname(item["target"]))
        record["target"] = files[0]["target"]
        record["new_pair"] = os.path.basename(files[1]["target"]) if row["companion_path"] else row["companion_path"]
        renamed = row["filename"] != os.path.basename(record["target"])
        return "ready", "Rename with companions" if renamed else "Move"
