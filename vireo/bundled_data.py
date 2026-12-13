"""Read required JSON resources shipped alongside Vireo's Python modules."""

import json
from pathlib import Path


def _unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate key {key!r}")
        result[key] = value
    return result


def load_bundled_json(filename: str):
    path = Path(__file__).parent / "data" / filename
    try:
        return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_keys)
    except ValueError as exc:
        raise ValueError(f"Invalid bundled data in {filename}: {exc}") from exc
