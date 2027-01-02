"""Display user-requested work an external coordinator has yet to submit.

One optional file per catalog, documented in static/jobs/README.md. Plans
are informational. They never register jobs, execute commands or hold a
resource. The coordinator can replace or remove the file between polls.
"""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict

_MAX_BYTES = 32 * 1024


def location(database: str, catalog: int) -> Path:
    path = Path(database).resolve()
    return path.with_name(f"{path.name}.job-plans-{catalog}.json")


def _text(record: JsonDict, key: str) -> str:
    value = record[key]
    if not isinstance(value, str) or not value.strip() or len(value) > 240:
        raise ValueError(key)
    return value.strip()


def _read(path: Path) -> tuple[str, list[JsonDict]]:
    with path.open("rb") as stream:
        raw = stream.read(_MAX_BYTES + 1)
    if len(raw) > _MAX_BYTES:
        raise ValueError("Plan too large")
    data = json.loads(raw)
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError("Unknown plan format")
    # JobRunner timestamps are local ISO times, without a timezone.
    created = datetime.fromisoformat(_text(data, "created_at"))
    expires = datetime.fromisoformat(_text(data, "expires_at"))
    if created.tzinfo or expires.tzinfo or expires <= created:
        raise ValueError("Invalid plan dates")
    if not created <= datetime.now() < expires:
        return "", []
    source = _text(data, "source")
    steps = data["steps"]
    if not isinstance(steps, list) or len(steps) > 50:
        raise ValueError("Invalid plan steps")
    pending = []
    for step in steps:
        if not isinstance(step, dict) or not isinstance(step.get("match"), dict):
            raise ValueError("Invalid step")
        fields = {key: _text(step, key) for key in ("type", "title", "after")}
        if not re.fullmatch(r"[a-z0-9_-]+", fields["type"]):
            raise ValueError("Invalid job type")
        pending.append({**fields, "source": source, "match": step["match"]})
    return created.isoformat(), pending


def _submitted(step: JsonDict, kind: str, config: object) -> bool:
    if step["type"] != kind or not isinstance(config, dict):
        return False
    # A full-library review explicitly sets photos and species to null.
    # A missing key does not identify a full-library run.
    return all(key in config and config[key] == value for key, value in step["match"].items())


def snapshot(db: Database, database: str, active: list[JsonDict]) -> JsonDict:
    """Retire submitted steps even after the runner forgets a finished job."""
    catalog = db.catalog_key
    try:
        since, steps = _read(location(database, catalog))
        if not steps:
            return {"planned": []}
        for job in active:
            if job.get("workspace_id") == catalog and (job.get("started_at") or "") >= since:
                steps = [s for s in steps if not _submitted(s, job["type"], job.get("config"))]
        if steps:
            types = sorted({s["type"] for s in steps})
            for kind, raw in db.job_history.submissions_since(catalog, since, types):
                config = json.loads(raw or "{}")
                steps = [s for s in steps if not _submitted(s, kind, config)]
                if not steps:
                    break
        # The match fields can include private paths. Only return display text.
        return {"planned": [{k: v for k, v in s.items() if k != "match"} for s in steps]}
    except FileNotFoundError:
        return {"planned": []}
    except (KeyError, OSError, RecursionError, TypeError, ValueError, sqlite3.Error):
        return {"planned": [], "plans_unavailable": True}
