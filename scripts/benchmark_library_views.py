#!/usr/bin/env python3
"""Measure Library pages, including both date orders and Cull, in a temporary catalog.

Report measurements without latency thresholds. No originals, thumbnails, visual
models, or network drives are needed. Run from a fresh process to isolate settings.
"""

import argparse
import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "vireo"))


def seed(path, count):
    import config  # noqa: F401  (install the settings provider)
    from db import Database

    with Database(path) as db:
        conn = db.conn
        # Ten years with 100 folders each, including offline drives.
        conn.executemany(
            "INSERT INTO folders(id,name,path,status) VALUES (?,?,?,?)",
            ((i, str(i), f"/synthetic/{i}", "missing" if i % 10 == 0 else "ok") for i in range(1, 1001)),
        )
        conn.executemany(
            "INSERT INTO workspace_folders(workspace_id,folder_id) VALUES (?,?)",
            [(db.catalog_key, i) for i in range(1, 1001)],
        )
        conn.executemany(
            "INSERT INTO keywords(id,name,type,place_id) VALUES (?,?,'location',?)",
            [(980001, "Brazil", "br")] + [(980001 + i, f"Location {i}", str(i)) for i in range(1, 10)],
        )
        conn.executemany(
            "INSERT INTO keywords(id,name,type,is_species) VALUES (?,?,'taxonomy',1)",
            ((990001 + i, f"Bird {i}") for i in range(1000)),
        )
        conn.execute(
            """WITH RECURSIVE idx(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM idx WHERE i+1 < :n)
               INSERT INTO photos(id,folder_id,filename,timestamp,extension,file_size,file_mtime,rating,
                                  mask_path,quality_score)
               SELECT i+1, 1+i*1000/:n, printf('IMG_%07d.CR3',i),
                      strftime('%Y-%m-%dT%H:%M:%S','2017-01-01','+'||(i*10/:n)||' years',
                               '+'||((i/20*200 % :n)*31500000/:n)||' seconds'),
                      '.cr3', 35000000, 1, (i/37)%6, CASE WHEN i%3=0 THEN 'mask' END,
                      CASE WHEN i%5=0 THEN 0.8 END FROM idx""",
            {"n": count},
        )
        conn.execute("UPDATE folders SET photo_count=(SELECT count(*) FROM photos WHERE folder_id=folders.id)")
        conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) SELECT id,980001+(folder_id-1)/10%10 FROM photos")
        conn.execute(
            """INSERT INTO photo_keywords(photo_id,keyword_id)
               SELECT id,990001+CASE WHEN ((id-1)/20)%7=0 THEN 0 ELSE ((id-1)/20)%1000 END
               FROM photos WHERE id%5<>0"""
        )
        db.commit()
    return list(range(901, 1001))


def measure(client, year, repeats):
    library = {"kind": "library"}
    dates = {"dates": {"id": "2026", "op": "under"}}
    trip = {**dates, "places": {"id": "place:br", "op": "under"}}
    results = {}

    def read(name, choices, *, source=library, tool="browse", **options):
        view = {"version": 1, "source": source, "choices": choices}
        durations = []
        for _ in range(repeats):
            started = time.perf_counter()
            response = client.post("/api/library/resolve", json={"view": view, "tool": tool, "size": 80, **options})
            data = response.get_json()
            durations.append(round((time.perf_counter() - started) * 1000, 1))
            if response.status_code != 200:
                raise RuntimeError(f"{name} failed with HTTP {response.status_code}")
        results[name] = {"photos": data["total"], "milliseconds": durations}
        return data

    read("newest", {})
    oldest = read("oldest", {}, sort="date")
    cull = read("cull_oldest", {}, tool="review", review_tool="cull", sort="date")
    if cull["photos"] != oldest["photos"]:
        raise RuntimeError("Cull and Browse disagree on the oldest photos")
    if cull["cull"] != {"masks": (cull["total"] + 2) // 3, "scored": (cull["total"] + 4) // 5}:
        raise RuntimeError("Cull coverage does not match the seeded library")
    read("switch_to_cull", {}, tool="review", review_tool="cull", sort="date", anchor=oldest["photos"][0]["id"])
    read("keywords", {}, tool="keywords")
    read("map", {}, tool="map")
    read("dashboard", {}, tool="dashboard")
    automatic = read("year", dates)
    explicit = read("year_folders", {"folders": {"op": "under", "id": year}})
    if any(automatic[key] != explicit[key] for key in ("total", "available", "photos")):
        raise RuntimeError("The date and folder views disagree on totals or the first page")
    read("trip", trip)
    read("trip_highlights", trip, tool="highlights")
    read("library_highlights", {}, tool="highlights")
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--photos", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.photos, args.repeats) < 1:
        parser.error("Provide a positive photo count and repeat count")
    with tempfile.TemporaryDirectory(prefix="vireo-library-views-") as tmp:
        os.environ.update(HOME=tmp, VIREO_DISABLE_BROWSER_AUTH="1", VIREO_DISABLE_STARTUP_BACKFILL_TIMERS="1")
        path = os.path.join(tmp, "catalog.db")
        thumbs = os.path.join(tmp, "thumbnails")
        os.mkdir(thumbs)
        year = seed(path, args.photos)
        from app import create_app

        client = create_app(db_path=path, thumb_cache_dir=thumbs).test_client()
        print(json.dumps(measure(client, year, args.repeats), indent=2))


if __name__ == "__main__":
    main()
