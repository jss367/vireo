"""Review imported photos in a running Vireo instance.

The command line only reads Vireo and writes a private run journal.
Use Review.save from Python to submit and verify a reviewed decision.
"""

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import tempfile
import time
from pathlib import Path
from urllib.parse import quote, urlencode

from vireo.file_replace import replace_file


class Deferred(RuntimeError):
    """Keep this decision pending and continue independent work."""


class Refused(Deferred):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(f"Vireo refused the request ({status}, {code})")


PAUSED = "Review paused because the library changed."
HISTORY = "Import history unavailable"
BASE = [
    "id",
    "filename",
    "path",
    "folder_id",
    "file_size",
    "file_mtime",
    "timestamp",
    "working_copy_path",
    "flag",
    "flag_note",
    "rating",
    "latitude",
    "longitude",
    "location",
    "location_status",
    "species_assignments",
]
QUALITY = ["quality_score", "sharpness", "subject_sharpness", "subject_size"]
EXTRA = ["file_hash", "reviewed_latitude", "reviewed_longitude", "location_state"]
FIELDS = {
    "flag": ["flag", "flag_note", "rating", "subject"],
    "location": [
        "latitude",
        "longitude",
        "reviewed_latitude",
        "reviewed_longitude",
        "location_status",
        "location",
        "location_state",
    ],
}


def check(condition, message="Incomplete review data"):
    if not condition:
        raise Deferred(message)


def ids(values):
    result = list(values)
    check(
        result and all(type(i) is int and 0 < i < 2**63 for i in result) and len(result) == len(set(result)),
        "Expected distinct positive photo IDs",
    )
    return result


def private_json(path, value):
    path.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
    with contextlib.ExitStack() as cleanup:
        with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, encoding="utf-8") as f:
            cleanup.callback(Path(f.name).unlink, missing_ok=True)
            json.dump(value, f, ensure_ascii=False, allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        replace_file(f.name, path)


def runtime_path():
    roots = [
        Path.home() / ".vireo",
        Path.home() / "Library/Application Support/Vireo",
        Path(os.getenv("XDG_DATA_HOME", Path.home() / ".local/share")) / "Vireo",
    ]
    if os.getenv("LOCALAPPDATA"):
        roots.append(Path(os.environ["LOCALAPPDATA"]) / "Vireo")
    files = {p.resolve() for root in roots if (p := root / "runtime.json").is_file()}
    check(len(files) == 1, "Specify the running instance's runtime.json")
    return files.pop()


class Client:
    """One local session bound to a catalog. Reuse it across review passes."""

    def __init__(self, workspace, runtime=None):
        check(type(workspace) is int and workspace > 0, "Expected a catalog key")
        self.workspace = workspace
        self.unsupported = set()
        self.expired = set()
        self.terminal = {}
        self.paused = False
        config = json.loads(Path(runtime or runtime_path()).read_text(encoding="utf-8"))
        self.port, self._token = config["port"], config["token"]
        check(
            type(self.port) is int
            and 0 < self.port <= 65535
            and isinstance(self._token, str)
            and self._token.isascii()
            and self._token.isprintable()
            and self._token.strip(),
            "Invalid runtime",
        )
        health = self.request("/api/v1/health")
        check(health.get("status") == "ok" and health.get("service", "vireo") == "vireo", "Vireo unavailable")
        self.catalog = str(Path(config["db_path"]).resolve())
        self.active()

    def request(self, path, body=None):
        if self.paused and path != "/api/catalog?include_folders=0":
            raise Deferred(PAUSED)
        check(path.startswith("/api/") and "#" not in path, "Expected a local API path")
        # HTTPConnection never follows redirects or environment proxies.
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
        try:
            headers = {"X-Vireo-Token": self._token, "Content-Type": "application/json"}
            connection.request(
                "GET" if body is None else "POST",
                path,
                None if body is None else json.dumps(body, allow_nan=False),
                headers,
            )
            response = connection.getresponse()
            raw = response.read()
            if response.status != 200:
                try:
                    error = json.loads(raw)
                except ValueError:
                    error = {}
                code = error.get("code") if isinstance(error, dict) else None
                if code == "workspace_changed":
                    self.paused = True
                    raise Deferred(PAUSED)
                raise Refused(response.status, code or "request_failed")
            return json.loads(raw)
        finally:
            connection.close()

    def active(self, wait=0):
        deadline, delay = time.monotonic() + wait, 1
        while self.request("/api/catalog?include_folders=0").get("id") != self.workspace:
            self.paused = True
            check(time.monotonic() < deadline, PAUSED)
            time.sleep(min(delay, max(0, deadline - time.monotonic())))
            delay = min(30, delay * 2)
        self.paused = False

    def probe(self, route, query="", body=None):
        if route not in self.unsupported:
            try:
                data = self.request("/api/v1/review/" + route + query, body)
            except Refused as exc:
                if exc.status not in (404, 405):
                    raise
                self.unsupported.add(route)
            else:
                check(isinstance(data, dict) and data.get("workspace_id") == self.workspace)
                return data
        return None

    def _detail(self, pid, include):
        try:
            row = self.request(f"/api/v1/photos/{pid}")
        except Refused as exc:
            if exc.status == 404:
                return None
            raise
        check(row["id"] == pid)
        if "subject" in include:
            panel = self.request(f"/api/photos/{pid}/subjects")
            check(panel["workspace_id"] == self.workspace and panel["photo_id"] == pid)
            state = {key: panel[key] for key in ("primary_detection_id", "selection", "choice_unavailable")}
            primary = next((d for d in panel["subjects"] if d["id"] == state["primary_detection_id"]), None)
            check(primary is not None or state["primary_detection_id"] is None)
            state["revision"] = primary.get("revision") if primary else None
            row["subject"] = state
        return row

    def photos(self, selection, include=()):
        """Return rows keyed by ID, unavailable IDs and the server's save guards."""
        selection = ids(selection)
        check(set(include) <= {"quality", "subject"})
        fields = BASE + (QUALITY if "quality" in include else []) + (["subject"] if "subject" in include else [])
        rows, unavailable, guards = {}, [], None
        for start in range(0, len(selection), 200):
            page = selection[start : start + 200]
            data = self.probe(
                "photos", body={"expected_workspace_id": self.workspace, "photo_ids": page, "include": list(include)}
            )
            if data is None:
                self.active()
                found = [self._detail(pid, include) for pid in page]
                self.active()
                data = {
                    "photos": [p for p in found if p],
                    "unavailable": [pid for pid, p in zip(page, found, strict=True) if p is None],
                }
            else:
                check(all(p["disk_status"] == "unchecked" for p in data["photos"]))
            if start:
                check(guards == data.get("guards"), "Vireo capabilities changed during review")
            guards = data.get("guards")
            missing = data["unavailable"]
            check(len(set(missing)) == len(missing) and set(missing) <= set(page))
            check([p["id"] for p in data["photos"]] == [i for i in page if i not in missing])
            unavailable.extend(missing)
            for photo in data["photos"]:
                keys = fields + ([] if "photos" in self.unsupported else EXTRA)
                check(set(keys) <= photo.keys(), f"Incomplete catalog fields for photo {photo['id']}")
                if "subject" in include:
                    check(
                        {"primary_detection_id", "selection", "choice_unavailable", "revision"}
                        <= photo["subject"].keys()
                    )
                rows[photo["id"]] = {key: photo[key] for key in keys}
        return rows, unavailable, guards

    def scope(self, collection):
        self.active()
        current = self.request(f"/api/collections/{collection}/photo-ids")["photo_ids"]
        self.active()
        return ids(current) if current else []

    def groups(self, collection):
        """Read saved groups, including neighbors outside the collection, and pending jobs."""
        query = urlencode({"expected_workspace_id": self.workspace, "collection_id": collection})
        result = self.probe("groups", "?" + query)
        if result is None:
            scope = self.scope(collection)
            saved = self.request("/api/pipeline/cull-results")["results"]
            jobs = self.request("/api/jobs")["active"]
            self.active()
            check(saved and scope == self.scope(collection), "Grouping unavailable")
            pending = [
                j
                for j in jobs
                if j["type"] in ("pipeline", "regroup")
                and j["status"] in ("running", "queued", "paused", "pausing")
                and j.get("workspace_id") == self.workspace
            ]
            # Cull may contain a prior import. Verify every returned neighbor in this library.
            selected = set(scope)
            groups = [e for e in saved["encounters"] if not selected.isdisjoint(e["photo_ids"])]
            members = ids(i for e in groups for i in e["photo_ids"]) if groups else []
            check(members, "Grouping unavailable")
            visible = self.request("/api/photos/ids")["photo_ids"]
            self.active()
            check(set(members) <= set(visible), "Grouping unavailable")
            result = {
                "photo_ids": scope,
                "collection_id": collection,
                "jobs": [{"id": j["id"], "status": j["status"]} for j in pending],
                "encounters": [
                    {"photo_ids": e["photo_ids"], "bursts": [{"photo_ids": b} for b in e["bursts"]]} for e in groups
                ],
                "ungrouped": sorted(selected.difference(members)),
            }
        check(result["collection_id"] == collection)
        check(not result.get("error"), "Grouping unavailable. " + result.get("reason", ""))
        check("jobs" in result and "ungrouped" in result)
        members = ids(i for e in result["encounters"] for i in e["photo_ids"])
        check(set(result["photo_ids"]).difference(members) == set(result["ungrouped"]))
        for e in result["encounters"]:
            bursts = [i for b in e["bursts"] for i in ids(b["photo_ids"])]
            check(len(bursts) == len(set(bursts)) and set(bursts) <= set(e["photo_ids"]))
        return result

    def job(self, job_id, wait=0):
        """Share terminal responses. A bounded wait stops at pause or an expired ID."""
        if job_id in self.terminal:
            return self.terminal[job_id]
        check(job_id not in self.expired, HISTORY)
        previous, delay, deadline = None, 1, time.monotonic() + wait
        while True:
            try:
                data = self.request("/api/jobs/" + quote(job_id, safe=""))
            except Refused as exc:
                if exc.status != 404:
                    raise
                self.active()  # A different catalog can also hide historical jobs.
                self.expired.add(job_id)
                raise Deferred(HISTORY) from exc
            check(data["id"] == job_id and data.get("workspace_id") in (None, self.workspace), HISTORY)
            if data["status"] in ("failed", "completed", "cancelled"):
                self.terminal[job_id] = data
                return data
            if data["status"] in ("paused", "pausing") or time.monotonic() >= deadline:
                return data
            signature = (data["status"], data.get("progress"), data.get("steps"))
            delay = min(30, delay * 2) if signature == previous else 1
            previous = signature
            time.sleep(min(delay, max(0, deadline - time.monotonic())))


def unchanged_file(old, new):
    return bool(
        old.get("file_hash")
        and old.get("file_size") is not None
        and old.get("file_mtime") is not None
        and all(old.get(k) == new.get(k) for k in ("file_hash", "file_size", "file_mtime", "timestamp", "filename"))
    )


def group_list(snapshot):
    return [g for e in snapshot["encounters"] for g in [e, *e["bursts"]]]


def check_groups(snapshot, used, targets):
    if snapshot["jobs"]:
        raise Deferred("Waiting on grouping jobs " + str(snapshot["jobs"]))
    current = group_list(snapshot)
    check(
        all(g in current for g in used) and set(targets) <= {i for g in used for i in g["photo_ids"]},
        "Grouping changed. Review these frames again.",
    )


def receipt_fields(value):
    """Keep nested failures and evidence without copying credentials from job settings."""
    if isinstance(value, dict):
        return {
            k: receipt_fields(v)
            for k, v in value.items()
            if not any(secret in k.lower() for secret in ("password", "token", "secret", "api_key", "authorization"))
        }
    if isinstance(value, list):
        return [receipt_fields(v) for v in value]
    return value


class Review:
    """Resumable review of one import. Use a single writer per run folder."""

    def __init__(self, client, folder, import_id, collection, selection):
        check(type(collection) is int and collection > 0 and import_id, "Expected the import and collection IDs")
        self.api, self.folder, self.collection = client, Path(folder) / "catalog-review", collection
        self.ids = sorted(ids(selection))
        self.context = dict(
            catalog=client.catalog, workspace=client.workspace, import_id=import_id, collection=collection, ids=self.ids
        )
        self.key = hashlib.sha256(json.dumps(self.context, sort_keys=True).encode()).hexdigest()
        path = self.folder / "scope.json"
        if path.exists():
            check(json.loads(path.read_text(encoding="utf-8")) == self.context, HISTORY)
        else:
            private_json(path, self.context)
        self.verified_jobs = {}
        self.baseline = self.folder / "baseline.json"
        self.events = self.folder / "decisions.jsonl"
        self.expected = {}
        self.flag_metadata = {}
        self.pending, self.reviewed, self.dependencies = {}, set(), {}
        if self.baseline.exists():
            self.expected = {int(k): v for k, v in json.loads(self.baseline.read_text(encoding="utf-8")).items()}
        if self.events.exists():
            with self.events.open(encoding="utf-8") as f:
                for line in f:
                    self._apply(json.loads(line))

    def start(self):
        """Capture the original catalog state once, without inspecting files on disk."""
        check(not self.baseline.exists(), "Baseline already recorded. Reconcile the existing run.")
        scope = set(self.api.scope(self.collection))
        rows, missing, _ = self.api.photos(self.ids)
        private_json(self.baseline, rows)
        self.expected = rows
        return {
            "checked": len(rows),
            "unavailable": missing,
            "added": sorted(scope.difference(self.ids)),
            "removed": sorted(set(self.ids) - scope),
            "disk_status": "unchecked",
        }

    def _apply(self, event):
        for pid in event["ids"]:
            key = (event["kind"], pid)
            if event["status"] == "reconsidered":
                self.pending.pop(key, None)
                if event["kind"] == "flag":
                    self.reviewed.discard(pid)
            elif event["status"] == "verified":
                self.pending.pop(key, None)
                row = event["after"][str(pid)]
                keys = {"flag": FIELDS["flag"], "location": FIELDS["location"], "species": ["species_assignments"]}.get(
                    event["kind"], []
                )
                self.expected.setdefault(pid, {}).update({k: row[k] for k in keys if k in row})
                self.dependencies[key] = event.get("groups", [])
                if event["kind"] == "flag":
                    self.reviewed.add(pid)
                    self.flag_metadata[pid] = {
                        k: row[k] for k in ("location", "location_state", "species_assignments") if k in row
                    }
            else:
                self.pending[key] = event

    def record(self, kind, selection, evidence, status, *, after=None, groups=(), **details):
        """Append evidence to the local journal without writing to Vireo."""
        targets = ids(selection)
        check(
            kind in ("flag", "location", "species") and set(targets) <= set(self.ids) and bool(evidence),
            "Check scope and record evidence",
        )
        event = dict(
            kind=kind,
            ids=targets,
            evidence=evidence,
            status=status,
            groups=groups,
            after={str(i): after[i] for i in targets} if after else {},
            time=time.time(),
            **details,
        )
        if status == "verified":
            required = {
                "flag": ("flag", "rating", "flag_note", "subject"),
                "location": ("location", "location_status"),
                "species": ("species_assignments",),
            }[kind]
            check(after and all(after[i]["id"] == i and set(required) <= after[i].keys() for i in targets))
        with os.fdopen(os.open(self.events, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600), "a") as f:
            f.write(json.dumps(event, allow_nan=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self._apply(json.loads(json.dumps(event)))

    def reconsider(self, kind, targets, evidence):
        """Only after independently resolving any prior uncertain outcome."""
        check(evidence and all((kind, i) in self.pending for i in targets))
        self.record(kind, targets, evidence, "reconsidered")

    def job(self, job_id, wait=0):
        """Historical receipts are usable only for the original, still identifiable files."""
        path = self.folder / ("job-" + hashlib.sha256(job_id.encode()).hexdigest() + ".json")
        if job_id in self.verified_jobs:
            return self.verified_jobs[job_id]
        if path.exists():
            receipt = json.loads(path.read_text(encoding="utf-8"))
            check(receipt["scope"] == self.key and receipt["job"]["id"] == job_id, HISTORY)
            check(not receipt.get("expired"), HISTORY)
            rows, missing, _ = self.api.photos(self.ids)
            identity = receipt["identity"]
            check(not missing and all(unchanged_file(identity.get(str(i), {}), rows[i]) for i in self.ids), HISTORY)
            self.verified_jobs[job_id] = {**receipt["job"], "historical": True}
            return self.verified_jobs[job_id]
        try:
            job = self.api.job(job_id, wait)
        except Deferred:
            if job_id in self.api.expired:
                private_json(path, {"scope": self.key, "job": {"id": job_id}, "expired": True})
            raise
        if job["status"] in ("completed", "failed", "cancelled"):
            check(self.baseline.exists(), "Record the original catalog baseline first")
            if job_id == self.context["import_id"]:
                result = job.get("result") or {}
                check(
                    sorted(result.get("photo_ids", [])) == self.ids and result.get("collection_id") == self.collection,
                    HISTORY,
                )
            keys = (
                "id",
                "type",
                "status",
                "result",
                "steps",
                "errors",
                "error_count",
                "parent_job_id",
                "workspace_id",
                "started_at",
                "finished_at",
                "historical",
            )
            identity = {
                i: {k: row.get(k) for k in ("filename", "timestamp", "file_hash", "file_size", "file_mtime")}
                for i, row in self.expected.items()
            }
            private_json(
                path,
                {"scope": self.key, "job": receipt_fields({k: job[k] for k in keys if k in job}), "identity": identity},
            )
            self.verified_jobs[job_id] = job
        return job

    def _metadata_changes(self, pid, previous, row, diff):
        """Report first assignments from other routes without verifying them.

        A flag receipt also records what the reviewer saw. Later changes to
        that observation, GPS reviews and explicit decisions still conflict.
        """
        snapshot = self.flag_metadata.get(pid, {})
        additions = set()
        location_fields = {"location", "location_state", "location_status"}
        for kind, fields in (("species", {"species_assignments"}), ("location", location_fields)):
            if (kind, pid) in self.dependencies or (kind, pid) in self.pending:
                continue
            # A deletion can restore the empty baseline while disagreeing
            # with a previously observed assignment in the flag receipt.
            revised = {k for k in fields & snapshot.keys() if k not in row or row[k] != snapshot[k]}
            if revised:
                diff.update(revised)
                continue
            changed = fields & diff
            if not changed or not changed <= row.keys():
                continue
            if kind == "species":
                if previous.get("species_assignments") == [] and row.get("species_assignments"):
                    additions.update(changed)
            elif previous.get("location") is None and row.get("location"):
                before = dict(previous.get("location_state") or {})
                after = dict(row.get("location_state") or {})
                first_link = not before.pop("links", []) and after.pop("links", []) and before == after
                legacy = "location_state" not in previous and "location_state" not in row
                if first_link or legacy:
                    additions.update(changed - {"location_status"})
                    # Only the status derived from a first keyword location;
                    # GPS-based status changes remain conflicts.
                    if previous.get("location_status") == "none" and row.get("location_status") == "assigned":
                        additions.add("location_status")
        return diff - additions, additions

    def reconcile(self, moves=()):
        """Moves are separately verified (photo ID, previous path, new path) triples."""
        check(self.baseline.exists(), "Missing baseline")
        include = ["subject"] if any("subject" in row for row in self.expected.values()) else []
        # Clears a pause left by workspace_changed once the client reconnects to the original catalog.
        self.api.active()
        rows, missing, _ = self.api.photos(self.ids, include)
        scope = set(self.api.scope(self.collection))
        moves = set(moves)
        changes, transferred, additions = {}, [], {}
        for pid, row in rows.items():
            previous = self.expected.get(pid)
            if previous is None:
                changes[pid] = ["missing baseline"]
                continue
            diff = {k for k in previous if k not in row or previous[k] != row[k]}
            diff, external = self._metadata_changes(pid, previous, row, diff)
            if external:
                additions[pid] = sorted(external)
            if (
                diff
                and diff <= {"folder_id", "path"}
                and unchanged_file(previous, row)
                and (pid, previous["path"], row["path"]) in moves
            ):
                transferred.append(pid)
            elif diff:
                changes[pid] = sorted(diff)
        if any(self.dependencies.values()):
            try:
                current = self.api.groups(self.collection)
                available = {json.dumps(g, sort_keys=True) for g in group_list(current)}
                for (_, pid), used in self.dependencies.items():
                    if used and (current["jobs"] or any(json.dumps(g, sort_keys=True) not in available for g in used)):
                        changes.setdefault(pid, []).append("grouping changed or pending")
            except Deferred as exc:
                for (_, pid), used in self.dependencies.items():
                    if used:
                        changes.setdefault(pid, []).append(str(exc))
        removed = set(self.ids) - scope
        conflicts = set(changes) | set(missing) | removed | {i for _, i in self.pending}
        completed = self.reviewed - conflicts
        return {
            "checked": len(rows),
            "reviewed": len(completed),
            "remaining": sorted(set(self.ids) - completed),
            "unavailable": missing,
            "changed": changes,
            "unverified_metadata_additions": additions,
            "transferred": transferred,
            "added": sorted(scope.difference(self.ids)),
            "removed": sorted(removed),
            "conflicts": {i: self.expected.get(i, {}).get("filename") for i in sorted(conflicts)},
            "pending": [{"kind": k, "id": i, "reason": e["status"]} for (k, i), e in self.pending.items()],
            "disk_status": "unchecked",
            "archive_delivery": "unchecked",
            "sidecars": "unchecked",
        }

    def _preflight(self, kind, targets, before, groups, include):
        """Recheck the evidence and build guards from the original observation."""
        live, missing, guards = self.api.photos(targets, include)
        check(not missing, "A reviewed photo is unavailable")
        for i in targets:
            original = self.expected[i]
            check(
                all(
                    original.get(k) == live[i].get(k)
                    for k in ("filename", "file_size", "file_mtime", "timestamp", "file_hash")
                ),
                f"Recheck the identity of photo {i}",
            )
            if original.get("path") != live[i]["path"]:
                check(unchanged_file(original, live[i]), f"Verify the move of photo {i}")
            check(
                all(key in before[i] and live[i][key] == before[i][key] for key in live[i]),
                f"Review changed for photo {i}",
            )
        if groups:
            snapshot = self.api.groups(self.collection)
            check_groups(snapshot, groups, targets)
            scope = snapshot["photo_ids"]
        else:
            scope = self.api.scope(self.collection)
        check(set(targets) <= set(scope), "Photo left the reviewed collection")
        check(
            guards and guards.get("version") == 1 and guards.get(kind) == FIELDS[kind],
            "Save checks unavailable. Review the older-version workflow.",
        )
        observed = {
            "workspace_id": self.api.workspace,
            "collection_id": self.collection,
            "version": 1,
            "photos": {str(i): {key: before[i][key] for key in FIELDS[kind]} for i in targets},
        }
        if groups:
            check(all(g.get("digest") for g in groups), "Group checks unavailable")
            observed["groups"] = [g["digest"] for g in groups]
        return live, observed

    def _edit_request(self, kind, targets, before, decision, observed):
        body = {**decision, "observed_review": observed}
        if len(targets) > 1:
            path = "/api/batch/" + kind
            body["photo_ids"] = targets
        else:
            path = f"/api/photos/{targets[0]}/{kind}"
        if kind == "flag":
            path = path.replace("/api/", "/api/v1/")
            body["observed_workspace_id"] = self.api.workspace
            if len(targets) == 1:
                body["observed_flag"] = before[targets[0]]["flag"]
            else:
                body["observed_flags"] = {str(i): before[i]["flag"] for i in targets}
        elif "name" in decision:
            path += "/text"
        return path, body

    def save(self, kind, before, decision, evidence, *, groups=(), retry=False):
        """Apply one reviewed flag or named location. Never replay an ambiguous write."""
        targets = ids(before)
        check(set(targets) <= set(self.ids) and kind in FIELDS and evidence, "Check the reviewed scope")
        check(not groups or kind == "flag", "Only flag edits support grouping checks")
        check(all(i in self.expected and before[i]["id"] == i for i in targets), "Missing baseline")
        if kind == "flag":
            check(
                set(decision) == {"flag", "source", "reason"}
                and decision["source"].strip()
                and decision["reason"].strip()
                and decision["flag"] in ("flagged", "rejected")
            )
            check(
                all(p["flag"] == "none" and not p["subject"]["choice_unavailable"] for p in before.values()),
                "Preserve existing flags and unavailable subject choices",
            )
        else:
            check(set(decision) in ({"name"}, {"place_id"}, {"keyword_id"}), "Expected one reviewed place")
            if "name" in decision:
                # The location text routes save the stripped name, so submit and verify that value.
                check(isinstance(decision["name"], str) and decision["name"].strip(), "Expected a place name")
                decision = {"name": decision["name"].strip()}
        options = dict(before=before, decision=decision, groups=groups)
        attempts = 0
        for pid in targets:
            pending = self.pending.get((kind, pid))
            if pending:
                check(
                    retry
                    and pending["status"] in ("workspace_busy", "grouping_busy")
                    and time.time() >= pending["retry_after"]
                    and pending["decision"] == decision
                    and pending["before"] == {str(i): p for i, p in before.items()}
                    and pending["groups"] == list(groups),
                    "Resolve the pending decision before another write",
                )
                attempts = max(attempts, pending["attempts"])
        include = ["subject"] if kind == "flag" else []
        try:
            live, observed = self._preflight(kind, targets, before, groups, include)
        except Deferred as exc:
            self.record(kind, targets, evidence, str(exc), **options)
            raise
        path, body = self._edit_request(kind, targets, before, decision, observed)
        self.record(kind, targets, evidence, "outcome uncertain", **options)
        try:
            # After a lost acknowledgment, read back the result without replaying the write.
            with contextlib.suppress(OSError, http.client.HTTPException, ValueError):
                self.api.request(path, body)
        except Refused as exc:
            if exc.status == 409 and exc.code in ("workspace_busy", "grouping_busy"):
                self.record(
                    kind,
                    targets,
                    evidence,
                    exc.code,
                    attempts=attempts + 1,
                    retry_after=time.time() + min(60, 2 ** min(attempts, 6)),
                    **options,
                )
            elif 400 <= exc.status < 500:
                self.record(kind, targets, evidence, str(exc), **options)
            raise
        except Deferred as exc:
            self.record(kind, targets, evidence, str(exc), **options)
            raise
        after, missing, _ = self.api.photos(targets, include)
        check(not missing, "Outcome uncertain. Missing photos after save.")
        edited = {"flag", "flag_note"} if kind == "flag" else {"location", "location_state", "location_status"}
        for i in targets:
            row = after[i]
            if kind == "flag":
                note = row["flag_note"] or {}
                check(
                    row["flag"] == decision["flag"]
                    and all(note.get(k) == decision[k].strip() for k in ("source", "reason")),
                    "Flag or attribution could not be verified",
                )
            else:
                check(
                    row["location"] and all(row["location"].get(k) == v for k, v in decision.items()),
                    "Location could not be verified",
                )
            check(
                all(row[k] == live[i][k] for k in row if k not in edited),
                "Concurrent edit during save. Check the committed result.",
            )
        self.record(kind, targets, evidence, "verified", after=after, **options)
        return after


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "reconcile", "groups", "job"])
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--catalog-key", "--workspace", dest="catalog_key", type=int, required=True,
                        help="Catalog key returned as id by /api/catalog")
    parser.add_argument("--collection", type=int, required=True)
    parser.add_argument("--import-id", required=True)
    parser.add_argument("--ids", type=Path, required=True, help="JSON array of original photo IDs")
    parser.add_argument("--runtime", type=Path)
    parser.add_argument("--job-id")
    parser.add_argument("--wait", type=int, default=0)
    args = parser.parse_args()
    api = Client(args.catalog_key, args.runtime)
    run = Review(api, args.run, args.import_id, args.collection, json.loads(args.ids.read_text(encoding="utf-8")))
    if args.action == "start":
        result = run.start()
    elif args.action == "reconcile":
        result = run.reconcile()
    elif args.action == "groups":
        data = api.groups(args.collection)
        private_json(run.folder / "groups.json", data)
        result = {"encounters": len(data["encounters"]), "ungrouped": data["ungrouped"], "jobs": data["jobs"]}
    else:
        data = run.job(args.job_id or args.import_id, wait=args.wait)
        result = {key: data.get(key) for key in ("id", "status", "historical", "error_count")}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (Deferred, OSError, http.client.HTTPException, KeyError, ValueError, TypeError) as problem:
        raise SystemExit(
            str(problem)
            if isinstance(problem, Deferred)
            else "Review unavailable. Check Vireo, the run files and the response format."
        ) from None
