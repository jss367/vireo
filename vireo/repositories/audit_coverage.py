"""Versioned photo checks. The same freshness predicate drives Dates, Audit and the runner."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from typing import Any

from repositories.effective_config import active_effective_config
from repositories.location_picks import picks_in_force
from settings_source import config_value

# Append a user-facing explanation when the meaning of a check changes.
# The position is its permanent version. Never reorder or remove entries.
RULES = {
    "drift": ("Compare catalog keywords with XMP sidecars.",),
    "orphans": ("Look for missing originals in reachable folders.",),
    "subjects": ("Check retained subjects, predictions, masks and measurements.",
                 "Check the animal the species models agree on instead of scenery they cannot name."),
    "clocks": ("Compare camera times, time zones and location evidence across shoots.",),
    "gps": ("Look for implausible changes in position between shots.",
            "Compare each position in an outing on foot with the walk as a whole.",
            "Look for a position the camera kept repeating long after it was recorded."),
}
# The only checks documented by unversioned batch dates. A newly added
# check has never run on those photos, even when they have a legacy date.
LEGACY_CHECKS = {"drift", "orphans", "subjects", "clocks", "gps"}


def version(check: str) -> int | None:
    return len(RULES[check]) if check in RULES else None


def _revision(kind: str, target: str, scope: str = "''") -> str:
    return f"COALESCE((SELECT revision FROM audit_evidence WHERE kind='{kind}' AND target={target} AND scope={scope}),0)"


def subject_settings(config: dict[str, Any]) -> str:
    return json.dumps([config_value(config, "detector_confidence"), picks_in_force(config),
                       config_value(config, "keyword_case")])


# Include the folder identity as well as its revision. Otherwise a move
# between folders with different counter values could match an old stamp.
_FILE = f"p.folder_id, {_revision('files', 'p.id')}, {_revision('folder', 'p.folder_id')}"
EVIDENCE = {
    "drift": f"json_array({_FILE}, {_revision('drift', 'p.id')})",
    "orphans": f"json_array({_FILE})",
    "gps": f"json_array(p.folder_id, {_revision('gps', 'p.folder_id', '{scope}')})",
    "clocks": _revision("clocks", "0", "{scope}"),
    "subjects": _revision("subjects", "0", "{scope}"),
}


def _current(name: str, alias: str) -> str:
    setting = f" AND {alias}.settings=?" if name == "subjects" else ""
    evidence = EVIDENCE[name].format(scope=f"{alias}.scope")
    return f"{alias}.version={version(name)} AND {alias}.evidence={evidence}{setting}"


def date_coverage(query: str) -> str:
    """One row per photo. A complete fixed review counts in Dates too.

    Never combine parts of unrelated reviews to infer a full pass.
    """
    clauses = " ".join(f"WHEN '{name}' THEN {_current(name, 'a')}" for name in RULES)
    return f"""
        SELECT id, timestamp, MAX(current) AS audited, MAX(latest) AS latest FROM (
            SELECT p.id, p.timestamp, COUNT(*) FILTER (
                WHERE CASE a.check_name {clauses} ELSE 0 END)={len(RULES)} AS current,
                COALESCE(MAX(a.ran_at), l.ran_at) AS latest
            FROM ({query}) p LEFT JOIN photo_audit_checks a ON a.photo_id=p.id
            LEFT JOIN photo_audit_coverage l ON l.photo_id=p.id GROUP BY p.id, a.scope
        ) GROUP BY id
    """


class AuditCoverage:
    def __init__(self, conn: sqlite3.Connection, workspace_id: Callable[[], int]) -> None:
        self.conn = conn
        self.workspace_id = workspace_id

    def _settings(self) -> str:
        return subject_settings(active_effective_config(self.conn, self.workspace_id))

    def summary(self, review: str | None) -> dict[str, Any]:
        """Count each photo once per check in this exact scope, even after report pruning.

        Use indexed lookups and accumulate all counts in one pass. Expanding
        every photo to five rows and sorting them makes large summaries slow.
        """
        counts = ["COUNT(*) AS total"]
        joins = []
        for name in RULES:
            alias = f"c_{name}"
            joins.append(f"""LEFT JOIN photo_audit_checks {alias} ON {alias}.photo_id=p.id
                AND {alias}.scope=? AND {alias}.check_name='{name}'""")
            counts.extend([
                f"COUNT({alias}.version) AS {name}_recorded",
                f"COUNT(*) FILTER (WHERE {alias}.version IS NULL AND l.ran_at IS NOT NULL) AS {name}_legacy",
                f"COUNT(*) FILTER (WHERE {alias}.version!={version(name)}) AS {name}_old",
                f"COUNT(*) FILTER (WHERE {_current(name, alias)}) AS {name}_current",
                f"MIN({alias}.version) AS {name}_oldest",
            ])
        row = self.conn.execute(f"""
            SELECT {", ".join(counts)}
            FROM photo_workspace_visibility v JOIN photos p ON p.id=v.photo_id
            JOIN folders f ON f.id=p.folder_id LEFT JOIN photo_audit_coverage l ON l.photo_id=p.id
            {" ".join(joins)}
            WHERE v.workspace_id=? AND f.status IN ('ok','partial')
        """, (self._settings(), *([review or ""] * len(RULES)), self.workspace_id())).fetchone()
        result = {}
        for name, history in RULES.items():
            current, recorded = row[name + "_current"], row[name + "_recorded"]
            old = row[name + "_old"]
            legacy = row[name + "_legacy"] if name in LEGACY_CHECKS else 0
            result[name] = dict(
                version=len(history), description=history[-1], current=current,
                changes=list(history[row[name + "_oldest"]:]) if old else [],
                never=row["total"] - recorded - legacy, legacy=legacy, rules_changed=old,
                evidence_changed=recorded - current - old, outstanding=row["total"] - current,
            )
        return result

    def outstanding(self, review: str | None, check: str, after: int) -> dict[str, Any]:
        """A bounded list of the available photos counted in this check's summary."""
        args: list[Any] = [check, review or "", self.workspace_id(), after]
        if check == "subjects":
            args.append(self._settings())
        legacy = "l.ran_at" if check in LEGACY_CHECKS else "NULL"
        rows = self.conn.execute(f"""
            SELECT p.id, p.filename, f.path AS folder, a.version, COALESCE(a.ran_at, {legacy}) AS ran_at
            FROM photo_workspace_visibility v JOIN photos p ON p.id=v.photo_id
            JOIN folders f ON f.id=p.folder_id LEFT JOIN photo_audit_coverage l ON l.photo_id=p.id
            LEFT JOIN photo_audit_checks a ON a.photo_id=p.id AND a.check_name=? AND a.scope=?
            WHERE v.workspace_id=? AND p.id>? AND f.status IN ('ok','partial')
                AND ({_current(check, "a")}) IS NOT TRUE
            ORDER BY p.id LIMIT 51
        """, args).fetchall()
        return {"photos": [dict(row) for row in rows[:50]], "next": rows[49]["id"] if len(rows) > 50 else None}

    def start(self) -> None:
        """Freeze job membership once. Late imports never receive completion stamps."""
        self.conn.execute("""CREATE TEMP TABLE audit_scope(
            id INTEGER PRIMARY KEY, folder_id INTEGER, filename TEXT)""")
        self.conn.execute("""
            INSERT INTO audit_scope SELECT p.id, p.folder_id, p.filename
            FROM photo_workspace_visibility v JOIN photos p ON p.id=v.photo_id
            JOIN folders f ON f.id=p.folder_id
            WHERE v.workspace_id=? AND f.status IN ('ok','partial')
        """, (self.workspace_id(),))
        self.conn.execute("""CREATE TEMP TABLE audit_targets(
            id INTEGER PRIMARY KEY, folder_id INTEGER, evidence BLOB, settings TEXT)""")

    def target_folders(self) -> list[str]:
        return [row[0] for row in self.conn.execute("""
            SELECT path FROM folders WHERE id IN (SELECT folder_id FROM temp.audit_targets)
        """)]

    def stage(self, check: str, review: str | None, previous: str | None = None) -> None:
        """Snapshot input revisions *before* the scan, outside its filesystem reads."""
        self.conn.execute("DELETE FROM temp.audit_targets")
        scope = review or ""
        for kind in {"drift": ("files", "folder", "drift"), "orphans": ("files", "folder")}.get(check, (check,)):
            if kind in ("subjects", "clocks"):
                self.conn.execute("INSERT OR IGNORE INTO audit_evidence(kind,target,scope) VALUES (?,0,?)", (kind, scope))
            else:
                column = "folder_id" if kind in ("folder", "gps") else "id"
                self.conn.execute(f"""INSERT OR IGNORE INTO audit_evidence(kind,target,scope)
                    SELECT ?, {column}, ? FROM temp.audit_scope""", (kind, scope if kind == "gps" else ""))
        settings = self._settings() if check == "subjects" else None
        pending = ""
        params = [settings, scope, check]
        if previous:
            # A direct API scan can be newer than the last saved job report.
            # Read those rows again instead of restoring obsolete findings.
            pending = f" AND (({_current(check, 'a')}) IS NOT TRUE OR a.ran_at>?)"
            if check == "subjects":
                params.append(settings)
            params.append(previous)
        self.conn.execute(f"""
            INSERT INTO temp.audit_targets
            SELECT p.id, p.folder_id, {EVIDENCE[check].format(scope='ctx.token')}, ?
            FROM temp.audit_scope s JOIN photos p ON p.id=s.id AND p.folder_id=s.folder_id AND p.filename=s.filename
            JOIN folders f ON f.id=p.folder_id
            CROSS JOIN (SELECT ? AS token) ctx
            LEFT JOIN photo_audit_checks a ON a.photo_id=p.id AND a.check_name=? AND a.scope=ctx.token
            WHERE f.status IN ('ok','partial'){pending}
        """, params)

    def carried_ids(self, ids: list[int], *, folders: bool) -> set[int]:
        """Keep old findings only for still-in-scope photos or folders omitted from this pass."""
        column = "folder_id" if folders else "id"
        return {row[0] for row in self.conn.execute(f"""
            SELECT {column} FROM temp.audit_scope WHERE {column} IN (SELECT value FROM json_each(?))
            EXCEPT SELECT {column} FROM temp.audit_targets
        """, (json.dumps(ids),))}

    def complete(self, check: str, review: str | None, ran_at: str, unchecked: list[str]) -> None:
        """Publish with the report. Concurrent edits must never receive a fresh stamp."""
        if unchecked:
            # The folder health monitor may not have noticed a disconnection
            # yet. A prior successful scan cannot vouch for those files now.
            self.conn.execute("""
                UPDATE audit_evidence SET revision=revision+1 WHERE kind='folder' AND target IN (
                    SELECT id FROM folders WHERE path IN (SELECT value FROM json_each(?)))
            """, (json.dumps(unchecked),))
        self.conn.execute(f"""
            INSERT INTO photo_audit_checks(photo_id,scope,check_name,version,ran_at,evidence,settings)
            SELECT t.id, ?, ?, ?, ?, t.evidence, t.settings
            FROM temp.audit_targets t JOIN temp.audit_scope s ON s.id=t.id
            JOIN photos p ON p.id=t.id AND p.folder_id=s.folder_id AND p.filename=s.filename
            JOIN folders f ON f.id=p.folder_id
            JOIN photo_workspace_visibility v ON v.photo_id=p.id AND v.workspace_id=?
            WHERE f.status IN ('ok','partial') AND f.path NOT IN (SELECT value FROM json_each(?))
                AND t.evidence={EVIDENCE[check].format(scope='?1')}
            ON CONFLICT(photo_id,scope,check_name) DO UPDATE SET
                version=excluded.version, ran_at=excluded.ran_at, evidence=excluded.evidence,
                settings=excluded.settings
        """, (review or "", check, version(check), ran_at, self.workspace_id(), json.dumps(unchecked)))
