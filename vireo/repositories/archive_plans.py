"""Private, catalog-backed archive plans. Only server-created paths are executable."""

import json
import os
import secrets
import time


class Journal:
    def __init__(self, conn, workspace, transaction):
        self.transaction = transaction
        self.conn = conn
        self.workspace = workspace

    def save(self, options, records, summary, parent=None):
        pid = secrets.token_hex(16)
        with self.transaction():
            self.conn.execute("INSERT INTO archive_plans VALUES (?,?,?,?,?,'review',?,NULL)", (
                pid, self.workspace, time.time(), json.dumps(options), json.dumps(summary), parent))
            self.conn.executemany("INSERT INTO archive_items VALUES (?,?,?,?,?,?,NULL)", (
                (pid, r["id"], r["source"], r["target"], r["status"], json.dumps(r))
                for r in records))
        return pid

    def get(self, pid):
        row = self.conn.execute(
            "SELECT * FROM archive_plans WHERE workspace=? AND id=?", (self.workspace, pid)).fetchone()
        if row is None:
            raise ValueError("This plan is unavailable in this workspace.")
        return self.describe(row)

    def describe(self, row):
        plan = dict(row)
        plan["summary"] = json.loads(plan["summary"])
        plan["options"] = json.loads(plan["options"])
        plan["moved"] = self.conn.execute(
            "SELECT count(*) FROM archive_items WHERE plan=? AND status='moved'", (row["id"],)).fetchone()[0]
        return plan

    def history(self):
        return [self.describe(r) for r in self.conn.execute(
            "SELECT * FROM archive_plans WHERE workspace=? ORDER BY created DESC", (self.workspace,))]

    def page(self, pid, status, search, page, directory, compare=None):
        plan = self.get(pid)
        plan["options"].pop("photos", None)
        where, args = "plan=?", [pid]
        if status:
            where += " AND status=?"
            args.append(status)
        if search:
            where += " AND (instr(lower(source),lower(?)) OR instr(lower(target),lower(?)))"
            args += [search, search]
        if directory:
            where += " AND instr(target,?)=1"
            args.append(os.path.join(directory, ""))
        count = self.conn.execute(f"SELECT count(*) FROM archive_items WHERE {where}", args).fetchone()[0]
        rows = self.conn.execute(
            f"SELECT record,status FROM archive_items WHERE {where} ORDER BY photo LIMIT 50 OFFSET ?",
            [*args, (page - 1) * 50])
        records = [{**json.loads(row["record"]), "status": row["status"]} for row in rows]
        if compare and records:
            self.get(compare)  # Require the same workspace for both reviews.
            ids = [r["id"] for r in records]
            placeholders = ",".join("?" for _ in ids)
            alternatives = {r["photo"]: dict(r) for r in self.conn.execute(
                f"SELECT photo,target,status FROM archive_items WHERE plan=? AND photo IN ({placeholders})",
                [compare, *ids])}
            for record in records:
                record["alternative"] = alternatives.get(record["id"])
        return {"plan": plan, "total": count, "rows": records}

    def records(self, pid, status):
        self.get(pid)
        for row in self.conn.execute(
                "SELECT record,completed FROM archive_items WHERE plan=? AND status=? ORDER BY photo",
                (pid, status)):
            record = json.loads(row["record"])
            if row["completed"]:
                record["completed"] = json.loads(row["completed"])
            yield record

    def claim(self, pid, job_id):
        with self.transaction():
            changed = self.conn.execute(
                "UPDATE archive_plans SET state='running',job_id=? WHERE workspace=? AND id=? AND state='review'",
                (job_id, self.workspace, pid))
            if not changed.rowcount:
                raise ValueError("Plan already used. Create a new review to continue.")

    def completed(self, pid, photo, evidence):
        self.conn.execute("UPDATE archive_items SET status='moved',completed=? WHERE plan=? AND photo=?",
                          (json.dumps(evidence), pid, photo))

    def finish(self, pid, state):
        with self.transaction():
            self.conn.execute("UPDATE archive_plans SET state=? WHERE workspace=? AND id=?", (state, self.workspace, pid))

    def discard(self, pid):
        with self.transaction():
            removed = self.conn.execute(
                "DELETE FROM archive_plans WHERE workspace=? AND id=? AND state='review'", (self.workspace, pid))
            if removed.rowcount:
                self.conn.execute("DELETE FROM archive_items WHERE plan=?", (pid,))
            else:
                raise ValueError("Only unused plans can be discarded.")
