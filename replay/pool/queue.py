"""The coordinator's durable job list. Every method is one SQLite transaction.

A claimed job is a loan: it returns to the list if the worker stops renewing it.
Only the coordinator's clock is used. `verifying` survives a restart, so an
uploaded result is never lost between the upload and its check.
"""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager

from replay.pool.job import job_id, replay_document
from replay.pool.wire import PoolError, canonical, digest

LEASE_SECONDS = 120
MAX_FAILURES, MAX_LOSSES = 2, 5
FINAL = {"SUCCESS": "done", "EXCLUDED": "excluded", "GAME_STATE_UNAVAILABLE": "game_state_unavailable"}
EVENT_INPUT = "json_extract(document, '$.event_input_sha256') event_input"
SCHEMA = """
CREATE TABLE IF NOT EXISTS packages (package TEXT PRIMARY KEY, bundle_id TEXT NOT NULL, build_key TEXT NOT NULL,
  event_input TEXT NOT NULL, needs TEXT NOT NULL, bytes INTEGER NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS wanted (submission TEXT NOT NULL, bundle_id TEXT NOT NULL, build_key TEXT NOT NULL,
  event_input TEXT NOT NULL, name TEXT NOT NULL, item TEXT NOT NULL, build TEXT NOT NULL,
  PRIMARY KEY (submission, bundle_id, name));
CREATE TABLE IF NOT EXISTS jobs (job TEXT PRIMARY KEY, kind TEXT NOT NULL, bundle_id TEXT NOT NULL, package TEXT,
  build_key TEXT, name TEXT NOT NULL, document TEXT NOT NULL, code TEXT NOT NULL, environment TEXT NOT NULL,
  priority INTEGER NOT NULL, state TEXT NOT NULL, failures INTEGER NOT NULL DEFAULT 0,
  losses INTEGER NOT NULL DEFAULT 0, recheck INTEGER NOT NULL DEFAULT 0, confirmed INTEGER NOT NULL DEFAULT 0,
  error TEXT, result TEXT, worker TEXT, seconds REAL, created REAL NOT NULL, updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS jobs_state ON jobs (state, kind);
CREATE TABLE IF NOT EXISTS submission_jobs (submission TEXT NOT NULL, job TEXT NOT NULL,
  PRIMARY KEY (submission, job));
CREATE TABLE IF NOT EXISTS leases (lease TEXT PRIMARY KEY, job TEXT NOT NULL, worker TEXT NOT NULL,
  state TEXT NOT NULL, granted REAL NOT NULL, expires REAL NOT NULL, seconds REAL);
CREATE INDEX IF NOT EXISTS leases_state ON leases (state, job);
CREATE TABLE IF NOT EXISTS workers (worker TEXT PRIMARY KEY, info TEXT NOT NULL, seen REAL NOT NULL);
"""


def can_take(info, row):
    """Whether a worker that described itself with `info` is able to do this job at all."""
    if info["environment"] != row["environment"]:
        return False
    if row["kind"] == "replay":
        return bool(info["slots"])
    return info["build_key"] == row["build_key"] and row["event_input"] in info.get("events", ())


class Queue:
    def __init__(self, path, clock=time.time):
        self.clock, self.lock = clock, threading.RLock()
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;" + SCHEMA)
        # Workers could not renew while the coordinator was down.
        with self._write() as now:
            self.db.execute("UPDATE leases SET expires = max(expires, ?) WHERE state = 'active'", (now + LEASE_SECONDS,))

    def close(self):
        self.db.close()

    @contextmanager
    def _write(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.clock()
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")

    def _one(self, sql, *values):
        with self.lock:
            return self.db.execute(sql, values).fetchone()

    def _all(self, sql, *values):
        with self.lock:
            return self.db.execute(sql, values).fetchall()

    # -- submitting -------------------------------------------------------------------------

    def _add_job(self, now, submission, document, *, code, environment, priority, name, package=None, build_key=None,
                 fresh=False):
        job = job_id(document)
        row = self._one("SELECT state, code FROM jobs WHERE job = ?", job)
        if row is None:
            self.db.execute(
                "INSERT INTO jobs (job, kind, bundle_id, package, build_key, name, document, code, environment, priority,"
                " state, created, updated) VALUES (?,?,?,?,?,?,?,?,?,?,'queued',?,?)",
                (job, document["kind"], document["bundle_id"], package, build_key, name, canonical(document).decode(),
                 code, environment, priority, now, now))
        elif row["state"] == "failed" or fresh and row["state"] in (*FINAL.values(), "mismatch"):
            # A new start: earlier loans no longer steer who may take it or count as its result.
            self.db.execute("UPDATE leases SET state = 'superseded' WHERE job = ? AND state != 'verifying'", (job,))
            self.db.execute("UPDATE jobs SET state = 'queued', failures = 0, losses = 0, error = NULL, result = NULL,"
                            " recheck = 0, confirmed = 0, code = ?, environment = ?, priority = ?, updated = ?"
                            " WHERE job = ?", (code, environment, priority, now, job))
        elif row["state"] == "queued":   # not started: take the newer code
            self.db.execute("UPDATE jobs SET code = ?, environment = ?, priority = max(priority, ?) WHERE job = ?",
                            (code, environment, priority, job))
        self.db.execute("INSERT OR IGNORE INTO submission_jobs VALUES (?, ?)", (submission, job))
        return row is not None and row["state"] in FINAL.values() and not fresh

    def _package_for(self, bundle_id, build_key, event_input, needs):
        """The newest package whose stream kept every extra time point these strategies need."""
        for row in self._all("SELECT package, needs FROM packages WHERE bundle_id = ? AND build_key = ?"
                             " AND event_input = ? ORDER BY created DESC, rowid DESC", bundle_id, build_key, event_input):
            if set(needs) <= set(json.loads(row["needs"])):
                return row["package"]
        return None

    def submit(self, request):
        """Queue every (bundle, group). Bundles without a package get a build job first."""
        submission = secrets.token_hex(8)
        reused = built = 0
        with self._write() as now:
            for bundle in request["bundles"]:
                build = {"pool_job_version": 1, "kind": "build", "bundle_id": bundle["bundle_id"],
                         "build_key": request["build_key"], "event_input_sha256": bundle["event_input_sha256"],
                         "generation": request["generation"], "needs": request["needs"],
                         "groups": request["build_groups"]}
                found = None if request["rebuild"] else self._package_for(
                    bundle["bundle_id"], request["build_key"], bundle["event_input_sha256"], request["needs"])
                common = {"code": request["code"], "environment": request["environment"], "priority": request["priority"]}
                if found is None:
                    built += 1
                    self._add_job(now, submission, build, name="build", build_key=request["build_key"],
                                  fresh=request["rebuild"], **common)
                for group in request["groups"]:
                    item = {**common, "group": group, "fresh": request["fresh"]}
                    if found is None:
                        self.db.execute("INSERT INTO wanted VALUES (?,?,?,?,?,?,?)", (
                            submission, bundle["bundle_id"], request["build_key"], bundle["event_input_sha256"],
                            group["name"], canonical(item).decode(), job_id(build)))
                    else:
                        reused += self._add_replay(now, submission, bundle["bundle_id"], found, item)
        return {"submission": submission, "bundles": len(request["bundles"]), "builds": built, "reused_results": reused}

    def _add_replay(self, now, submission, bundle_id, package, item):
        group = item["group"]
        document = replay_document(bundle_id, package, group, group["strategy_version"], group["semantics_version"])
        return self._add_job(now, submission, document, name=group["name"], package=package, code=item["code"],
                             environment=item["environment"], priority=item["priority"], fresh=item["fresh"])

    # -- claiming ---------------------------------------------------------------------------

    def _expire(self, now):
        for row in self._all("SELECT lease, job, worker FROM leases WHERE state = 'active' AND expires < ?", now):
            self.db.execute("UPDATE leases SET state = 'lost' WHERE lease = ?", (row["lease"],))
            job = self._one("SELECT state, losses FROM jobs WHERE job = ?", row["job"])
            if job["state"] == "leased":
                state = "failed" if job["losses"] + 1 >= MAX_LOSSES else "queued"
                self.db.execute(
                    "UPDATE jobs SET state = ?, losses = losses + 1, error = ?, updated = ? WHERE job = ?",
                    (state, f"worker {row['worker']} stopped responding" if state == "failed" else None, now, row["job"]))

    def claim(self, worker, info):
        """Lend one job, preferring event packages the worker already holds."""
        with self._write() as now:
            self._expire(now)
            self.db.execute("INSERT INTO workers VALUES (?,?,?) ON CONFLICT(worker) DO UPDATE SET info = excluded.info,"
                            " seen = excluded.seen", (worker, canonical(info).decode(), now))
            others = [json.loads(r["info"]) for r in self._all(
                "SELECT info FROM workers WHERE worker != ? AND seen > ?", worker, now - 600)]
            cached = set(info["packages"])
            busy = {r["package"]: r["n"] for r in self._all(
                "SELECT j.package, count(*) n FROM leases l JOIN jobs j USING (job) WHERE l.state = 'active'"
                " AND l.worker != ? GROUP BY j.package", worker)}
            failed_here = {r["job"] for r in self._all(
                "SELECT job FROM leases WHERE worker = ? AND state = 'failed'", worker)}
            best, best_rank = None, None
            for row in self._all(
                    f"SELECT rowid, job, kind, package, build_key, environment, {EVENT_INPUT}, priority, state, recheck, worker,"
                    " (SELECT bytes FROM packages p WHERE p.package = j.package) size"
                    " FROM jobs j WHERE kind = ? AND environment = ? AND (state = 'queued' OR recheck = 1"
                    " AND state IN ('done','excluded','game_state_unavailable') AND NOT EXISTS (SELECT 1 FROM leases l"
                    " WHERE l.job = j.job AND l.state IN ('active','verifying')))", info["kind"], info["environment"]):
                if row["kind"] == "build" and not can_take(info, row):
                    continue
                # Prefer a second opinion from another machine, but only one that could take this job.
                if ((row["job"] in failed_here or row["recheck"] and row["worker"] == worker)
                        and any(can_take(other, row) for other in others)):
                    continue
                # Largest event first: one left for the end would keep a single core busy while the rest wait.
                rank = (-row["priority"], row["package"] not in cached, busy.get(row["package"], 0), -(row["size"] or 0),
                        row["rowid"])
                if best is None or rank < best_rank:
                    best, best_rank = row, rank
            if best is None:
                return None
            lease = secrets.token_hex(16)
            self.db.execute("INSERT INTO leases VALUES (?,?,?,'active',?,?,NULL)",
                            (lease, best["job"], worker, now, now + LEASE_SECONDS))
            if best["state"] == "queued":
                self.db.execute("UPDATE jobs SET state = 'leased', worker = ?, updated = ? WHERE job = ?",
                                (worker, now, best["job"]))
            job = self._one("SELECT document, code FROM jobs WHERE job = ?", best["job"])
            return {"lease": lease, "job": best["job"], "document": json.loads(job["document"]), "code": job["code"],
                    "lease_seconds": LEASE_SECONDS}

    def _lease(self, lease, worker):
        row = self._one("SELECT * FROM leases WHERE lease = ? AND worker = ?", lease, worker)
        if row is None:
            raise PoolError(404, "unknown loan")
        return row

    def renew(self, lease, worker):
        """False means the job is no longer this worker's; stop working on it."""
        with self._write() as now:
            self.db.execute("UPDATE workers SET seen = ? WHERE worker = ?", (now, worker))
            row = self._lease(lease, worker)
            if row["state"] == "active":   # a late renewal still counts if nobody took the job
                self.db.execute("UPDATE leases SET expires = ? WHERE lease = ?", (now + LEASE_SECONDS, lease))
            return row["state"] in ("active", "verifying")

    def job_of(self, lease, worker):
        row = self._one("SELECT j.*, l.state lease_state FROM jobs j JOIN leases l USING (job) WHERE l.lease = ?",
                        self._lease(lease, worker)["lease"])
        return {**dict(row), "document": json.loads(row["document"])}

    # -- finishing --------------------------------------------------------------------------

    def fail(self, lease, worker, error):
        with self._write() as now:
            row = self._lease(lease, worker)
            if row["state"] in ("active", "verifying"):
                self._fail(now, row, error)

    def _fail(self, now, lease, error):
        self.db.execute("UPDATE leases SET state = 'failed' WHERE lease = ?", (lease["lease"],))
        job = self._one("SELECT * FROM jobs WHERE job = ?", lease["job"])
        if job["state"] in FINAL.values():   # a failed recheck: keep the result, make the doubt visible
            self.db.execute("UPDATE jobs SET recheck = 0, error = ?, updated = ? WHERE job = ?",
                            (f"recheck on {lease['worker']} failed: {error}"[-8000:], now, lease["job"]))
        elif job["state"] in ("leased", "verifying"):
            state = "failed" if job["failures"] + 1 >= MAX_FAILURES else "queued"
            self.db.execute("UPDATE jobs SET state = ?, failures = failures + 1, error = ?, updated = ? WHERE job = ?",
                            (state, f"{lease['worker']}: {error}"[-8000:], now, lease["job"]))

    def uploaded(self, lease, worker, seconds):
        """The upload is complete. Accepted even from an expired loan: finished work is never wasted."""
        with self._write() as now:
            row = self._lease(lease, worker)
            if row["state"] in ("active", "lost"):
                self.db.execute("UPDATE leases SET state = 'verifying', seconds = ? WHERE lease = ?", (seconds, lease))
                self.db.execute("UPDATE jobs SET state = 'verifying', updated = ? WHERE job = ?"
                                " AND state IN ('leased', 'queued')", (now, row["job"]))
                return True
            return False   # already being verified, or finished: the worker is repeating itself

    def unverified(self):
        return [(r["lease"], r["worker"]) for r in
                self._all("SELECT lease, worker FROM leases WHERE state = 'verifying' ORDER BY granted")]

    def finish_replay(self, lease, worker, result_sha256, status):
        """Record a verified result. Returns 'stored', 'confirmed' or 'mismatch'."""
        with self._write() as now:
            row = self._lease(lease, worker)
            job = self._one("SELECT * FROM jobs WHERE job = ?", row["job"])
            self.db.execute("UPDATE leases SET state = 'done' WHERE lease = ?", (lease,))
            if job["state"] in FINAL.values() or job["state"] == "mismatch":
                if job["result"] == result_sha256:
                    self.db.execute("UPDATE jobs SET recheck = 0, confirmed = confirmed + 1, updated = ? WHERE job = ?",
                                    (now, row["job"]))
                    return "confirmed"
                self.db.execute("UPDATE jobs SET state = 'mismatch', recheck = 0, error = ?, updated = ? WHERE job = ?",
                                (f"{worker} produced {result_sha256}, {job['worker']} produced {job['result']}",
                                 now, row["job"]))
                return "mismatch"
            self.db.execute("UPDATE jobs SET state = ?, result = ?, worker = ?, seconds = ?, error = NULL, updated = ?"
                            " WHERE job = ?", (FINAL[status], result_sha256, worker, row["seconds"], now, row["job"]))
            return "stored"

    def finish_build(self, lease, worker, package, manifest, total_bytes):
        """Register a verified package and queue every replay that was waiting for it."""
        with self._write() as now:
            row = self._lease(lease, worker)
            self.db.execute("UPDATE leases SET state = 'done' WHERE lease = ?", (lease,))
            self.db.execute("INSERT OR IGNORE INTO packages VALUES (?,?,?,?,?,?,?)", (
                package, manifest["bundle_id"], manifest["build_key"], manifest["event_input_sha256"],
                canonical(manifest["needs"]).decode(), total_bytes, now))
            self.db.execute("UPDATE jobs SET state = 'done', result = ?, worker = ?, seconds = ?, error = NULL,"
                            " updated = ? WHERE job = ? AND state != 'done'",
                            (package, worker, row["seconds"], now, row["job"]))
            for want in self._all("SELECT * FROM wanted WHERE build = ?", row["job"]):
                self._add_replay(now, want["submission"], want["bundle_id"], package, json.loads(want["item"]))
            self.db.execute("DELETE FROM wanted WHERE build = ?", (row["job"],))

    def recheck(self, submission, count):
        """Run `count` finished replays again, on another machine when there is one."""
        with self._write():
            rows = self._all("SELECT job FROM jobs JOIN submission_jobs USING (job) WHERE submission = ? AND recheck = 0"
                             " AND kind = 'replay' AND state = 'done'", submission)
            chosen = sorted(rows, key=lambda r: digest((submission + r["job"]).encode()))[:count]
            self.db.executemany("UPDATE jobs SET recheck = 1 WHERE job = ?", [(r["job"],) for r in chosen])
            return len(chosen)

    # -- reading ----------------------------------------------------------------------------

    def has_package(self, package):
        return self._one("SELECT 1 FROM packages WHERE package = ?", package) is not None

    def status(self, submission=None):
        with self._write() as now:
            self._expire(now)
        scope, values = ("", ()) if submission is None else (
            " WHERE job IN (SELECT job FROM submission_jobs WHERE submission = ?)", (submission,))
        jobs = {}
        for r in self._all("SELECT kind, name, state, count(*) n, sum(seconds) s FROM jobs" + scope +
                           " GROUP BY kind, name, state", *values):
            jobs.setdefault(r["name"] if r["kind"] == "replay" else "(event files)", {})[r["state"]] = {
                "jobs": r["n"], "seconds": round(r["s"] or 0, 1)}
        problems = [dict(r) for r in self._all(
            "SELECT job, name, bundle_id, state, error FROM jobs" + scope + (" AND" if scope else " WHERE") +
            " (state IN ('failed', 'mismatch') OR error IS NOT NULL) ORDER BY updated DESC LIMIT 50", *values)]
        waiting = self._one("SELECT count(*) n FROM wanted" + (" WHERE submission = ?" if submission else ""), *values)["n"]
        workers = [{"worker": r["worker"], "seen_seconds_ago": round(now - r["seen"], 1), **json.loads(r["info"]),
                    "running": self._one("SELECT count(*) n FROM leases WHERE worker = ? AND state = 'active'",
                                         r["worker"])["n"]} for r in self._all("SELECT * FROM workers ORDER BY worker")]
        for row in workers:
            row["packages"], row["events"] = len(row["packages"]), len(row.get("events", ()))
        live = [json.loads(r["info"]) for r in self._all("SELECT info FROM workers WHERE seen > ?", now - LEASE_SECONDS)]
        stuck = {}
        for row in self._all(f"SELECT kind, environment, build_key, {EVENT_INPUT} FROM jobs WHERE state = 'queued'"):
            if not any(can_take(info, row) for info in live):
                need = (row["kind"], row["environment"], row["build_key"])
                stuck[need] = stuck.get(need, 0) + 1
        return {"jobs": jobs, "waiting_for_event_files": waiting, "problems": problems, "workers": workers,
                "nobody_can_take": [dict(zip(("kind", "environment", "build_key"), need), jobs=count)
                                    for need, count in stuck.items()]}

    def results(self, submission):
        """Every job of a submission with the identity of its committed result."""
        return [{**r, "document": json.loads(r["document"])} for r in self._all(
            "SELECT job, name, bundle_id, state, package, result, code, worker, seconds, confirmed, document FROM jobs"
            " JOIN submission_jobs USING (job) WHERE submission = ? AND kind = 'replay' ORDER BY bundle_id, name",
            submission)]
