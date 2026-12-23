"""A worker: asks for a job, gets the event package it needs, runs it, returns the result.

Each slot runs one job process at a time. A few extra threads fetch the next event
files and send results meanwhile, so a slot rarely waits for the network. Nothing here
decides what to run; a worker can appear, disappear or lose its network at any point.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from replay import cut_file
from replay.pool import code as codes, package as packages
from replay.pool.client import Unreachable, free_bytes
from replay.pool.job import RESULT
from replay.pool.wire import SHA256, PoolError, canonical

IDLE_SECONDS = 15
FREE_RESERVE_BYTES = 5 * 1024 ** 3
JOB_SECONDS = 6 * 3600


class Abandoned(Exception):
    """The worker is stopping or the loan went to someone else."""


class PackageCache:
    """Downloaded event packages, least recently used out first, up to a byte limit."""

    def __init__(self, root, limit_bytes, client, local=None):
        self.root, self.limit, self.client = Path(root), limit_bytes, client
        self.local = Path(local) if local else None
        self.root.mkdir(parents=True, exist_ok=True)
        self.users, self.locks, self.coming, self.guard = {}, {}, {}, threading.Condition()

    def held(self):
        roots = [self.root] + ([self.local] if self.local else [])
        return sorted({p.name for root in roots for p in root.iterdir()
                       if SHA256.fullmatch(p.name) and (p / packages.MANIFEST).is_file()})

    @contextmanager
    def use(self, package, expected_bytes, wanted=lambda: True):
        """The package's directory, downloaded if needed and kept until the caller is done.

        A full cache waits for packages in use; `wanted` ends that wait with `Abandoned`.
        """
        if self.local and (self.local / package / packages.MANIFEST).is_file():   # same machine as the coordinator
            yield self.local / package
            return
        with self.guard:
            self.users[package] = self.users.get(package, 0) + 1
            lock = self.locks.setdefault(package, threading.Lock())
        try:
            directory = self.root / package
            with lock:
                if not (directory / packages.MANIFEST).is_file():
                    self._reserve(package, expected_bytes, wanted)
                try:
                    self.client.download_package(package, directory)
                finally:
                    with self.guard:
                        self.coming.pop(package, None)
            os.utime(directory)
            yield directory
        finally:
            with self.guard:
                self.users[package] -= 1
                self.guard.notify_all()

    def _reserve(self, package, needed, wanted):
        with self.guard:
            while not self._make_room(package, needed):
                if not wanted():
                    raise Abandoned
                self.guard.wait(1)
            self.coming[package] = needed

    def _make_room(self, package, needed):
        """Evict unused packages until this one fits. False: a package in use has to finish first."""
        entries = sorted((p for p in self.root.iterdir() if SHA256.fullmatch(p.name)), key=lambda p: p.stat().st_mtime)
        sizes = {p.name: sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) for p in entries}
        needed -= sizes.pop(package, 0)   # an interrupted download resumes

        def fits(limit=self.limit):
            others = sum(max(size, self.coming.get(name, 0)) for name, size in sizes.items())
            others += sum(size for name, size in self.coming.items() if name not in sizes)
            promised = sum(max(0, size - sizes.get(name, 0)) for name, size in self.coming.items())
            return others + needed <= limit and free_bytes(self.root) >= needed + promised + FREE_RESERVE_BYTES

        for path in entries:
            if fits():
                return True
            if path.name != package and not self.users.get(path.name):
                (path / packages.MANIFEST).unlink(missing_ok=True)   # never a half-deleted package that looks whole
                shutil.rmtree(path)
                del sizes[path.name]
        if fits():
            return True
        if self.coming or any((self.root / name / packages.MANIFEST).is_file() for name in sizes):
            return False
        if not fits(limit=float("inf")):   # alone, a package may exceed the limit but not the disk
            raise OSError("not enough free disk space for this event package")
        return True


class Worker:
    """`slots` replay jobs run at once; `ahead` more may be fetching their event file or sending their result."""

    def __init__(self, client, cache_root, *, slots, cache_bytes, ahead=0, local_packages=None, builder=None, log=print,
                 idle_seconds=IDLE_SECONDS, renew_seconds=None):
        self.client, self.root, self.slots, self.builder, self.log = client, Path(cache_root), slots, builder, log
        self.idle_seconds, self.renew_seconds = idle_seconds, renew_seconds
        for name in ("code", "work"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        self.lock = codes.claim_directory(self.root)
        for stale in (self.root / "work").iterdir():   # an earlier process of this cache died
            shutil.rmtree(stale, ignore_errors=True)
        self.cache = PackageCache(self.root / "packages", cache_bytes, client, local_packages)
        self.cuts, self.cut_bytes = self.root / "cuts", cache_bytes // 2
        client.log = log
        self.stopping, self.code_lock = client.stop, threading.Lock()
        self.finished = 0
        self.ahead, self.turns = ahead, threading.BoundedSemaphore(max(1, slots))

    @contextmanager
    def turn(self, wanted):
        """One of the `slots` places for a running job."""
        while not self.turns.acquire(timeout=0.5):
            if not wanted():
                raise Abandoned
        try:
            yield
        finally:
            self.turns.release()

    def code(self, name):
        with self.code_lock:
            tree, archive = self.root / "code" / name, self.root / "code" / (name + ".tar")
            if not tree.is_dir():
                self.client.download("/v1/code/" + name, archive, sha256=name)
                codes.unpack(archive, self.root / "code", name)
            return tree

    def claim(self, kind):
        return self.client.call("claim", kind=kind, environment=codes.environment(), packages=self.cache.held(),
                                build_key=self.builder.build_key if self.builder else None,
                                events=self.builder.events if self.builder else [], slots=self.slots)

    def _execute(self, argv, environment, held, log_path):
        """Run a child until it ends, the loan is lost or the worker stops."""
        with log_path.open("wb") as log:
            child = subprocess.Popen(argv, env=environment, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                     start_new_session=True)
        started = time.monotonic()
        try:
            while child.poll() is None:
                if self.stopping.is_set() or not held.is_set():
                    return "stopped"
                if time.monotonic() - started > JOB_SECONDS:
                    return f"exceeded {JOB_SECONDS} seconds"
                time.sleep(0.2)
            if child.returncode == 0:
                return None
            return f"exit {child.returncode}\n" + log_path.read_bytes()[-6000:].decode(errors="replace")
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()

    def run_loan(self, loan):
        """One job from claim to upload. Every way out tells the coordinator, or lets the loan expire."""
        lease, document = loan["lease"], loan["document"]
        held, over = threading.Event(), threading.Event()
        held.set()

        def renew():
            while not over.wait(self.renew_seconds or loan["lease_seconds"] / 4):
                try:
                    if not self.client.call("renew", patient=False, lease=lease)["held"]:
                        held.clear()
                        return
                except Unreachable:
                    pass   # keep working; the result is still welcome later
                except PoolError as error:
                    if error.status in (401, 404):
                        held.clear()
                        return

        threading.Thread(target=renew, daemon=True).start()
        work = Path(tempfile.mkdtemp(dir=self.root / "work"))
        label = f"{document.get('group', {}).get('name', 'event file')} {document['bundle_id']}"
        started = time.monotonic()
        try:
            output, log_path = work / "output", work / "log"
            tree = self.code(loan["code"])
            output.mkdir()
            (work / "job.json").write_bytes(canonical(document))
            if document["kind"] == "build":
                (work / "scratch").mkdir()
                error = self._execute(*codes.child(tree, "replay.pool.build", self.builder.settings_path,
                                                   work / "job.json", work / "scratch", output, inherit=True),
                                      held, log_path)
                marker = packages.MANIFEST
            else:
                wanted = lambda: held.is_set() and not self.stopping.is_set()
                with self.cache.use(document["package"], loan["package_bytes"], wanted) as package, self.turn(wanted):
                    started = time.monotonic()   # the job's own time, not its download or its wait
                    cut_file.trim(self.cuts, self.cut_bytes)
                    argv, environment = codes.child(tree, "replay.pool.job", "run", package, work / "job.json", output)
                    environment[cut_file.DIRECTORY] = str(self.cuts)
                    error = self._execute(argv, environment, held, log_path)
                marker = RESULT
            seconds = round(time.monotonic() - started, 1)
            if error == "stopped":
                self.log(f"stopped: {label}")
                if self.stopping.is_set():
                    return
            elif error is not None:
                self.client.call("fail", lease=lease, error=error)
                self.log(f"FAILED: {label}: {error.strip().splitlines()[-1][:300]}")
            else:
                self.client.upload(lease, output, marker)
                self.client.call("complete", lease=lease, seconds=seconds)
                self.finished += 1
                self.log(f"finished: {label} in {seconds}s")
        except Abandoned:
            self.log(f"stopped: {label}")
        except Exception as error:
            self.log(f"FAILED: {label}: {type(error).__name__}: {error}")
            try:
                self.client.call("fail", patient=False, lease=lease, error=f"{type(error).__name__}: {error}")
            except (Unreachable, PoolError):
                pass   # the loan expires by itself
        finally:
            over.set()
            shutil.rmtree(work, ignore_errors=True)

    def _slot(self, kind, until_idle):
        waiting = False
        while not self.stopping.is_set():
            try:
                reply = self.claim(kind)
            except Unreachable:
                return   # only while stopping; otherwise the client keeps trying
            except PoolError as error:
                self.log(f"the coordinator refused this worker: {error}")
                self.stopping.set()
                return
            if reply["job"] is not None:
                waiting = False
                self.run_loan(reply["job"])
                continue
            if until_idle:
                return
            if not waiting:
                self.log(reply.get("reason") or f"no {kind} job right now; waiting")
                waiting = True
            self.stopping.wait(self.idle_seconds)

    def work(self, until_idle=False):
        kinds = ["replay"] * (self.slots and self.slots + self.ahead) + (["build"] * self.builder.slots if self.builder else [])
        threads = [threading.Thread(target=self._slot, args=(kind, until_idle), daemon=True) for kind in kinds]
        for thread in threads:
            thread.start()
        try:
            while any(t.is_alive() for t in threads):
                for thread in threads:
                    thread.join(0.5)
        except KeyboardInterrupt:
            self.log("stopping; unfinished jobs go back to the list")
            self.stopping.set()
            for thread in threads:
                thread.join(30)
        return self.finished


def log(message):
    print(time.strftime("%H:%M:%S ") + message, file=sys.stderr, flush=True)


def status_text(value):
    """Plain summary for a terminal; `--json` prints the whole document."""
    lines = []
    for name, states in sorted(value["jobs"].items()):
        lines.append(f"{name:<16} " + "  ".join(f"{state}: {row['jobs']}" for state, row in sorted(states.items())))
    if value["waiting_for_event_files"]:
        lines.append(f"{value['waiting_for_event_files']} jobs are waiting for their event file")
    for row in value["workers"]:
        lines.append(f"worker {row['worker']}: {row['running']} running, {row['packages']} event files held, "
                     f"seen {row['seen_seconds_ago']:.0f}s ago")
    for need in value["nobody_can_take"]:
        lines.append(f"NOBODY can take {need['jobs']} queued {need['kind']} jobs: they need {need['environment']}"
                     + (f", builder key {need['build_key'][:12]} and those events' index" if need["kind"] == "build" else ""))
    for row in value["problems"][:10]:
        lines.append(f"PROBLEM {row['state']}: {row['name']} {row['bundle_id']}: "
                     + ((row["error"] or "").strip().splitlines() or [""])[-1][:240])
    if value["disk_low"]:
        lines.append("the coordinator's disk is nearly full; no new jobs are handed out")
    return "\n".join(lines) or "no jobs yet"


def dump(value):
    return json.dumps(value, indent=1, sort_keys=True)
