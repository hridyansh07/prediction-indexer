"""The coordinator: one directory, one SQLite job list and a small signed HTTP server.

It never runs a strategy. It lends jobs, serves event packages and code, receives
results, and marks a job done only after checking the result in a separate process.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from replay.pool import code as codes, package as packages
from replay.pool.job import RESULT
from replay.pool.queue import Queue
from replay.pool.wire import (CHUNK_BYTES, MAC, MAX_BODY_BYTES, PROTOCOL, SHA256, PoolError, RequestGuard, canonical,
                              digest, safe_path, sign_reply)

VERIFY_SECONDS = 1800
CHECKS_AT_ONCE = 3
RESERVE_BYTES = 5 * 1024 ** 3
WORKER = re.compile(r"[A-Za-z0-9_.-]{1,64}")
LEASE = re.compile(r"[0-9a-f]{32}")


def _need(value, kind, label):
    if type(value) is not kind:
        raise PoolError(400, f"bad {label}")
    return value


class Coordinator:
    def __init__(self, root, *, clock=time.time, log=print, reserve_bytes=RESERVE_BYTES, checks=CHECKS_AT_ONCE):
        self.root, self.log, self.reserve_bytes = Path(root).resolve(), log, reserve_bytes
        for name in ("packages", "results", "incoming", "code"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        self.lock = codes.claim_directory(self.root)
        self.queue = Queue(self.root / "pool.sqlite3", clock)
        self.wake, self.stopping = threading.Event(), False
        self.upload_locks, self.upload_guard = {}, threading.Lock()
        self.checker = threading.Thread(target=self._check_forever, daemon=True)
        self.checking, self.place_lock = set(), threading.Lock()
        self.checks = ThreadPoolExecutor(checks, thread_name_prefix="check")

    def start(self):
        self.checker.start()
        self.wake.set()   # anything left unverified by a crash
        return self

    def stop(self):
        self.stopping = True
        self.wake.set()
        if self.checker.is_alive():
            self.checker.join(timeout=60)
        self.checks.shutdown(wait=True, cancel_futures=True)
        self.lock.close()

    # -- requests ---------------------------------------------------------------------------

    def handle(self, method, target, body):
        """Return (content type, bytes). Every refusal is a PoolError."""
        url = urlsplit(target)
        parts = [unquote(p) for p in url.path.strip("/").split("/")]
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        if parts[:1] != ["v1"] or len(parts) < 2:
            raise PoolError(404, "unknown request")
        name, rest = parts[1], parts[2:]
        if method == "POST" and not rest and name in ("claim", "renew", "complete", "fail", "submit", "recheck"):
            value = _need(json.loads(body), dict, "request")
            if value.pop("protocol", None) != PROTOCOL:
                raise PoolError(409, f"this coordinator speaks pool protocol {PROTOCOL}; update the worker")
            return "application/json", canonical(getattr(self, "do_" + name)(value))
        if method == "GET" and name == "status" and not rest:
            return "application/json", canonical({**self.queue.status(query.get("submission")), **self._disk()})
        if method == "GET" and name == "results" and len(rest) == 1:
            return "application/json", canonical(self.queue.results(rest[0]))
        if method == "GET" and name in ("packages", "code", "result-files") and rest:
            return "application/octet-stream", self._range(self._served(name, rest), query)
        if name == "uploads" and len(rest) >= 2 and method in ("PUT", "GET"):
            return "application/json", canonical({"size": self._upload(rest[0], "/".join(rest[1:]), query, body
                                                                       if method == "PUT" else None)})
        if name == "code" and method == "PUT" and not rest:
            return "application/json", canonical({"code": codes.store(self.root / "code", body)})
        raise PoolError(404, "unknown request")

    def _disk(self):
        usage = shutil.disk_usage(self.root)
        return {"disk_free_bytes": usage.free, "disk_low": usage.free < self.reserve_bytes}

    def _served(self, name, rest):
        if SHA256.fullmatch(rest[0]) is None:
            raise PoolError(400, "bad identity")
        if name == "code":
            path = self.root / "code" / (rest[0] + ".tar")
        else:
            path = self.root / {"packages": "packages", "result-files": "results"}[name] / rest[0] / safe_path("/".join(rest[1:]))
        if not path.is_file() or path.is_symlink():
            raise PoolError(404, "no such file")
        return path

    @staticmethod
    def _range(path, query):
        with path.open("rb") as stream:
            stream.seek(int(query.get("offset", "0")))
            return stream.read(CHUNK_BYTES)

    def _worker(self, value):
        if WORKER.fullmatch(_need(value.get("worker"), str, "worker")) is None:
            raise PoolError(400, "bad worker name")
        return value["worker"]

    def _loan(self, value):
        if LEASE.fullmatch(_need(value.get("lease"), str, "lease")) is None:
            raise PoolError(400, "bad lease")
        return value["lease"], self._worker(value)

    def do_claim(self, value):
        info = {"kind": value.get("kind"), "environment": _need(value.get("environment"), str, "environment"),
                "build_key": value.get("build_key"),
                # An older worker does not say which events it holds, so it gets no builds.
                "events": _need(value.get("events", []), list, "events"),
                "packages": _need(value.get("packages"), list, "packages"),
                "slots": value.get("slots")}
        if info["kind"] not in ("build", "replay"):
            raise PoolError(400, "bad kind")
        if self._disk()["disk_low"]:
            return {"job": None, "reason": "the coordinator's disk is nearly full"}
        loan = self.queue.claim(self._worker(value), info)
        if loan is None:
            return {"job": None}
        if loan["document"]["kind"] == "replay":
            manifest = (self.root / "packages" / loan["document"]["package"] / packages.MANIFEST).read_bytes()
            loan["package_bytes"] = packages.size(json.loads(manifest))
        return {"job": loan}

    def do_renew(self, value):
        return {"held": self.queue.renew(*self._loan(value))}

    def do_fail(self, value):
        lease, worker = self._loan(value)
        self.queue.fail(lease, worker, _need(value.get("error"), str, "error"))
        shutil.rmtree(self.root / "incoming" / lease, ignore_errors=True)
        return {}

    def do_complete(self, value):
        lease, worker = self._loan(value)
        if self.queue.uploaded(lease, worker, float(value.get("seconds") or 0)):
            self.wake.set()
        return {}

    def do_submit(self, value):
        if not (self.root / "code" / (_need(value.get("code"), str, "code") + ".tar")).is_file():
            raise PoolError(409, "upload the code first")
        for field, kind in (("bundles", list), ("groups", list), ("build_groups", list), ("needs", list), ("build_key", str),
                            ("environment", str), ("priority", int), ("generation", int), ("rebuild", bool),
                            ("fresh", bool)):
            _need(value.get(field), kind, field)
        return self.queue.submit(value)

    def do_recheck(self, value):
        return {"rechecking": self.queue.recheck(_need(value.get("submission"), str, "submission"),
                                                 _need(value.get("count"), int, "count"))}

    def _upload(self, lease, relative, query, body):
        """Append at exactly the current end; a repeated or skipped chunk is refused with the size."""
        if LEASE.fullmatch(lease) is None:
            raise PoolError(400, "bad lease")
        state = self.queue.job_of(lease, query.get("worker", ""))["lease_state"]
        path = self.root / "incoming" / lease / safe_path(relative)
        with self.upload_guard:
            lock = self.upload_locks.setdefault(lease, threading.Lock())
        with lock:
            size = path.stat().st_size if path.is_file() else 0
            if body is None:
                return size
            if state not in ("active", "lost"):
                raise PoolError(409, "this loan is closed")
            if self._disk()["disk_low"]:
                raise PoolError(503, "the coordinator's disk is nearly full")
            if int(query.get("offset", "-1")) != size:
                return size   # the client resumes from here
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("ab") as stream:
                stream.write(body)
            return size + len(body)

    # -- checking ---------------------------------------------------------------------------

    def _check_forever(self):
        while not self.stopping:
            self.wake.wait()
            self.wake.clear()
            for lease, worker in self.queue.unverified():
                if not self.stopping and lease not in self.checking:
                    self.checking.add(lease)
                    self.checks.submit(self._check_one, lease, worker)

    def _check_one(self, lease, worker):
        try:
            if not self.stopping:
                self.check(lease, worker)
        except Exception as error:   # the coordinator's own trouble: keep the upload, try later
            self.log(f"could not check loan {lease}: {type(error).__name__}: {error}")
            retry = threading.Timer(60, self.wake.set)
            retry.daemon = True
            retry.start()
        finally:
            self.checking.discard(lease)

    def _child(self, job, module, *args):
        with self.place_lock:
            tree = codes.unpack(self.root / "code" / (job["code"] + ".tar"), self.root / "code", job["code"])
        argv, environment = codes.child(tree, module, *args)
        try:
            done = subprocess.run(argv, env=environment, cwd=self.root, stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=VERIFY_SECONDS,
                                  start_new_session=True)
        except subprocess.TimeoutExpired:
            return "the check timed out"
        return None if done.returncode == 0 else done.stderr.decode(errors="replace")[-4000:] or "the check failed"

    def check(self, lease, worker):
        job, incoming = self.queue.job_of(lease, worker), self.root / "incoming" / lease
        build = job["kind"] == "build"
        if (self.root / "incoming" / (lease + ".placed")).is_file():
            with self.place_lock:
                self._finish(lease, worker, job)   # crashed after the move; the check had already passed
            return
        marker = incoming / (packages.MANIFEST if build else RESULT)
        if not marker.is_file():
            self.queue.fail(lease, worker, "the upload is incomplete")
            return
        raw = marker.read_bytes()
        identity = digest(raw)
        if build:
            error = self._child(job, "replay.pool.package", incoming, identity)
            if error is None and any(json.loads(raw)[k] != job["document"][k]
                                     for k in ("bundle_id", "build_key", "event_input_sha256", "needs")):
                error = "the package belongs to another job"
        else:
            document = self.root / "incoming" / (lease + ".job.json")
            document.write_bytes(canonical(job["document"]))
            error = self._child(job, "replay.pool.job", "verify", self.root / "packages" / job["package"], document, incoming)
            document.unlink()
        if error is not None:
            reason = (error.strip().splitlines() or ["no reason given"])[-1][:300]
            self.log(f"rejected {job['name']} {job['bundle_id']} from {worker}: {reason}")
            self.queue.fail(lease, worker, "rejected by the coordinator: " + error)
            shutil.rmtree(incoming, ignore_errors=True)
            return
        self._sync(incoming)
        with self.place_lock:
            self._place(lease, worker, identity)

    def _place(self, lease, worker, identity):
        """One result at a time, so two copies of one job always meet each other."""
        job, incoming = self.queue.job_of(lease, worker), self.root / "incoming" / lease
        build = job["kind"] == "build"
        # Crash-safe order: note where the checked data goes, move it, then record it.
        # A restart finds the note and repeats only what is missing.
        final = self.root / ("packages" if build else "results") / (identity if build else job["job"])
        if not build and job["result"] not in (None, identity):   # keep both; never overwrite a result
            final = final.with_name(f"{final.name}.mismatch-{lease}")
        note = self.root / "incoming" / (lease + ".placed")
        written = note.with_suffix(".note")
        with written.open("wb") as stream:
            stream.write(canonical({"directory": final.relative_to(self.root).as_posix(), "identity": identity}))
            stream.flush()
            os.fsync(stream.fileno())
        written.rename(note)
        packages.event_file.supervisor.fsync_directory(note.parent)
        self._finish(lease, worker, job)

    def _finish(self, lease, worker, job):
        note, incoming = self.root / "incoming" / (lease + ".placed"), self.root / "incoming" / lease
        placed = json.loads(note.read_bytes())
        build, identity = job["kind"] == "build", placed["identity"]
        marker = packages.MANIFEST if build else RESULT
        final = self.root / placed["directory"]
        if incoming.is_dir():
            if final.is_dir() and digest((final / marker).read_bytes()) == identity:
                shutil.rmtree(incoming)   # another machine already delivered the same bytes
            else:
                if final.is_dir():   # only a result this job was told to redo
                    final.rename(final.with_name(f"{final.name}.replaced-{time.time_ns()}"))
                incoming.rename(final)
                packages.event_file.supervisor.fsync_directory(final.parent)
        document = json.loads((final / marker).read_bytes())
        if build:
            self.queue.finish_build(lease, worker, identity, document, packages.size(document))
            outcome = "event file ready"
        else:
            outcome = self.queue.finish_replay(lease, worker, identity, document["status"])
        note.unlink()
        self.upload_locks.pop(lease, None)
        self.log(f"{outcome}: {job['name']} {job['bundle_id']} from {worker}")

    @staticmethod
    def _sync(directory):
        for path in [directory, *directory.rglob("*")]:
            descriptor = os.open(path, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)


def make_server(coordinator, token, address):
    guard = RequestGuard(token)

    class Handler(BaseHTTPRequestHandler):
        protocol_version, timeout = "HTTP/1.1", 120

        def _serve(self):
            nonce = None
            try:
                length = int(self.headers.get("Content-Length") or 0)
                if not 0 <= length <= MAX_BODY_BYTES:
                    self.close_connection = True
                    raise PoolError(413, "request too large")
                body = self.rfile.read(length)
                nonce = guard.check(self.command, self.path, self.headers, body)
                status, (kind, reply) = 200, coordinator.handle(self.command, self.path, body)
            except PoolError as error:
                status, kind, reply = error.status, "application/json", canonical({"error": str(error)})
            except (ValueError, KeyError, TypeError) as error:
                status, kind, reply = 400, "application/json", canonical({"error": f"{type(error).__name__}: {error}"})
            except Exception as error:
                coordinator.log(f"internal error: {type(error).__name__}: {error}")
                status, kind, reply = 500, "application/json", canonical({"error": "internal error"})
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(reply)))
            if nonce is not None:   # never sign for a caller that did not prove the token
                self.send_header(MAC, sign_reply(token, nonce, status, reply))
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST = do_PUT = _serve

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(address, Handler)
    server.daemon_threads = True
    return server


def serve(root, token, host, port, log=lambda m: print(m, file=sys.stderr, flush=True)):
    coordinator = Coordinator(root, log=log).start()
    server = make_server(coordinator, token, (host, port))
    log(f"coordinator ready on {host}:{server.server_address[1]}")
    try:
        server.serve_forever()
    finally:
        server.server_close()
        coordinator.stop()
