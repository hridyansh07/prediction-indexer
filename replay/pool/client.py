"""The worker's side of the wire: signed, retried, resumable."""

from __future__ import annotations

import http.client
import json
import os
import shutil
import threading
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit

from replay.pool import package as packages
from replay.pool.wire import (CHUNK_BYTES, CLOCK, MAC, NONCE, PROTOCOL, PoolError, canonical, check_reply, hash_file,
                              sign_request)

RETRY_SECONDS = (1, 2, 5, 10, 30, 60)


class Unreachable(Exception):
    """The coordinator did not answer; the caller may wait and try again."""


class Client:
    def __init__(self, url, token, worker, *, timeout=60, retry_seconds=RETRY_SECONDS):
        parts = urlsplit(url)
        if parts.scheme != "http" or not parts.hostname:
            raise SystemExit("the coordinator address looks like http://HOST:PORT")
        self.host, self.port, self.token, self.worker = parts.hostname, parts.port or 80, token, worker
        self.timeout, self.retry_seconds, self.stop = timeout, retry_seconds, threading.Event()
        self.log = lambda message: None

    def once(self, method, target, body=b""):
        headers = sign_request(self.token, method, target, body)
        connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        try:
            connection.request(method, target, body=body, headers=headers)
            response = connection.getresponse()
            reply, status, mac = response.read(), response.status, response.headers.get(MAC)
        except (OSError, http.client.HTTPException) as error:
            raise Unreachable(f"{type(error).__name__}: {error}") from error
        finally:
            connection.close()
        if mac is None and status in (400, 401, 413, CLOCK):   # refused before the token was proven
            raise PoolError(status, json.loads(reply)["error"])
        check_reply(self.token, headers[NONCE], status, reply, mac)
        if status != 200:
            raise PoolError(status, json.loads(reply)["error"])
        return reply

    def request(self, method, target, body=b"", *, patient=True):
        """Wait out a coordinator that is down or full; every request is safe to repeat."""
        attempt = 0
        while True:
            try:
                return self.once(method, target, body)
            except (Unreachable, PoolError) as error:
                if self.stop.is_set() or not patient or isinstance(error, PoolError) and error.status not in (CLOCK, 500, 503):
                    raise
                if attempt == 0:
                    self.log(f"waiting for the coordinator: {error}")
                self.stop.wait(self.retry_seconds[min(attempt, len(self.retry_seconds) - 1)])
                attempt += 1

    def call(self, name, patient=True, **value):
        return json.loads(self.request("POST", "/v1/" + name,
                                       canonical({**value, "worker": self.worker, "protocol": PROTOCOL}), patient=patient))

    def get(self, target):
        return json.loads(self.request("GET", target, patient=False))

    def download(self, target, path, *, sha256, size=None):
        """Resume a partial file, and accept it only when its digest matches."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".partial")
        for _ in range(2):   # a corrupt partial is worth one clean restart
            with partial.open("ab") as stream:
                offset = stream.tell()
                while size is None or offset < size:
                    chunk = self.request("GET", f"{target}?{urlencode({'offset': offset})}")
                    stream.write(chunk)
                    offset += len(chunk)
                    if len(chunk) < CHUNK_BYTES:
                        break
            if hash_file(partial)[0] == sha256:
                partial.rename(path)
                return path
            partial.unlink()
        raise PoolError(502, f"downloaded file does not match its SHA-256: {path.name}")

    def download_package(self, package, directory):
        """The manifest lands last, so a directory holding one is complete."""
        directory = Path(directory)
        base = f"/v1/packages/{package}/"
        if (directory / packages.MANIFEST).is_file():
            return packages.read(directory, package)
        staged = self.download(base + packages.MANIFEST, directory / ".manifest", sha256=package)
        manifest = packages.parse(staged.read_bytes(), package)
        for row in manifest["files"]:
            target = directory / row["path"]
            if not target.is_file():   # only complete, verified files ever have their final name
                self.download(base + quote(row["path"]), target, sha256=row["sha256"], size=row["byte_length"])
        staged.rename(directory / packages.MANIFEST)
        return manifest

    def upload(self, lease, directory, marker):
        """Every file, then the marker. Each file resumes from what already arrived."""
        directory = Path(directory)
        paths = sorted(p for p in directory.rglob("*") if p.is_file() and not p.name.startswith("._"))
        for path in sorted(paths, key=lambda p: p == directory / marker):
            query = {"worker": self.worker}
            target = f"/v1/uploads/{lease}/{quote(path.relative_to(directory).as_posix())}?"
            size = path.stat().st_size
            offset = json.loads(self.request("GET", target + urlencode(query)))["size"]
            with path.open("rb") as stream:
                while offset < size or size == 0:
                    stream.seek(offset)
                    offset = json.loads(self.request("PUT", target + urlencode({**query, "offset": offset}),
                                                     stream.read(CHUNK_BYTES)))["size"]
                    if size == 0:
                        break
            if offset != size:
                raise PoolError(409, f"upload size mismatch: {path.name}")


def free_bytes(path):
    path = Path(path)
    while not path.exists():
        path = path.parent
    return shutil.disk_usage(path).free


def cpu_slots():
    return max(1, (os.cpu_count() or 2) - 2)
