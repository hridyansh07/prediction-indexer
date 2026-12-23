"""Signed messages between a coordinator and its workers (standard library only).

Workers run code the coordinator sends, so both directions are authenticated with
one shared token that never travels: each request and reply carries an HMAC over
its body, bound to a fresh nonce. This is authentication, not secrecy.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
from pathlib import Path, PurePosixPath

PROTOCOL = 1
CHUNK_BYTES = 8 * 1024 * 1024
MAX_BODY_BYTES = 64 * 1024 * 1024
MAX_CLOCK_SKEW_SECONDS = 300
CLOCK = 425   # HTTP "too early": worth waiting for, unlike a wrong token
TIME, NONCE, MAC = "X-Pool-Time", "X-Pool-Nonce", "X-Pool-Mac"
SHA256 = re.compile(r"[0-9a-f]{64}")


class PoolError(Exception):
    """A refused request; `status` is the HTTP status."""

    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def hash_file(path):
    checksum, size = hashlib.sha256(), 0
    with Path(path).open("rb") as stream:
        while chunk := stream.read(1 << 22):
            checksum.update(chunk)
            size += len(chunk)
    return checksum.hexdigest(), size


def safe_path(value):
    """A plain relative POSIX path, or a refusal."""
    if (type(value) is not str or not 0 < len(value) <= 512 or "\\" in value or "\0" in value
            or value.startswith("/") or any(p in ("", ".", "..") for p in value.split("/"))):
        raise PoolError(400, "unsafe path")
    return PurePosixPath(value).as_posix()


def create_token(path):
    path = Path(path)
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as stream:
        stream.write(secrets.token_hex(32) + "\n")
    return path


def load_token(path):
    path = Path(path)
    if path.stat().st_mode & 0o077:
        raise PoolError(400, f"token file must be readable only by its owner: {path}")
    token = path.read_text().strip()
    if SHA256.fullmatch(token) is None:
        raise PoolError(400, f"not a pool token file: {path}")
    return bytes.fromhex(token)


def _mac(token, *parts):
    return hmac.new(token, "\n".join(parts).encode(), hashlib.sha256).hexdigest()


def sign_request(token, method, target, body, *, now=None, nonce=None):
    now, nonce = str(int(time.time() if now is None else now)), nonce or secrets.token_hex(16)
    return {TIME: now, NONCE: nonce, MAC: _mac(token, "request", method, target, now, nonce, digest(body))}


def sign_reply(token, nonce, status, body):
    return _mac(token, "reply", nonce, str(status), digest(body))


def check_reply(token, nonce, status, body, mac):
    if not hmac.compare_digest(sign_reply(token, nonce, status, body), mac or ""):
        raise PoolError(502, "the reply is not signed with this pool's token")


class RequestGuard:
    """Verifies requests and refuses a repeated nonce within the clock window."""

    def __init__(self, token, clock=time.time):
        self.token, self.clock = token, clock
        self.seen, self.lock = {}, threading.Lock()

    def check(self, method, target, headers, body):
        sent, nonce, mac = headers.get(TIME, ""), headers.get(NONCE, ""), headers.get(MAC, "")
        if not re.fullmatch(r"[0-9]{1,12}", sent) or not re.fullmatch(r"[0-9a-f]{32}", nonce):
            raise PoolError(401, "unsigned request")
        if not hmac.compare_digest(_mac(self.token, "request", method, target, sent, nonce, digest(body)), mac):
            raise PoolError(401, "wrong pool token")
        now = self.clock()
        if abs(now - int(sent)) > MAX_CLOCK_SKEW_SECONDS:
            raise PoolError(CLOCK, f"the clocks of the two machines differ by more than {MAX_CLOCK_SKEW_SECONDS} seconds")
        with self.lock:
            if nonce in self.seen:
                raise PoolError(401, "repeated request")
            self.seen[nonce] = now
            if len(self.seen) > 50_000:
                horizon = now - 2 * MAX_CLOCK_SKEW_SECONDS
                self.seen = {k: v for k, v in self.seen.items() if v >= horizon}
        return nonce
