"""The exact committed code a job runs with, as one content-addressed tar."""

from __future__ import annotations

import fcntl
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path

from replay.pool.wire import digest, hash_file

# Every top-level package `replay` imports, directly or not; test_pool recomputes the list.
PACKAGES = ("analysis", "archive", "encoder", "gamestate", "replay", "splices", "targeter", "universe")
# What a result's bytes can depend on besides the code: the serializers.
ENVIRONMENT_MODULES = ("orjson", "zstandard")


def environment():
    import importlib
    return " ".join(f"{name}/{importlib.import_module(name).__version__}" for name in ENVIRONMENT_MODULES)


def archive(checkout, allow_dirty=False):
    """(tar bytes, commit) for HEAD. Uncommitted code is refused: nobody could name it later."""
    def git(*args):
        return subprocess.run(["git", "-C", str(checkout), *args], capture_output=True, check=True).stdout
    commit = git("rev-parse", "HEAD").decode().strip()
    dirty = git("status", "--porcelain", "--", *PACKAGES).decode().strip()
    if dirty and not allow_dirty:
        raise SystemExit("commit your changes first; jobs run committed code only:\n" + dirty)
    return git("archive", "--format=tar", commit, "--", *PACKAGES), commit


def unpack(tar_path, root, expected):
    """Extract once into root/<sha256>; concurrent callers and crashes leave only whole trees."""
    target = Path(root) / expected
    if target.is_dir():
        return target
    if hash_file(tar_path)[0] != expected:
        raise ValueError("code archive SHA-256 mismatch")
    scratch = Path(tempfile.mkdtemp(prefix=".unpack-", dir=root))
    try:
        with tarfile.open(tar_path) as tar:
            tar.extractall(scratch, filter="data")
        try:
            scratch.rename(target)
        except OSError:
            if not target.is_dir():
                raise
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return target


def child(code_root, module, *args, inherit=False):
    """argv and environment for a job process: that code only, and nothing it does not need.

    Only a build inherits the environment: preparing game state reads the archive settings.
    """
    keep = {k: v for k, v in os.environ.items()
            if inherit or k in ("PATH", "HOME", "TMPDIR", "SYSTEMROOT", "LANG")}
    return ([sys.executable, "-m", module, *map(str, args)],
            {**keep, "PYTHONPATH": str(code_root), "PYTHONDONTWRITEBYTECODE": "1", "PYTHONSAFEPATH": "1", "TZ": "UTC"})


def claim_directory(directory):
    """Hold a directory for one process; keep the returned file open for as long as it is used."""
    stream = (Path(directory) / ".lock").open("a")
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        stream.close()
        raise SystemExit(f"{directory} is already in use by another process; give this one its own directory") from None
    return stream


def exit_with_parent(seconds=2):
    """End this job process, and anything it started, if the worker that started it dies."""
    parent = os.getppid()

    def watch():
        while os.getppid() == parent:
            time.sleep(seconds)
        if os.getpgrp() == os.getpid():
            os.killpg(0, signal.SIGKILL)
        os._exit(1)
    threading.Thread(target=watch, daemon=True).start()


def store(root, data):
    """Save an archive under its digest and return the digest."""
    name = digest(data)
    path = Path(root) / (name + ".tar")
    if not path.exists():
        with tempfile.NamedTemporaryFile(dir=root, delete=False) as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        Path(stream.name).rename(path)
    return name
