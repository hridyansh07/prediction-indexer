"""Decode an event file natively, through a compact copy kept on this machine.

A cut file is a cache, never evidence: it is rebuilt from its event file at will, and nothing
records whether a run used one, because the strategy must see exactly the same cuts either way.
Building one checks the event file's identities, renders every entry back to its exact bytes and
checks the terminal book digest. An event file the native code can't represent has no cut file,
and is decoded by `replay.streams.protocol.Decoder` as before.

The native module is optional. `replay/native/build.py` installs it for one Python.
"""

import fcntl
import os
import shutil
import sys
from pathlib import Path

from replay import event_file
from replay.streams.protocol import SECTIONS, Cut, Decoder, ProtocolError, _SectionBody, decode, freeze, obj, require, uint

API = 1
DIRECTORY = "REPLAY_CUT_FILES"   # where cut files are kept; unset means the plain decoder
SUFFIX = ".cut2"                 # changes with the file format
FREE_RESERVE_BYTES = 5 * 1024 ** 3

try:
    import replay_cutfile as native
except ImportError:
    native = None
if native is not None and native.API != API:
    print(f"replay_cutfile has interface {native.API}, not {API}; using the plain decoder", file=sys.stderr)
    native = None


def prepare(package, receipt):
    """This event's cut file, built if missing; None when the plain decoder must be used."""
    root = os.environ.get(DIRECTORY)
    if native is None or not root:
        return None
    logical, stored = receipt["logical"], receipt["stored"]
    path = Path(root) / (logical["sha256"] + SUFFIX)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(".lock").open("w") as lock:   # jobs that share an event build it once
            fcntl.flock(lock, fcntl.LOCK_EX)
            if path.is_file():
                os.utime(path)
            else:
                require(shutil.disk_usage(root).free > stored["byte_length"] + FREE_RESERVE_BYTES, "not enough free disk")
                native.convert(str(Path(package) / event_file.STREAM_NAME), str(path),
                               (logical["sha256"], logical["byte_length"], logical["line_count"]),
                               (stored["sha256"], stored["byte_length"]))
        return path
    except (OSError, ValueError, ProtocolError) as error:
        print(f"no cut file ({error}); using the plain decoder", file=sys.stderr)
        return None


def trim(root, limit_bytes):
    """Delete the least recently used cut files over the limit. A run that has one open keeps reading it."""
    kept = 0
    for path in sorted(Path(root).glob("*" + SUFFIX), key=lambda p: p.stat().st_mtime, reverse=True):
        kept += path.stat().st_size
        if kept > limit_bytes:
            path.unlink(missing_ok=True)
            path.with_suffix(".lock").unlink(missing_ok=True)


def _open(path, receipt, limit, sections):
    # The initial record keeps its full validation by the original decoder.
    decoder = Decoder(event_file.NEUTRAL_ID, event_file.NEUTRAL_ID, receipt["initial"], limit, sections=sections)
    books = {}
    reader = native.Reader(str(path), "events" in decoder.sections, "deps" in decoder.sections,
                           Cut, _SectionBody, decoder.books, books, ProtocolError)
    require((reader.logical_sha256, reader.stored_sha256, reader.entries)
            == (receipt["logical"]["sha256"], receipt["stored"]["sha256"], receipt["entries"]), "cut file binding")
    first = decoder.apply(reader.initial.encode())
    require(set(books) == set(decoder.books), "cut file plans")
    decoder._books.update(books)
    return decoder, reader, first


def cuts(package, receipt, limit, sections=SECTIONS):
    """Yield every decoded cut, natively when possible. Provisional until exhausted."""
    opened = None
    for _ in range(2):   # a damaged cut file is rebuilt once; nothing has been yielded yet
        path = prepare(package, receipt)
        if path is None:
            break
        try:
            opened = _open(path, receipt, limit, sections)
            break
        except (OSError, ValueError, ProtocolError) as error:
            print(f"unusable cut file ({error}); deleting it", file=sys.stderr)
            path.unlink(missing_ok=True)
    if opened is None:
        yield from event_file.cuts(package, receipt, limit, sections)
        return
    event_file.verify_stored(package, receipt)   # the package still holds the recorded event file
    decoder, reader, first = opened
    yield first
    yield from reader
    record = decode(reader.terminal.encode(), limit)
    body, sequence = obj(record["body"], "cuts risk_cuts books_sha256"), receipt["entries"] - 1
    risk = uint(body["risk_cuts"])
    require(record["kind"] == "terminal" and record["sequence"] == str(sequence)
            and uint(body["cuts"]) == sequence - 1, "terminal count")
    require(risk >= sequence - 1 and risk >= reader.risk_sequence, "terminal risk count")
    require(body["books_sha256"] == reader.books_sha256(), "terminal book digest")
    reader.check_shared()
    yield Cut(sequence, risk + 1, "terminal", freeze(body), decoder.books)
