"""Small offline strategy boundary: pinned inputs and bounded durable NDJSON."""

import hashlib
import os
from collections.abc import Mapping
from pathlib import Path

from replay.preparation import encoded, load_snapshot, sha
from replay.streams.protocol import obj, require
from replay.supervisor import fsync_directory

try:
    import orjson
except ImportError:  # readers of finished output may run without it
    orjson = None
_LINE = 1 << 10 | 1 << 5  # orjson.OPT_APPEND_NEWLINE | orjson.OPT_SORT_KEYS


def stream_sections(spec):
    """Resolve delivery capabilities before participant launch, never in strategies."""
    from replay.strategies import canonical_reference, load_entrypoint
    from replay.streams.protocol import SECTIONS, declared_sections

    reference = canonical_reference(spec["factory"])
    if reference in {
        "replay.strategies.bundle_coverage:build",
        "replay.strategies.bundle_coverage.strategy:build",
        "replay.strategies.market_profile:build",
        "replay.strategies.market_profile.strategy:build",
    }:
        return frozenset(("record", "events"))
    factory = load_entrypoint(reference)
    declaration = getattr(factory, "sections", None)
    return declared_sections(declaration(spec["config"]) if declaration else SECTIONS)


_SCALARS = frozenset((str, int, bool, float, type(None)))


def plain(value):
    """Copy immutable SDK metadata into JSON containers, without copying books."""
    # Exact built-in types first: the ABC check costs more than the copy.
    kind = type(value)
    if kind in _SCALARS:
        return value
    if kind is dict:
        return {k: v if type(v) in _SCALARS else plain(v) for k, v in value.items()}
    if kind is list or kind is tuple:
        return [v if type(v) in _SCALARS else plain(v) for v in value]
    if isinstance(value, Mapping):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    return value


class PreparedInput:
    def __init__(self, config):
        config = obj(plain(config), "version snapshot_directory snapshot_sha256")
        require(type(config["version"]) is int and config["version"] == 1)
        sha(config["snapshot_sha256"])
        require(type(config["snapshot_directory"]) is str)
        self.sha256 = config["snapshot_sha256"]
        self.snapshot = load_snapshot(
            config["snapshot_directory"], expected_sha256=self.sha256
        )
        require(
            self.snapshot["plans"],
            "no native risk plans: entirely uncaptured probe unsupported by transport",
        )
        self.bound = False

    def bind(self, initial):
        require(not self.bound, "initial already bound")
        snapshot = self.snapshot
        for field in ("pins", "start_ns", "end_ns", "lower_bound"):
            require(
                initial[field] == snapshot["config"][field],
                "snapshot/transport " + field,
            )
        require(initial["plans"] == snapshot["plans"], "snapshot/transport plans")
        self.bound = True


_SCALARS = frozenset((str, int, bool, type(None)))
_CONTAINERS = frozenset((dict, list, tuple))


def _built_in(values):
    """Whether everything inside is an exact str, int, bool, None, dict, list or tuple."""
    kinds = set(map(type, values))
    if kinds <= _SCALARS:
        return True
    if not kinds <= _SCALARS | _CONTAINERS:
        return False
    for value in values:
        kind = type(value)
        if kind in _CONTAINERS and value and not _built_in(value.values() if kind is dict else value):
            return False
    return True


def encoded_line(value):
    """``encoded(value) + b"\\n"``.

    For exact built-in types without floats orjson writes the same bytes; what it
    refuses (wide integers, other key types, lone surrogates) takes the slow path.
    """
    if orjson is not None and type(value) is dict and _built_in(value.values()):
        try:
            return orjson.dumps(value, option=_LINE)
        except TypeError:
            pass
    return encoded(value) + b"\n"


class LineWriter:
    """Exclusive provisional file, one encode/hash/write, bounded independently of tape."""

    def __init__(self, path, *, max_bytes, max_records, max_line_bytes):
        self.path = Path(path)
        self.temporary = self.path.with_suffix(self.path.suffix + ".open")
        require(not self.path.exists(), "existing output")
        self.stream = self.temporary.open("xb")
        self.max_bytes, self.max_records, self.max_line_bytes = (
            max_bytes,
            max_records,
            max_line_bytes,
        )
        self.size = self.count = 0
        self.hash = hashlib.sha256()

    def append(self, value):
        payload = encoded_line(value)
        if len(payload) > self.max_line_bytes:
            require(False, f"output line budget: {self.path}; "
                    f"line_bytes={len(payload)} max_line_bytes={self.max_line_bytes}")
        if self.size + len(payload) > self.max_bytes or self.count >= self.max_records:
            require(False, f"output budget: {self.path}; "
                    f"logical_bytes={self.size + len(payload)} max_bytes={self.max_bytes} "
                    f"records={self.count + 1} max_records={self.max_records} "
                    f"next_line_bytes={len(payload)}")
        self.stream.write(payload)
        self.hash.update(payload)
        self.size += len(payload)
        self.count += 1

    def finish(self):
        self.stream.flush()
        os.fsync(self.stream.fileno())
        self.stream.close()
        require(not self.path.exists(), "existing output")
        self.temporary.rename(self.path)
        fsync_directory(self.path.parent)
        return {
            "sha256": self.hash.hexdigest(),
            "byte_length": self.size,
            "records": self.count,
        }
