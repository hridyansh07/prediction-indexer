# Event files V1

Status: **implemented**: the writer (`engine/crates/transport/src/event_file.rs`,
binary `replay-event-file`), the runner and reader (`replay/event_file.py`), and the
event package (`replay/pool/package.py`). Used by the [replay pool](../REPLAY_POOL_V1.md).
Extends [REPLAY_STREAMS_V1.md](../REPLAY_STREAMS_V1.md) and
[REPLAY_SUPERVISOR_V1.md](../REPLAY_SUPERVISOR_V1.md); neither changes.

## 1. What it is

An event file is what the Rust publisher would send to Redis for one event, saved to
disk. A strategy that reads it needs no canonical windows, derivatives, Redis or
Docker, and produces the same output bytes as a Redis run of the same code. Only
`content_receipt.json` differs, because it names the run.

The file is derived evidence. It can always be rebuilt from canonical windows, and it
is never edited in place.

## 2. Files

`stream.ndjson.zst` is exact NDJSON in one Zstandard frame under the repository's
[codec contract](../../encoder/README.md): level 3, checksum, no dictionary. Every
stream entry is three lines, in publisher order: `record`, `events`, `deps`. An absent
field is `null`.

`stream_receipt.json` is written last and is the commit marker. It binds the event file
and wire versions, the initial message, the entry count, and the logical and stored
identities. Readers decode in a bounded stream and refuse a truncated, extended,
edited or mismatched file before any `SUCCESS.json` exists.

The run, attempt and group identity inside the file is the constant `event-file`, so
one file serves every strategy and every run.

## 3. Runs from a file

`replay.event_file.run` drives one strategy group through the ordinary adapter and
writes a run directory with a version-2 `run.json`, which binds the event file's
logical SHA-256 and entry count. `supervisor.read_success` accepts both versions, so
the fast and deep completed-result readers work unchanged. The attempt ID is derived
from the inputs. Paths are relative to the event package, so the same job writes the
same bytes on every machine.

## 4. Event package

| Path | Content |
|---|---|
| `stream.ndjson.zst`, `stream_receipt.json` | the event file |
| `context/` | the prepared snapshot and its receipt |
| `fees/<catalog identity>/` | the fee catalog scoped to this event |
| `game_state/game_state.json` | only when the corpus spec prepares game state |
| `package.json` | every file's length and SHA-256, plus the facts below; written last |

`package.json` records the bundle, the build key, the event input hash, the snapshot
hash, the fee and valuation blocks, and `needs`. Its own SHA-256 is the package identity.

## 5. Which strategies a file can serve

The publisher keeps only the cuts some strategy can act on. Every file holds the
ordinary boundaries. Time-shift controls and game timers need extra ones, listed in
`needs` (`shift:<ns>`, `game:<hash>`). A strategy whose needs a file does not cover gets
a new file. A run that still asks for an absent boundary stops with
`v3 retention does not cover`.

## 6. Versions

- `EVENT_FILE_VERSION` covers this layout; `event_package_version` covers the package.
  Readers refuse every other version and say to rebuild.
- The build key hashes both versions, the wire version, the materializer's full
  description, the fee inputs, the game-state setting, the context source and the
  publisher limits. A change to any of them builds new files beside the old ones.
- Strategy settings and strategy code are not part of the build key.
- A Rust publisher or Risk change that alters output must bump `EVENT_FILE_VERSION` (new
  files) and `REPLAY_SEMANTICS_VERSION` (new job identities). A contract test pins the
  output of a fixed input to the version, so forgetting fails the engine tests.

## 7. Verification

`cargo test -p replay-transport` covers the writer. `replay/tests/test_event_file.py`
compares every shipped strategy with its Redis-path output and covers damaged files.
