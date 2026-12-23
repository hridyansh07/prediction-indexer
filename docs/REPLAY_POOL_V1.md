# Replay pool V1

Status: **implemented** (`replay/pool/`) and tested across two physical machines: macOS on
ARM and WSL 2 on x86-64. See [§9](#9-verification) for what was checked and what was not.

The replay pool shares replay work between machines you own. One machine, the
**coordinator**, keeps the job list and the files. Every other machine runs a **worker**
that asks for a job whenever it is free, downloads what the job needs, runs it and sends
the result back. No worker needs a copy of the captured data. Nothing is split in
advance, and a worker may join, leave or crash at any time.

It does not replace the [local bench](LOCAL_REPLAY_BENCH_V1.md) for one-off checks, or
the [corpus runner](../replay/corpus/README.md). `export` writes pool results in that
runner's per-event layout for the downstream tools (§8).

## 1. Parts

| Part | Runs on | Needs |
|---|---|---|
| Coordinator (`serve`) | one always-on machine | disk for event packages and results |
| Worker (`work`) | any machine, including the coordinator | CPU, Python, a local disk cache |
| Builder (`work --build-from`) | a machine holding the canonical store | canonical windows, the two Rust binaries |
| `submit`, `status`, `recheck`, `fetch` | anywhere with a checkout | the token file |

A job is one strategy group over one event. If the event's
[event package](specs/EVENT_FILES_V1.md) does not exist yet, `submit` queues a build job
first, which only a builder with the same build key and that event in its index can take.

## 2. Setup

Every machine needs Python 3.11.4 or newer (tested with 3.13 and 3.14) and a checkout:

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[replay-redis]' 'orjson==<version>' 'zstandard==<version>'
```

The `orjson` and `zstandard` versions must match the submitting machine's
(`.venv/bin/pip freeze`), because stored bytes depend on them. A worker with other
versions is never given the job, and `status` says so. Workers need no Docker, Redis,
Rust or canonical data.

On the coordinator, from a checkout:

```bash
.venv/bin/python -m replay.pool init /path/to/pool          # creates /path/to/pool/token
.venv/bin/python -m replay.pool serve /path/to/pool --host <address>
```

`serve` listens on this machine only unless `--host` names another address. Copy the
token file to each worker over a trusted channel (for example `scp`) and keep its mode
at `600`. Then, on a worker:

```bash
.venv/bin/python -m replay.pool work http://<address>:8787 --token <file> --cache <fast local dir>
```

Useful options: `--slots` (jobs at a time, default cores minus two), `--cache-gb` (default
100), `--name`, and `--until-idle`. On the coordinator itself, `--packages-from
/path/to/pool/packages` uses the stored packages in place of a second copy.

A worker reads ahead: while its slots are busy, `--ahead` more jobs (default 2) fetch their
event file or send their result, so a slot rarely waits for the network. Jobs fetched
ahead count as running in `status`. A worker beside the coordinator reads its packages
directly and fetches nothing. When the cache is full, a fetch waits for a package in use.

**Faster decoding (optional).** `.venv/bin/python replay/native/build.py` compiles the native
decoder and installs it into that environment; it needs Rust and a C compiler, and `--check`
says whether it is there. A worker started afterwards keeps a compact copy of each event file
in its cache (`cuts/`, at most half of `--cache-gb` on top of the event files) and decodes from
that. Results are byte-identical, so workers with and without it mix freely, and results do not
record it. The copy is a cache, not evidence: it is checked against the event file entry by entry
when built, rebuilt if damaged, and skipped for an event it cannot represent. The gain is
largest when several strategies share an event, because the copy is made once.

Give the build spec a `derivative_cache`. Builders then split the raw windows they share,
and hash each raw file once instead of once per event.

On the machine with the canonical store, add
`--build-from SPEC --event-file <replay-event-file binary>` to the same command.

```bash
cargo build --release --manifest-path engine/Cargo.toml -p replay-transport --bin replay-event-file
cargo build --release --manifest-path engine/Cargo.toml -p replay-normalizers --example materialize_range
```

A machine without a C compiler can run the two builds in the `rust` image named in
`docker/replay-runner.Dockerfile`; only the binaries are needed afterwards.

**WSL 2.** Other machines cannot reach a WSL port by default. Running a VPN such as
Tailscale inside WSL and passing its address to `--host` avoids port proxies and firewall
rules, and encrypts the traffic. Set Windows not to sleep. `df` inside WSL reports the
virtual disk's limit; the real limit is the free space on the Windows drive holding it.

## 3. Running a strategy

```bash
.venv/bin/python -m replay.pool submit http://<address>:8787 --token <file> SPEC \
  --event-file <replay-event-file binary> [--group NAME] [--bundle ID] [--limit N]
.venv/bin/python -m replay.pool status http://<address>:8787 --token <file>
.venv/bin/python -m replay.pool fetch  http://<address>:8787 --token <file> SUBMISSION DIR
```

SPEC is a [corpus spec](../configs/corpus/README.md). The pool uses its groups, bundle
selection, index, fees, runner config, canonical store, materializer and derivative
cache. It ignores the image, Redis, limits, ledger and result paths, and refuses groups
with bench `checks`.

## 4. Changes between commits

- **Code is pinned per job.** `submit` uploads the committed code (`HEAD`), and each worker
  runs exactly that archive, whatever its own checkout holds. Uncommitted changes are
  refused unless `--allow-dirty`, which still sends `HEAD`.
- **Results are keyed by declared versions, not commits:** event package, group name,
  factory, reader, settings, `STRATEGY_VERSION` and `REPLAY_SEMANTICS_VERSION`. The same key
  is never run twice. If output can change, bump the version, as in the corpus runner's
  [version-bump rule](../replay/corpus/README.md#version-bump-rule). `--fresh` reruns anyway.
- A worker refuses a job whose declared versions its code does not have.
- The worker program itself is updated by hand. A protocol change makes an old worker stop
  with a message instead of guessing.

## 5. What happens when something breaks

| Event | Result |
|---|---|
| Worker crashes, sleeps or loses network | its loan expires after 120 s and another worker gets the job |
| It comes back with a finished result | the result is accepted, or compared if another one arrived first |
| Job fails | retried once, on another machine if there is one; then `failed`, with the reason in `status` |
| Job kills five workers in a row | `failed`, not retried forever |
| Coordinator restarts | loans, uploads and unfinished checks resume; workers wait and retry |
| Transfer is cut | resumes from the last received byte; a wrong hash restarts it |
| Coordinator disk below 5 GB free | no new jobs are lent; running ones finish |

## 6. Trusting a result

The coordinator marks a job done only after a separate process has hashed every file,
matched the run to its job and event file, and read it with the strategy's own completed
reader. `recheck SUBMISSION N` runs N finished jobs again, on a different machine when
there is one, and compares the bytes. Two different results for one job become
`mismatch`: both are kept, and neither is silently preferred.

## 7. Access

Every request and reply is signed with the shared token (HMAC-SHA-256, fresh nonce, five
minutes of clock tolerance). The token itself is never sent, and job processes never see
it. Traffic is authenticated but **not encrypted**, so use a trusted home network or a
private VPN, and never expose the port to the internet.

Anyone holding the token can submit code that every worker will run. Treat it like an SSH
key. A build job inherits its worker's environment, because preparing game state reads
the archive settings; replay jobs get a minimal one.

## 8. Storage

```
pool/
  token  pool.sqlite3
  code/<sha256>.tar
  packages/<package sha256>/
  results/<job sha256>/{result.json,run/}
  incoming/                     uploads that are not checked yet
```

Results are stored per event **and** strategy. A completed-result reader must run with the
event package as its working directory; `fetch` copies both.

### For extraction and aggregation

Those tools read the corpus runner's layout, one directory per event. `export` writes it
from a fetched copy:

```bash
python -m replay.pool fetch http://<addr>:8787 --token <file> SUBMISSION COPY
python -m replay.pool export COPY RESULTS_ROOT      # RESULTS_ROOT/<key>/<bundle_id>/
```

Strategy output files are copied unchanged and checked against the hashes the coordinator
accepted. An event is exported only when every strategy of the submission has a result;
the others are named and the exit status is 1. Running it again adds events that finished
since. The key covers the build key, strategy settings and versions, so results of
different settings never share a directory.

The pool runs each strategy alone, so the one attempt directory there joins what were
separate runs, and `run/SUCCESS.json` is not a supervisor document. Each run's own
documents are under `pool/<group>/`. `corpus verify --deep` does not apply to an export.

Nothing is deleted automatically on the coordinator. After a build-key change the old
packages stay until an operator removes them. Workers evict their least recently used
cached packages.

### Events whose server or run archive is gone

A committed corpus result keeps the selection records and outcomes it was prepared from.
`python -m replay.pool.saved_contexts OUT RESULT...` turns such results into a
[targeter bundle index](specs/TARGETER_BUNDLE_INDEX_V1.md), so current code can prepare
those events again. Its outcomes are the ones saved then, not re-derived.

## 9. Verification

Checked on two real events with seven strategies each (2026-12-22):

- 100 strategy output files byte-identical to the Docker bench on the same commit, first
  with two workers on one machine, then split between two machines;
- event packages built on either machine from its own canonical copy are identical, and
  both machines compute the same build key;
- a worker and then the coordinator killed mid-run, and one worker's network cut for 150
  seconds: every job finished, late results were accepted, duplicates matched.

Not checked yet: a run over many events, game-state packages on real data, and starting
the services at boot.
