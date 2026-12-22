# Corpus runner

`python -m replay.corpus {run,status,verify} SPEC` replays every retired bundle
through every strategy group in a corpus spec. It keeps one committed result per
bundle under `results_root/<corpus key[:16]>/<bundle>/`, and writes
`corpus_receipt.json` last as the commit marker.

## Per bundle

1. Resolve the bundle's history from Universe or the targeter bundle index.
2. Materialize from the read-only `canonical_store` through a disposable overlay.
   The canonical store is never written.
3. Prepare the context. The outcomes must be available. If preparation
   records them as unavailable, the context is prepared again (3 attempts, with
   5 s then 15 s waits). If they never arrive, the bundle fails at stage `outcomes`.
4. Re-scope the fee catalog and, if enabled, prepare game state.
5. Preflight the economic-SDK groups. Groups that would refuse are recorded as
   `excluded_groups`, and the rest of the bundle still runs.
6. Run one bench replay with every group (`docs/LOCAL_REPLAY_BENCH_V1.md`).
   A failed strategy participant leaves `run/<attempt>/<group>/failure.json`.
7. Commit the results: the bench output (without its mounted `in/` inputs), plus
   the prepared `context/context.json` and `context/receipt.json` and, when game
   state is prepared, `game_state/game_state.json`. These label the event and its
   books downstream, and the work directory holding them is deleted.

A SQLite ledger (`ledger`) makes the run resumable. A failed stage is recorded
for that bundle and never stops the corpus. `--retry-failed` reruns failures.
With a Universe URL, the retired-bundle list is cached next to the ledger as
`retired-bundles.json`.

The version-2 corpus key binds each group's canonical factory reference and
declared `STRATEGY_VERSION`, the shared `REPLAY_SEMANTICS_VERSION`, the materializer
describe, the verbatim groups and `game_state`. Git commit/dirty state, Dockerfile,
runner config, Universe URL, fees and limits do not define this semantic key.
Bundle selectors, paths and the derivative cache also stay out of it. A dirty
checkout is still refused unless you pass `--allow-dirty`; commit before a real
run. The source commit remains the bench image's `REPLAY_IMAGE_REVISION` and is
recorded with the dirty flag as best-effort ledger provenance in `source:<key>`,
next to `image_id:<key>`. A different recorded source commit warns, but does not
fail or change result bytes.

## Version-bump rule

- **Bump `STRATEGY_VERSION`** in the strategy package for any change that can
  alter that strategy's outputs.
- **Bump `REPLAY_SEMANTICS_VERSION`** in `replay/semantics.py` for any such change
  in shared layers: the economic SDK, streams, strategy SDK, adapter, supervisor,
  and Rust publisher, Risk and wire output semantics.
- **Byte-identical performance changes bump nothing.** Proof is the byte-identity
  validation.
- **A new corpus key means a separate corpus run.** Results are never mixed
  across keys.

`replay/tests/test_strategy_versions.py` guards deterministic fixture outputs for
every shipped strategy against `strategy_version_digests.json`. After an
intentional output change, bump the appropriate version and update the digest
table; the test module includes the command to print it. These small offline
fixtures do not replace byte-identity validation of performance changes.

## Bundle context without a server

A spec names exactly one source: `universe_base_url`, or `targeter_index`, the
absolute path of a [targeter bundle index](../../docs/specs/TARGETER_BUNDLE_INDEX_V1.md)
built by `python -m replay.targeter_index build`. Corpus keys of URL specs are
unchanged.

With an index, each bundle is committed under its own key: the SHA-256 of the
spec's corpus key and its event's `input_sha256`. Rebuilding the index reruns only
the events whose inputs changed. The others keep their results, and a superseded
result stays in place under its old key. Consequences:

- `results_root` has one `<key[:16]>/` directory per event, not one per corpus. A
  reader that lists a single key directory sees one event's bundles.
- `status`, `verify` and `verify --deep` cover the bundles in the spec's current
  index, so that index must be present. Superseded results are not included.
- The image ID is still shared by the whole corpus, and the printed corpus key is
  the one common to every bundle. The index path is not part of any key.
- The retired list is read from the index on every run, never cached, and one
  open index serves keys, history and preparation for the whole run.
- Runs that failed while the index was built are counted on start. Their detail is
  in `index.json` under `failures`. `--bundle` refuses a bundle the index lacks.

## Verification and deep audits

Plain `python -m replay.corpus verify SPEC` remains the rehash-only reader of
`corpus_receipt.json`. For full semantic validation, use
`python -m replay.corpus verify SPEC --deep --bundle ID --bundle OTHER_ID`, or
`--deep --sample N --seed S`. Sampling uses sorted committed results and a local
random generator; the seed defaults to **0**. The two subset selectors cannot
be combined. Without either selector, deep verification selects all committed
results under this spec's corpus key.

Every selected bundle is first rehashed, then audited in its recorded bench
image (`image.id`, or `result.json.image.id` for reused images). The original
configured package readers run unchanged, each group is reported, and one
bundle/group failure does not stop the rest. The committed run and context,
matching spec fee catalog, committed game state when present, and cached
derivatives by address mount read-only at their original `/bench` paths. The
audit has no network, pulls no image, and never rebuilds, fetches, rematerializes,
updates cache bookkeeping or writes a ledger/result.

Resolve prerequisites before launching: an absent image, evicted/corrupt
derivative or fee catalog identity mismatch reports
`<bundle> deep: missing prerequisite <kind> <id>` and skips that bundle; this
does not invalidate its result. Context/game-state prerequisites are also
checked. Exit status is **0** for a complete passing audit, **1** for any result
failure, or **2** when only missing prerequisites prevent completion. The spec
and declared strategy/shared versions and materializer still identify the corpus
key; use the original semantic inputs to select an older corpus.

## Optional persistent derivative cache

Add this field to the corpus spec (version 1); omitting it preserves the
disposable per-bundle path:

```json
"derivative_cache": {
  "root": "/srv/replay/derivative-cache",
  "max_bytes": 21474836480
}
```

Use a dedicated writable local directory, disjoint from `canonical_store`,
`results_root` and `work_root`, on a filesystem supporting flock, atomic rename
and directory fsync. The cache need not share a filesystem with `work_root`.
In Docker the cache path must also be visible to the orchestrator and host
daemon (normally under the mounted `CORPUS_ROOT`). `max_bytes` is a positive
integer, in bytes; this example allows 20 GiB of immutable derivative files
plus immutable index JSON. Mutable lease, lock and touch bookkeeping is excluded
from this cap.

`index/<key hash>.json` maps exact window bounds, canonical receipt SHA-256 and
the complete `materialize_range --describe` Producer to a derivative address
and receipt SHA-256. Entries have closed `index_version: 1` documents, published
by file fsync, atomic rename and directory fsync. Derivatives are installed at
`derivatives/<address>/` using the existing stage-and-rename installer. Every
hit re-hashes the receipt and all four receipted files and checks source/producer
bindings. Invalid entries are dropped and rebuilt; a corrupted directory still
used by another live lease is not replaced, and the rebuild stays private.

Every bundle still preflights every canonical receipt. Only missed windows are
restored through the existing Python archive-identity checks, then materialized
in contiguous runs. A nonempty three-window test proves the middle window's
address, receipt pin and all five files are identical when built alone. The
materializer creates a fresh normalizer per exact window; there is no range
fallback for the current Producer.

A bundle holds `leases/<pid>-<unique>.json` through preparation, bench and result
commit, removing it in `finally`. Each lease inode is flocked: stale dead-process
leases are reclaimed without relying on PIDs shared across container namespaces.
Touch files record entry LRU. Under exclusive `root/lock`, startup reclaims crash
stages and trims old unleased entries; after misses have materialized, admission
counts exact derivative and index bytes, evicts unleased LRU entries and
installs atomically. No eviction is performed by that bundle during its bench;
other lanes may evict only addresses outside live leases.

Bundles built at the same time prepare a shared window once: a bundle holds
`building/<key hash>` (flock, taken in window order) for each window it is
preparing, and one that needs the same window waits and then reads it from the
cache. Bundles without a common missing window do not wait for each other.

If an entry cannot fit, the bundle continues with a verified private derivative
under its work directory. The cache remains within `max_bytes` after admission;
live entries are never evicted to make room. All-hit bundles use the cache's
derivative directory read-only at `/bench/in/derivatives`; mixed bundles also
mount private derivatives read-only at `/bench/in/private-derivatives`. There are
no symlinks, hardlinks or per-bundle copies of cache hits.

Ledger `detail.derivative_cache` records `hits`, `misses` and `cache_bypass`
windows/reasons (`max_bytes`, `live_leases`, `corrupt_derivative_in_live_lease`),
including failures after staging. Diagnostics do not enter result receipts or
the corpus semantic key. Cached/uncached bundle receipts, pins and derivative
bytes remain identical. The disposable verifying sink need not re-stream
already hash-verified derivatives; durable object stores still receive them.

## Running everything in Docker

`compose.corpus.yaml` runs the orchestrator in a container
(`docker/corpus-runner.Dockerfile`). That container holds Python, the Linux
materializer, git and the Docker CLI. It runs the mounted checkout, and each
bundle's bench containers are started through the host's Docker socket.

The host daemon resolves bind mounts, so the data root and the checkout are
mounted at the same path inside and outside. Every path in the spec is a host
path, and must sit under `CORPUS_ROOT` or `CORPUS_REPO`. The spec's
`materializer` is `/usr/local/bin/materialize_range`, inside the image.

```bash
export CORPUS_ROOT=$HOME/pi-data CORPUS_REPO=$HOME/prediction-indexer \
       CORPUS_UID=$(id -u) CORPUS_GID=$(id -g) \
       DOCKER_GID=$(getent group docker | cut -d: -f3)
cd "$CORPUS_REPO"
docker compose -f compose.corpus.yaml build
docker compose -f compose.corpus.yaml run --rm corpus run    "$CORPUS_ROOT/corpus/smoke-spec.json"
docker compose -f compose.corpus.yaml run --rm corpus status "$CORPUS_ROOT/corpus/smoke-spec.json"
docker compose -f compose.corpus.yaml run --rm corpus verify "$CORPUS_ROOT/corpus/smoke-spec.json"
```

### Stopping a run

Killing only the compose client (Ctrl-C on `docker compose run`) does not stop the
run: the orchestrator keeps going inside the container. Run with a fixed name and
signal the container from another shell:

```bash
docker compose -f compose.corpus.yaml run --rm --name corpus-run corpus run "$CORPUS_ROOT/corpus/smoke-spec.json"
docker kill --signal=INT corpus-run   # clean stop
docker stop corpus-run                # SIGINT, then SIGKILL after the 2 minute grace period
```

The compose file sets `init: true` (tini forwards the signal to the orchestrator),
`stop_signal: SIGINT` and `stop_grace_period: 2m`. On SIGINT the current bundle's
bench removes its containers, network and image, and writes `result.json` and
`orchestration.json`. The corpus then stops with exit 130. That bundle's ledger
row stays `running` and no result or receipt is committed for it, so the next run
redoes it (`attempts` is incremented). The bundle's scratch work directory is
deleted, including the interrupted bench output; the redo recreates it from nothing.
A SIGKILL (grace period exceeded) skips cleanup: remove leftover `bench-corpus-*`
containers and networks by hand, then rerun.

A `targeter_index` must also sit under `CORPUS_ROOT` or `CORPUS_REPO`. The
container uses host networking, so `universe_base_url` can point at a
Universe tunnel on the host's loopback (for example
`ssh -f -N -L 18080:127.0.0.1:8080 <universe host>`).

Clean up afterwards. The first bundle builds the replay image, and later
bundles reuse it by ID through the ledger. Remove the images and build cache
once the corpus is done.
