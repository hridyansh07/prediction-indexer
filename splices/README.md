# Splices

## Optional sports feeds

`hyperliquid` uses one socket for both coins of each outcome. It subscribes
to `l2Book`, `l2`, `bbo` and `trades` per coin and sends application pings.
The initial `trades` batch for each coin stays on `public_book` with the
subscription replies. Subsequent batches use `public_trade` until reconnect.
An empty initial batch counts too: its coin follows the trades acknowledgement
order. The stream label survives window rotation without changing payloads.
Reserve capacity for this process: the [per-IP limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits)
are 10 connections, 30 opens/minute, 1,000 subscriptions and 2,000 sends/minute.
Local checks cannot count other processes sharing the address.

`predictfun` uses one compressed socket, authenticates with `PREDICT_FUN_KEY`
in `x-api-key`, and subscribes to `predictOrderbook` and `predictTradingStatus`
per market ID. It echoes heartbeat data after recording the delivery. Both
feeds retain control frames, subscription replies and trade history verbatim.

A splice owns everything in capture that needs a live network connection and
nothing that needs judgement: authentication, subscription, reconnection,
backoff, heartbeats, protocol quirks, the three counters, timestamps, and the
durable append of one envelope per delivery.

It does not own what a frame means, whether it is interesting, what a book looks
like, or whether two markets are the same condition. Those live on the reversible
side of the tape (`replay/`, `analysis/`).

> **A splice does not filter.** What arrives is recorded verbatim, including
> heartbeats and frames of unrecognised shape. A lane filled by several sockets
> leaves out a copy of something it already wrote, and a change to a book it
> cannot place; see [Several sockets, one lane](#several-sockets-one-lane). Every
> other lane writes exactly one record for every message, and
> `BaseSplice._emit_frame` takes no predicate.

A message dropped before anything durable exists can never be reviewed or
recovered. A venue batch is never split (the frame boundary cannot be recovered
once gone). The one framing a splice performs is Socket.IO: the delivery is an
event name plus a payload and the name is not recoverable from the payload, so the
Limitless splice records `{"event": <name>, "data": <payload verbatim>}`.

## Running

One process per feed, deliberately: one venue's outage is not everyone's.

```bash
python3 splices/run.py <feed> [--targets PATH] [--spool-root data/spool] \
    [--segment-seconds 1800] [--writer-queue-capacity 20000] \
    [--fsync-interval-seconds 0.25] [--backoff-max-seconds 60] \
    [--target-poll-seconds 30] [--stop-after-seconds N] [--max-connections N] \
    [--sockets 2] [--snapshot-max-age-seconds 600]     # kalshi and polymarket only
```

`--stop-after-seconds` takes the identical code path as a long run. SIGINT and
SIGTERM cancel the run; the `finally` writes `connection_closing`, fsyncs and
seals the open segment, so a stopped splice leaves a tape that ends with a stated
reason.

| Feed | Spool lane | Envelope venue / stream | Targets file |
|---|---|---|---|
| `polymarket` | `polymarket` | `polymarket` / `public_book` | `data/live/targets_polymarket.json` |
| `polymarket-snapshots` | `polymarket_snapshots` | `polymarket` / `public_snapshot` (REST `POST /books` poll every `--poll-seconds`) | same file as `polymarket` |
| `polymarket-sports` | `polymarket_sports` | `polymarket` / `reference_event` | none (broadcast) |
| `polymarket-rtds` | `polymarket_rtds` | `polymarket` / `reference_event` | none (broadcast) |
| `limitless` | `limitless` | `limitless` / `public_book` | `data/live/targets_limitless.json` |
| `kalshi` | `kalshi` | `kalshi` / `public_book`, `public_trade`, `public_quote` | `data/live/targets_kalshi.json` |

Limitless is no longer deployed: Compose does not run it and the shipped strategy
gives it no budget. The feed stays here because recorded Limitless tapes are still read.

TxLINE is not in this table. Its two lanes come from a separate Rust recorder that
writes the same envelopes and seals onto a tape of its own:
[`txline/README.md`](txline/README.md).

A broadcast feed refuses a `--targets` file rather than ignoring it. Targets files
are written by the Targeter and read by `targeter.targets.load_targets`; a bad
targets file never takes a live connection down. A missing targets file stops the
splice with exit code 2 before connecting.

The lane, not the venue, is the partition key: Polymarket runs several lanes
whose records all say `venue: polymarket`. Each lane is its own process because
`delivery_index` is dense across one splice's lifetime and two processes sharing a
lane would interleave two counters.

**Kalshi** credentials are `KALSHI_API_KEY_ID` (alias `KALSHI_API_KEY`) plus
`KALSHI_PRIVATE_KEY_PATH` or `KALSHI_PRIVATE_KEY_PEM`; see `.env.example`.
`run.py` checks them before connecting, so a missing key prints setup text rather
than a 401 inside a reconnect loop. Each socket carries one subscription for the
whole market list because Kalshi's `seq` is per subscription: splitting it would
give N independent sequences to check. Markets are added, removed and asked for
again with `update_subscription`.

**Polymarket** subscribes in chunks of at most 250 assets: the first in the
`market` frame, the rest as `{"operation": "subscribe"}` messages about a
second apart, jittered by 25% (`SUBSCRIBE_*` in `splices/polymarket/splice.py`).
A probe on 2026-12-19 found the venue's limit is per message, not per socket:
one frame of 700 assets got a `book` for 99.6% of them, one of 800 or more for
under 1%, silently, while 4,000 assets in 250-asset chunks on one socket got
99.6%. The later chunks go out between receives (`flush`), so arriving snapshots
are read and stamped on time, and `subscription_sent` is written once per socket,
after its last chunk. Markets added later are sent the same way.

Fidelity differs by venue and travels with the data (`delivers_deltas` on every
`connection_opened`):

| Venue | Cursor | Detects a dropped message? |
|---|---|---|
| Polymarket market channel | `unsequenced`; the splice checks the per-market `epoch` and `seq` while merging | Yes, at capture: a hole ends the book on the tape (`books_ended`) unless the other socket has it |
| Limitless | `snapshot.last_update_id` from `version` (else `snapshot.source_time_ms`, else `unsequenced`) | No: monotonic per market but sparse and overlapping across markets; orders and dates a book, so a stale book is detectable, a missing one leaves no hole |
| Kalshi | `unsequenced`; `seq` numbers one socket's messages, so the splice checks it per socket before merging | Yes, at capture: a jump in `seq` replaces that socket |

A Kalshi tape written before the lane was merged carries `update_range` cursors
from `seq`. The ingester and replay still read them.

## Several sockets, one lane

The Kalshi and Polymarket lanes are filled by two sockets (`--sockets`), opened
ten seconds apart. Both carry every market. `splices/common/merge.py` decides
which copy of each update is written, and `splices/common/merged.py` runs the
sockets. The tape holds each update once and reads as one connection.

**How a repeat is recognised**

| Message | Told apart by |
|---|---|
| Polymarket `book`, `price_change` | the market's `epoch` and `seq`, which go up by exactly one per change |
| Kalshi `orderbook_snapshot`, `orderbook_delta` | the market's `clock`, and the delta's place among those with the same clock |
| Kalshi `trade` | `trade_id` |
| Kalshi `ticker` | not comparable, so only the first open socket's copies are written |
| Polymarket trades and everything else about a market | the whole message, counted per socket, so two real messages that are alike are both kept |
| Any other shape, `PONG`, replies to commands | never compared, always written |

A Polymarket `price_change` batch in which only some entries are new is written
with just those, each the venue's exact text. No other payload is altered.

**What is left out**, counted per socket in `socket_report`: `repeats`, and
`early` changes, which are for a market whose book this socket has not been sent
yet (they cannot be placed, and the book that follows includes them).

**When a socket is replaced:** the connection drops, a Kalshi `seq` jumps, three
heartbeats go unanswered, a subscription is never acknowledged, or it has had no
market data for 15 seconds while the other one did. The other socket carries on,
and the lane keeps its `connection_epoch`. It ends only when no socket is left.

**When a book ends on the tape:** if no remaining socket can carry a market on
from where the tape is, or the venue sends every socket a book older than the
tape's, `books_ended` names it. Replay stops using that book and no other, and
the splice asks for a new one at once.

**Target changes** are applied on the open sockets and written as
`subscription_updated`, without a reconnect. Nothing else would then ever send a
quiet market's book a second time, so the splice asks for one when the last on the
tape is older than `--snapshot-max-age-seconds` (default 600, 0 disables). A venue
that refuses such a request only makes the splice pause asking. An empty list
closes the sockets until there is something to watch again: removing a Kalshi
subscription's last market removes its filter, and it then covers the exchange.

## Interface

```python
class BaseSplice:
    venue; record_prefix; frame_stream; delivers_deltas
    def open_connection(self) -> AsyncContextManager[Transport]
    async def send_subscription(self, transport, targets)
    async def send_heartbeat(self, transport)            # default: none
    async def after_frame(self, transport, message)      # runs after the write
    def stream_for(self, message) -> str                 # default: frame_stream
    def frame_cursor(self, counter, message) -> dict | None
    def connection_detail(self, targets) -> dict

class MergedSplice(BaseSplice):                          # Kalshi, Polymarket
    dense_positions; refresh_interrupts_book
    def merge_frame(self, socket, text) -> tuple[str, str] | None  # (stream, payload)
    async def subscribe(self, transport, socket, assets)
    async def change_subscription(self, transport, socket, added, removed) -> bool
    async def request_books(self, transport, socket, assets) -> bool
    async def flush(self, transport, socket, now)        # default: none
```

`Transport` is pull-based (`send` / `recv` / async context manager); venues that
push through callbacks adapt onto a queue so there is one implementation of the
ordering and counting rules. `after_frame` is called after the record is written,
so it cannot become a filter.

## Connection lifecycle

One epoch per connection, identified by a fresh UUID; `local_counter` restarts at
1. Carrying an epoch across a reconnect would let a delta on the new socket fold
onto a book from the old one. A merged lane has one epoch for as long as any of
its sockets is open, because the merge proves that each change follows the book
before it. Reconnect backoff is exponential with jitter.

Lifecycle and faults are written into the same tape as the frames they explain, as
`stream: process` records whose payload is `{"event": ..., ...}`:

| Event | Kind | When |
|---|---|---|
| `connection_opened` | control | after connect; carries target and metadata digests, asset ids, `clock_scope`, `delivers_deltas`, fsync interval, repaired bytes |
| `subscription_sent` | control | after the subscribe message (after the last one when the subscription is chunked); a merged lane adds `socket` |
| `subscription_changed` | control | targets digest moved; carries added/removed, then reconnects |
| `subscription_updated` | control | merged lanes: the same, applied without reconnecting |
| `books_ended` | control | merged lanes: `asset_ids` whose books no socket can carry on |
| `books_requested` | control | merged lanes: books asked for again, with `reason` `missing` or `old` |
| `socket_opened` | control | merged lanes: one of the sockets opened |
| `socket_closed` | control or fault | merged lanes: one of them closed; a fault when it failed, with the error |
| `socket_report` | control | merged lanes, every minute and at close: `frames`, `written`, `trimmed`, `repeats`, `early`, `holes` so far |
| `target_metadata_changed` | control | catalogue metadata moved while the asset subscription did not; no reconnect |
| `connection_closing` | control | time limit or cancellation |
| `connection_failed` | fault | exception; type, truncated message, seconds open (merged lanes write `socket_closed`) |
| `connection_closed` | control | always, in `finally` |
| `targets_unreadable` | fault | targets file broke while connected |
| `frame_not_utf8` | fault | binary frame that would not decode (recorded with replacement characters) |

## Durable append: segments and seals

`Spool` is a facade over `splices/common/writer.py` (queue, drain coroutine, one
writer thread) and `splices/common/segment.py` (one file and its seal).

```text
<spool-root>/lane=<lane>/date=<YYYY-MM-DD>/
  <YYYYMMDDTHHMMSS000000>-<index:03d>-<segment-id>.ndjson.open   writer-owned
  <...>.ndjson                                                    renamed, not yet committed
  <...>.seal.json                                                 the commit marker
```

- **A segment is one UTC-aligned window** (`--segment-seconds`, default 1800, must
  divide 86400). A reconnect does not roll a file, so a segment holds several
  connection epochs; `connection_epoch` on each record is the marker between their
  `local_counter` runs.
- **The seal is the commit marker.** An `.ndjson` without a valid seal is not
  evidence. Seal order: fsync data, rename `.open` to `.ndjson`, fsync directory,
  write the seal through a temp file and atomic rename, fsync directory again.
  Directory-fsync errors propagate: an unsuccessful directory sync is an
  unsuccessful seal.
- **Segment index.** A restart inside a window opens a second segment for it, so the
  zero-padded index (read from disk) keeps file order equal to receive order.
- **Quiet lanes seal an empty segment** (digest of zero bytes), so a reader can tell
  "nothing arrived" from "not finished yet".
- **Seal contents** (`seal_version` 1, closed set read by the Rust `indexer-segment`
  crate): `lane_id`, `window_start_ns`, `window_end_ns`, `data_file`, `byte_length`,
  `line_count`, `sha256` (plain digest, maintained incrementally), first/last
  `delivery_index` and `visible_ns` (null when empty), `visible_non_decreasing`,
  `delivery_index_dense`, `segment_id`, `segment_index`, `seal_reason` (`boundary`,
  `shutdown`, `recovery`), `ordering_status` (`ok` or `visible_clock_regression`;
  must agree with `visible_non_decreasing`), `epochs`, `repaired_bytes`,
  `created_ns`, `writer_version`, plus writer metrics (`segment_seconds`,
  `queue_capacity`, `queue_high_water`, `queue_full_events`, `segments_sealed`).
- **Backpressure, never loss.** The writer queue is bounded
  (`--writer-queue-capacity`, default 20,000 records) and the producer awaits, so a
  storage stall suspends the receive loop and the kernel socket buffer absorbs the
  rest. A full queue is a storage fault and never reconnects the venue (a reconnect
  opens an unobservable loss window on an unsequenced venue). Past the kernel
  buffer the venue may disconnect us; that is recorded as an ordinary fault and
  the normal reconnect path handles it.
- **Writes are retry-safe.** The file is unbuffered; if an OS write places a prefix
  and fails, the writer truncates back to the last committed offset and retries; if
  rollback fails the segment is poisoned and refuses to seal. `close()` refuses to
  seal while any accepted record is unwritten. Rotation follows each record's own
  `visible_ns`, with a timer only to rotate quiet lanes.
- **Restart.** `delivery_index` resumes from the newest seal (or last complete line),
  not a sidecar state file. A torn final line in an `.open` file is truncated to the
  last newline (the only mutation of a spool, and refused on a sealed segment).
  Orphaned `.open` files and renamed-but-unsealed files are fsynced and
  recovery-sealed.
- **Clocks.** `visible_ns` is `CLOCK_REALTIME` at receipt; `monotonic_ns` is
  `CLOCK_MONOTONIC`. Every `connection_opened` carries `clock_scope`; on Linux the
  `scope_id` is the kernel boot id, and monotonic readings from different processes
  are comparable only when it matches. Elsewhere the id is process-unique and
  `comparable_across_processes` is false. A `visible_ns` that moves backwards logs
  a critical `capture_clock_regression` immediately (injectable alert callback),
  the record is still preserved, and the segment is sealed
  `visible_clock_regression`. At restart the first new `visible_ns` is checked
  against the previous run's last.
- **Arrival.** `visible_ns` is read once our process has woken, decrypted and parsed the
  message. On Linux the Kalshi, Polymarket, Hyperliquid and predict.fun sockets record when the
  machine received it: `hardware_ns` by the network card's clock, `kernel_ns` by the
  system clock ([`common/arrival.py`](common/arrival.py)). Either may be null, and a
  message with neither is written as a v2 record. `--packet-timestamps off` stops it.
  - The kernel answers per read of the TCP stream, so a message has the stamp of the
    read that completed it, and messages completed by one read share it.
  - `visible_ns - kernel_ns` is what our side added, and needs no other clock.
    `hardware_ns` means something beside the other two only while the host keeps the
    system clock on the card's; a card left to itself shows as a constant offset
    from `kernel_ns`. Setting up the host is in
    [`docs/DEPLOYMENT.md`](../docs/DEPLOYMENT.md#packet-timestamps).
  - Replay orders by `visible_ns` as before. We could not have acted sooner.

## Envelope

The one record shape every splice writes and the ingester reads: one line of
newline-delimited JSON per delivery. Each version is **closed**: the Rust parser
rejects unknown fields and requires that version's complete field set.
Construction in `splices/common/envelope.py::build_envelope` validates what the
parser would reject, because by ingest time the socket has moved on.

```json
{"envelope_version":2,"delivery_index":1,"record_id":"pm-427f40aa0c66-3",
 "visible_ns":1785267959274886000,"monotonic_ns":918273645000000,
 "venue":"polymarket","stream":"public_book",
 "connection_epoch":"427f40aa0c6644f3aba2dd55caff2272","local_counter":3,
 "source_cursor":{"type":"unsequenced","counter":3},
 "kind":"venue_frame","raw_payload":"[{\"asset_id\":\"1029797\"}]"}
```

The encoder emits v2 with the keys in the order above (deterministic bytes). A
record without `envelope_version` is v1 (the same fields without `envelope_version`
and `monotonic_ns`) and stays readable. v3 is v2 with `hardware_ns` and `kernel_ns`
after `monotonic_ns`, both always there and at most one of them null. The splices
write v3 for a message whose arrival is known and v2 for everything else, so one tape
holds both. An explicit version other than 2 or 3, a v2
record without `monotonic_ns`, or a v1-shaped record carrying a v2 field is
rejected.

### The three counters

| Field | Whose | Scope | Answers |
|---|---|---|---|
| `delivery_index` | ours | one lane's whole lifetime, dense, survives restarts | in what order did this lane see things |
| `local_counter` | ours | one epoch, dense, starts again with the next | where in this connection |
| `source_cursor` | the venue's | whatever the venue offers, often nothing | what the venue claimed about its own continuity |

Replay orders by the first two plus `visible_ns`; the venue cursor is evidence
about the venue, never an ordering.

### Fields

| Field | Type | Rule |
|---|---|---|
| `envelope_version` | uint | `2` or `3`; absent means v1 |
| `delivery_index` | uint | ASCII digits only; `1.0`, `1e2`, `true` rejected |
| `record_id` | string | `<record_prefix>-<epoch>-<local_counter>`; non-empty ASCII with no quote, backslash or control character (the parser borrows the bytes without unescaping) |
| `visible_ns` | uint | receive time, `CLOCK_REALTIME` ns |
| `monotonic_ns` | uint | from v2; `CLOCK_MONOTONIC` ns |
| `hardware_ns` | uint or null | v3 only; the network card's receive time, ns |
| `kernel_ns` | uint or null | v3 only; the kernel's receive time, `CLOCK_REALTIME` ns |
| `venue` | enum | `polymarket` `kalshi` `limitless` `txline` `hyperliquid` `predictfun` `internal` |
| `stream` | enum | `public_book` `public_snapshot` `public_trade` `public_quote` `reference_event` `process` |
| `connection_epoch` | string | same rules as `record_id`; new UUID per connection, or per run of overlapping sockets in a merged lane |
| `local_counter` | uint | dense from 1 within the epoch |
| `source_cursor` | object or null | always present; `null` is legal, absence is not |
| `kind` | enum | `venue_frame` `control` `fault` |
| `raw_payload` | string | the frame verbatim as a JSON string, never parsed structure (a partly repeated Polymarket batch keeps only its new entries) |

`control` exists so a clean connect is not filed under `fault`. The venue, stream
and kind vocabularies are asserted equal to the Rust `wire_enum!` declarations by
`tests/test_envelope.py`, because the ingester rejects an unknown spelling at
ingest, long after the socket moved on. `reference_event` streams (sports game
state, spot price) carry a real venue, never `internal`, since whoever operates the
feed owns its delivery latency.

### `source_cursor` variants

```text
{"type":"unsequenced","counter":N}                              no venue continuity
{"type":"snapshot","last_update_id":N}                          snapshot carrying an id
{"type":"snapshot","source_time_ms":N}                          snapshot carrying only a time
{"type":"update_range","first":A,"last":B,"previous_last":C}    delta stream
```

Consumers must not assume `last_update_id` is dense.

> **A cursor records what the venue asserted, never what the splice inferred.**
> That is why a merged lane writes `unsequenced` even for Kalshi: its `seq`
> numbers one socket's messages, and a tape made from two with the repeats taken
> out would show gaps that never happened. The splice checks `seq` on each socket
> itself, and what it finds is on the tape as `socket_closed` and `books_ended`.

## Why a file and not a socket

The envelope travels as NDJSON in append-only segments the splice fsyncs and the
ingester reads. A socket would be lossy exactly when it matters: frames pushed to
a down or backpressured ingester exist only in splice memory. With a file the
splice fsyncs bytes it owns and the ingester may be absent for an hour at no cost.
The file is the protocol.

## Tests

`tests/test_envelope.py`, `test_capture_clock.py`, `test_segment.py`,
`test_spool.py`, `test_writer_queue.py`, `test_sealed_capture_failure_proofs.py`,
`test_merge.py` (the merge rules, including random interleavings of two sockets),
`test_merged_splice.py` (the lane), and `test_polymarket_splice.py` /
`test_kalshi_splice.py` (offline, scripted sockets).
