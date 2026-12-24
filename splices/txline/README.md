# TxLINE recorder

Records TxLINE's two event streams, scores and odds, exactly as sent, each message
with our receive time. It does not read what a message means: there is no parser or
normalizer yet, and `engine/` skips these records.

| Lane | Source | Envelope stream |
|---|---|---|
| `txline_scores` | `GET /api/scores/stream` | `reference_event` |
| `txline_odds` | `GET /api/odds/stream` | `public_quote` |

A stream carries only the games the API key has booked.

## Running

```bash
cargo run --release -- <spool-root> [--stop-after-seconds 60]
```

`TX_LINE_API_KEY` comes from the environment. In Compose the service is
`splice-txline`, with `finalizer-txline`, in the `txline` profile
([`docs/DEPLOYMENT.md`](../../docs/DEPLOYMENT.md#optional-feeds)). SIGTERM and SIGINT
seal the open segments before the process ends.

## The tape

Envelopes, segments, seals and canonical windows are the ones every lane uses
([`splices/README.md`](../README.md), [`ingester/FORMATS.md`](../../ingester/FORMATS.md)),
under `txline/spool` and `txline/canonical`. A reader of the venue tape reads this one
by being given the other root.

One stream event is one record. `raw_payload` is a JSON object with the event's own
fields, each present only if it was sent:

```json
{"id":"1798132800000:460","data":{"FixtureId":1,"Ts":1798132849145}}
{"event":"heartbeat","data":{"Ts":1798132893}}
```

- `data` is the server's text, byte for byte. If it is not JSON it is a string.
- `id` is `<time>:<index>`. The time is the start of a five-minute batch, not the time
  of the event. The event's own time is `data.Ts`, in milliseconds.
- `visible_ns` is when we received it. Odds arrived a median of 29 s after `Ts` over
  7,633 messages, so `Ts` says when TxLINE priced it and only `visible_ns` says when
  we could have known.

`process` records are the recorder's own:

| Event | Meaning |
|---|---|
| `connection_opened` / `connection_closed` | The lane has its first socket / has lost its last. Nothing was listening in between |
| `socket_opened` | With `last_event_id`, the id it asked to continue after |
| `socket_closed` | With the error, and `unfinished_bytes` of a message that was cut off. `seconds_open` is null if it never opened |
| `socket_report` | Every minute and at closing: messages, written, repeats, heartbeats |
| `frame_not_utf8` | The next record had bytes replaced |

## Two connections, one lane

`--sockets` connections (default 2) each carry the whole stream. The first copy of a
message is written and an identical later one is only counted. The same `id` with
different contents is written too. Heartbeats are kept from every socket.

A socket is replaced when it ends, when it sends nothing for 45 s (heartbeats come
every 15 s), or when another has been sent messages for 30 s that it has not. A 401
starts a new guest session. Retries never stop, and wait at most about 19 s.

A new socket sends the last id on the tape, and TxLINE then replays some of what
followed. **That replay is incomplete**: in one trial it returned 99 of 327 missed
messages. If every socket was down, treat the gap as real. The contents can be fetched
afterwards: `/api/odds/updates/{fixtureId}` returns a game's whole odds history and
held all 80 messages checked, and the documentation offers
`/api/scores/historical/{fixtureId}` for games that began 6 hours to 2 weeks ago. When
we would have received them cannot be recovered.

A restart does not resume from the previous run's last id.

## Limits

- TxLINE's terms forbid redistribution. Never commit, publish or archive this data
  with the venue tape. Test records are written by hand.
- No scores message has been seen yet, because no booked game has been in play while
  recording. Scores are handled as any other event, but only odds are proven live.
