# onchain-radar

A Solana mainnet log radar in one self-contained Common Lisp file: it holds a
WebSocket subscription to **every transaction that mentions USDC**, sorts each
notification into a unit, and pushes the result to any number of browsers over
Server-Sent Events — the event stream behind an isometric tower-defense HUD.

```sh
sbcl --load chain-radar.lisp --eval '(radar:start-all 8080)' --eval '(sleep 86400)'
curl -N localhost:8080/events     # id: 8123 / data: {"sig":…,"unit":…}
```

No Quicklisp, no ASDF, no build step. One file, `chain-radar.lisp`, ~1,100
lines, package `#:chain-radar` (nickname `#:radar`).

---

## What it does

1. **Connects** to `wss://api.mainnet-beta.solana.com`, speaks RFC 6455 by
   hand, and sends one `logsSubscribe` per watched mint with
   `commitment: "confirmed"` (USDC by default). Solana's `mentions` filter
   takes a single address, so several mints are several subscriptions on the
   same socket; each event's `mint` then comes from the subscription id, not
   from a guess.
2. **Classifies** each notification:

   | condition | `unit` | `blocked` |
   |---|---|---|
   | the transaction carried a program `err` | `air` | `true` |
   | it consumed more than 200,000 compute units | `armor` | `false` |
   | otherwise | `infantry` | `false` |

   Compute units come from the runtime's own
   `Program … consumed N of M compute units` log lines; the largest N in a
   transaction is its `depth`. A plain transfer spends a few thousand, a routed
   swap tens of thousands, a blown-up transaction is `air` whatever it spent.
   If the logs carry no compute-unit line at all the classifier falls back to
   the log-line count and `*armor-depth*` (25).
   On the live USDC stream 200,000 CU is about the 90th percentile — roughly
   one event in ten is armour, and 39% are `air` (failed transactions are a
   common spam pattern on mainnet). Tune `*armor-cu*` to taste.
3. **Broadcasts** every event to every SSE client, with an id, so a client that
   drops can be replayed from the ring instead of losing the gap.

## The event

```
id: 8123

data: {"sig":"4fT…","unit":"armor","depth":71528,"blocked":false,"mint":"EPjF…"}
```

`sig` is the transaction signature (a string, escaped), `depth` is compute
units or, when none were logged, the number of log lines, `blocked` is true for
a failed transaction, and `mint` is the watched mint the notification mentions
(best effort: the notification itself carries no account keys, so with several
mints configured this is "the one named in the logs, else the first").

## Endpoints

| path | what |
|---|---|
| `GET /events` | `text/event-stream`: `id:` + `data:` per event, `: hb <ts>` every 15 s, `retry: 1500`. Send `Last-Event-ID` (browsers do it alone) to replay the gap; a client without it gets the last 200 events. |
| `GET /recent?n=50` | the ring as one JSON document: `{"events":[{…,"id":8123}]}` |
| `GET /status` | counters: `running`, `endpoint`, `mentions`, `subscribed`, `events`, `notifications`, `reconnects`, `bad_json`, `sse_clients`, `sse_dropped`, `last_event_id`, `silent_for` |
| `GET /healthz` | 200 when subscribed and something arrived in the last 60 s, else 503 — for a supervisor |
| `GET /` | a browser page that reads the stream and shows the units live |

CORS is `*` on every response, so the stream can be read from any origin.

## API

```lisp
(radar:start-all &optional port)   ; nil => $RADAR_PORT, then *port* (8080); idempotent
(radar:stop-all)                    ; joins every thread, ~1 s
(radar:running-p)
(radar:status)                      ; plist snapshot, for humans and tests
(radar:classify errored-p depth &optional limit)
(radar:event-json sig unit depth blocked &optional mint)
(radar:env-config)                  ; apply RADAR_* by hand
```

### Knobs and their environment variables

| variable | env | default |
|---|---|---|
| `*endpoint*` | `RADAR_ENDPOINT` | `wss://api.mainnet-beta.solana.com` |
| `*mentions*` / `*mention*` | `RADAR_MENTIONS` (comma separated) / `RADAR_MENTION` | USDC mint |
| `*commitment*` | `RADAR_COMMITMENT` | `confirmed` |
| `*armor-cu*` | `RADAR_ARMOR_CU` | `200000` |
| `*armor-depth*` | `RADAR_ARMOR_DEPTH` | `25` |
| `*port*` | `RADAR_PORT` | `8080` |
| `*ring-size*` | `RADAR_RING_SIZE` | `2048` |
| `*replay-initial*` | — | `200` |
| `*queue-limit*` | `RADAR_QUEUE_LIMIT` | `256` frames per client |
| `*ping-interval*` | `RADAR_PING_INTERVAL` | `20` s |
| `*read-timeout*` | `RADAR_READ_TIMEOUT` | `60` s of silence |
| `*max-backoff*` | `RADAR_MAX_BACKOFF` | `30` s |
| `*verbose*` | `RADAR_VERBOSE` (`0`/`false`) | `t` |

`start-all` calls `env-config` first, so a systemd unit or a container needs no
Lisp edit:

```sh
RADAR_PORT=9000 RADAR_MENTIONS='EPjF…TDt1v,So111…112' RADAR_VERBOSE=0 \
  sbcl --load chain-radar.lisp --eval '(radar:start-all)' --eval '(sleep 86400)'
```

## How it stays up

- **TLS without a library.** `openssl s_client` runs as a child, its pipe
  speaks latin-1 so one character is one octet, and the certificate chain is
  verified (`-verify_return_error`, depth 5). A bad chain kills the child, the
  read sees EOF, the client loop reconnects.
- **JSON that cannot throw.** A recursive-descent reader answers
  `(values nil nil)` on garbage; a malformed frame is counted in `bad_json` and
  dropped. Truncated, empty, `null` and array payloads are all survivable.
- **Reconnect.** Read error, EOF, failed ping, or 60 s of silence tears down the
  transport and retries with exponential backoff (1 s → 30 s), re-subscribing
  each time; `reconnects` counts them.
- **Keepalive.** An empty ping frame every 20 s, pong consumed by the receive
  loop, so a dead peer is noticed within one interval.
- **Fan-out without backpressure on the publisher.** Each subscriber has a
  queue and its own writer thread; publishing enqueues and returns. A browser
  that stops reading fills its own queue (`*queue-limit*`, oldest frame
  dropped, counted in `sse_dropped`) and nobody else notices.
- **Replay.** Every event gets an id and a slot in a ring (`*ring-size*`), so a
  reconnecting client with `Last-Event-ID` gets exactly the gap the ring still
  holds, and `/recent` reads the same ring.
- **Threads that die quietly.** Every spawned loop is wrapped in `handler-case`;
  `stop-all` joins by thread name.

## Tests

```sh
sbcl --script chain-radar-test.lisp     # 56 assertions, no network, exit 1 on failure
```

Covers the classifier limits, compute-unit parsing, the notification → event
path (both units), eight malformed-JSON shapes, escaping round-trips, the
replay ring's window, the subscriber queue's drop-oldest rule, HTTP header and
query parsing, multi-mint subscriptions and `RADAR_*` configuration.
`.github/workflows/test.yml` runs the compile and the suite on every push.

## Limits

- One upstream connection. Mainnet will drop it; the radar reconnects, but
  events during the gap are lost unless the ring still holds them — there is no
  `since`-slot backfill from RPC.
- Solana's rate limits apply to the public endpoint; a provider URL keyed in
  `*endpoint*` is a one-line change.
- Solana's `mentions` filter takes exactly one address, so N mints cost N
  subscriptions; one failing mint leaves the others running.
- If the ring overflows between a client's disconnect and its reconnect, the
  replay is short rather than exact.

## Files

| file | |
|---|---|
| `chain-radar.lisp` | everything: transport, JSON, classifier, ring, SSE server, lifecycle |
| `chain-radar-test.lisp` | the assertions above |
| `guide/` | an Archify explainer page (`guide.html`, generated) with its JSON diagram specs and `guide-src/build-guide.mjs`; the page itself is not committed |
| `LICENSE` | MIT |

## Verified against live mainnet

- 200k+ events forwarded in a 20-minute run with 0 bad frames, 0 reconnects.
- Two mints (USDC + wrapped SOL) subscribed at once: ~1,100 events/s, every
  event attributed to the right mint.
- `Last-Event-ID: 1320` replayed exactly from 1321; `/recent`, `/status` and
  `/events` all parse as JSON; `/healthz` answered 200 when live.
- Killing the `openssl` child: `reconnects` → 1, subscription re-established,
  events resumed.
- A client that read nothing for 22 s left the publisher untouched and was
  reaped when it closed.
- `stop-all` returns in 1.00 s with a live SSE client attached, leaving one
  thread (main) and no children.
- Compiles with no warnings under SBCL 2.6.6; 56 checks pass.
