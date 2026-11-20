# onchain-radar

A Solana mainnet log radar in one self-contained Common Lisp file: it holds a
WebSocket subscription to **every transaction that mentions USDC**, sorts each
notification into a unit, and pushes the result to any number of browsers over
Server-Sent Events.

```sh
sbcl --load chain-radar.lisp --eval '(chain-radar:start-all 8080)' --eval '(sleep 86400)'
curl -N localhost:8080/events     # one JSON event per line, forever
```

No Quicklisp, no ASDF, no build step. One file, `chain-radar.lisp`, ~1,000
lines, package `#:chain-radar` (nickname `#:radar`).

---

## What it does

1. **Connects** to `wss://api.mainnet-beta.solana.com` and speaks RFC 6455 by
   hand, then sends
   `logsSubscribe {mentions: ["EPjFW…TDt1v"]}` with `commitment: "confirmed"`
   — i.e. USDC, the busiest mint on the chain.
2. **Classifies** each notification:

   | condition | `unit` | `blocked` |
   |---|---|---|
   | the transaction carried a program `err` | `air` | `true` |
   | it produced more than 25 log lines | `armor` | `false` |
   | otherwise | `infantry` | `false` |

   `depth` is the log-line count, so "armor" is a transaction with a long tail
   of logs. The 25 is `*armor-depth*`, checked with `>`, so 25 stays infantry
   and 26 turns armor.
3. **Broadcasts** a one-line JSON event to every SSE client:

   ```json
   data: {"sig":"4fT…","unit":"armor","depth":117,"blocked":false}
   ```

   This is the whole wire format. `sig` is the transaction signature, always a
   string; `unit`, `depth` and `blocked` follow the table above.

## Endpoints

| path | what |
|---|---|
| `GET /events` | `text/event-stream`: `data: {…}` per event, `: hb <ts>` every 15 s, `retry: 1500` |
| `GET /status` | JSON counters: `running`, `subscribed`, `events`, `notifications`, `reconnects`, `bad_json`, `sse_clients` |
| `GET /` | a browser page that reads `/events` and shows the units live (the bundled one is a plain list; the event schema is shaped for an isometric tower-defense HUD) |

CORS is `*` on every response, so the stream can be read from any origin.

## API

```lisp
(chain-radar:start-all &optional (port 8080))  ; idempotent; returns the port
(chain-radar:stop-all)                         ; joins every thread, ~1 s
(chain-radar:running-p)                        ; => T / NIL
(chain-radar:status)                           ; => plist snapshot
(chain-radar:classify errored-p depth)          ; => (values unit blocked)
(chain-radar:event-json sig unit depth blocked) ; => JSON string
```

Knobs, all `defvar`s you can `setf` before `start-all`:

| `*endpoint*` | upstream WebSocket URL |
| `*mention*` | mint address to watch (default USDC) |
| `*commitment*` | `confirmed` / `finalized` / `processed` |
| `*armor-depth*` | log lines above which a transaction is armor (25) |
| `*ping-interval*` | seconds between keepalive pings (20) |
| `*read-timeout*` | seconds of upstream silence before reconnecting (60) |
| `*max-backoff*` | reconnect backoff ceiling in seconds (30) |
| `*verbose*` | log to `*standard-output*` |

## How it stays up

- **TLS without a library.** `openssl s_client -quiet -connect host:443` runs
  as a child; its stdin/stdout are latin-1 character streams, so bytes map 1:1
  to characters and the whole socket path is portable Lisp.
- **JSON that cannot throw.** A recursive-descent parser returns
  `(values nil nil)` on garbage instead of signalling; a malformed frame is
  counted in `bad_json` and dropped. Truncated, empty, `null` and array
  payloads are all survivable.
- **Reconnect.** Any read error, EOF, failed ping or 60 s of silence tears down
  the transport, and the client loop retries with exponential backoff (1 s → 30 s),
  re-subscribing each time. `reconnects` in `/status` counts these.
- **Keepalive.** An empty ping frame every 20 s; the pong is consumed by the
  receive loop, so a dead peer is noticed within one interval.
- **Threads that die quietly.** Every spawned loop is wrapped in `handler-case`,
  so no error can take the image down; `stop-all` joins by thread name.
- **SSE fan-out is lock-broadcast, not a queue.** One write per subscriber per
  event; a client that errors is dropped at the next event. Idle HTTP
  connections are probed with a 30 s deadline so vanished browsers do not leak.

## Limits

- One upstream connection. Mainnet will drop it; the radar reconnects, but
  events during the gap are lost — there is no `since`-slot backfill.
- Solana's own rate limits apply to the plain public endpoint. A
  provider URL keyed in `*endpoint*` is a one-line change.
- `depth` counts log *lines*, including program data lines; a noisy program
  reads as armor.
- Event bodies are ~100 bytes; at mainnet volume (a few thousand per second at
  peaks) an SSE client must keep up or be dropped. There is no ring buffer.

## Files

| file | |
|---|---|
| `chain-radar.lisp` | everything: transport, JSON, classifier, SSE server, lifecycle |
| `guide/` | optional explainer page (`guide.html`) + the JSON diagram specs that build it; ignored by git, rebuilt with `guide/guide-src/build-guide.mjs` |

Verified against live mainnet: subscription acknowledged, 200k+ events
forwarded in a 20-minute run, 0 bad frames, 0 reconnects; kill of the TLS
client reconnected and resumed; SSE lines parse with `jq` (exactly four keys);
`stop-all` returns in ~1 s with no threads or children left.
