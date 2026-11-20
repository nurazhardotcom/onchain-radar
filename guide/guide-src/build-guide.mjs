// Assemble guide.json: prose panels + the nine validated diagram specs.
// Usage: node build-guide.mjs   (writes ../guide.json, then deliver with the CLI)
import { readFileSync, writeFileSync } from "node:fs";
import { join, dirname } from "node:path";
import { execSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..");
const commit = execSync("git rev-parse HEAD", { cwd: root }).toString().trim();
const spec = (f) => JSON.parse(readFileSync(join(here, f), "utf8"));
const diagrams = {
  system: spec("01-system.architecture.json"),
  startup: spec("02-startup.workflow.json"),
  handshake: spec("03-handshake.sequence.json"),
  connection: spec("04-connection.lifecycle.json"),
  pipeline: spec("05-pipeline.dataflow.json"),
  classify: spec("06-classify.workflow.json"),
  clocks: spec("07-clocks.timeline.json"),
  codemap: spec("08-codemap.tree.json"),
  fanout: spec("09-fanout.sequence.json"),
};

const diagram = (id, type, key) => ({ id, type: "diagram", diagramType: type, spec: diagrams[key] });
const prose = (id, text) => ({ id, type: "prose", text });
const list = (id, items, ordered = false) => ({ id, type: "list", items, ordered });
const callout = (id, level, title, text) => ({ id, type: "callout", level, title, text });
const facts = (id, entries) => ({ id, type: "facts", entries });
const code = (id, source, language = "lisp") => ({ id, type: "code", source, language });

const src = (id, title, path, lines) => ({ id, title, path, lines });

const guide = {
  schema_version: 1,
  diagram_type: "explainer",
  meta: {
    id: "chain-radar-guide",
    title: "chain-radar, explained",
    output: "guide.html",
    repository: {
      url: "https://github.com/nurazhar/onchain-radar",
      revision: commit,
      provider: "github",
      link_mode: "web",
    },
    quality_profile: "standard",
    style: "clean",
    locale: "en",
  },
  answer: {
    summary:
      "chain-radar is **one Lisp file that turns Solana log notifications into a typed event stream**: it speaks WebSocket to mainnet, classifies every transaction as infantry, armor or air, and republishes the result over Server-Sent Events on port 8080. Nothing outside SBCL and `openssl` is needed.",
    reasons: [
      "The transport is hand-rolled on purpose: `openssl s_client` carries TLS, so no Lisp TLS or WebSocket library has to exist.",
      "Every failure is a state, not an exception: malformed JSON is counted, a dead socket reconnects with backoff, and silence beyond 60 s is an error the loop can see.",
      "The classifier is a pure function of two facts — whether the transaction errored, and how many log lines it produced.",
      "Fan-out is one thread per subscriber, so a slow browser can slow only itself.",
    ],
    scope:
      "This guide explains the shipped `chain-radar.lisp` (1033 lines, package `CHAIN-RADAR`, nickname `RADAR`). The numbers on the clock diagrams are the defaults in section 0 of the file; the timelines are illustrative offsets from connect, not measurements.",
  },
  panels: [
    {
      id: "loop",
      title: "The whole loop in one picture",
      blocks: [
        prose("loop-p", "One call opens a socket to Solana, one thread reads frames, one pure function decides what the transaction *is*, and one hub copies the resulting JSON line to every HTTP client that asked for `/events`. The boxes below the main chain are the parts that only exist to keep it alive."),
        diagram("loop-d", "architecture", "system"),
        facts("loop-f", [
          { key: "Endpoint", value: "wss://api.mainnet-beta.solana.com" },
          { key: "Filter", value: "logsSubscribe, mentions EPjFWdd5…TDt1v (USDC), commitment confirmed" },
          { key: "Depends on", value: "SBCL core, sb-bsd-sockets, an openssl binary on PATH" },
          { key: "Cost of a bad notification", value: "one counter increment and one log line" },
        ]),
      ],
    },
    {
      id: "startup",
      title: "What `(start-all 8080)` actually does",
      blocks: [
        prose("startup-p", "Startup is deliberately boring and idempotent: stop whatever was running, bind the listener, then hand the socket work to three threads. The calling thread returns as soon as the listener accepts connections — it does not wait for Solana."),
        diagram("startup-d", "workflow", "startup"),
        code("startup-c", "src-start-all"),
        callout("startup-note", "note", "Idempotent by construction", "`start-all` calls `stop-all` first, so calling it twice is a restart, not a leak. Counters are reset at the same moment, which is why `/status` reads zero on a fresh start."),
      ],
    },
    {
      id: "wire",
      title: "The socket: upgrade, subscribe, then listen",
      blocks: [
        prose("wire-p", "There is no WebSocket library here. `ws-open` writes an HTTP/1.1 upgrade request by hand, checks that the answer contains `101`, and from then on both sides speak frames. The subscribe request is a plain JSON-RPC call sent as one text frame [](source:solana)."),
        diagram("handshake-d", "sequence", "handshake"),
        list("wire-l", [
          "`Sec-WebSocket-Key` is 16 random octets, base64-encoded; the client masks every frame it sends, as RFC 6455 requires [](source:rfc).",
          "A `result` message stores the subscription id; a `logsNotification` enters the classifier; an `error` is logged and the loop carries on.",
          "The receive loop and the ping loop share one socket: reads belong to one thread, writes are short enough to be safe from the other.",
        ]),
      ],
    },
    {
      id: "states",
      title: "The connection as a state machine",
      blocks: [
        prose("states-p", "Resilience is easier to trust when it has names. Every exit from *Live* lands in a state someone can read in `/status`: *Quiet* is a checked second with no byte, *Stalled* is a frame that began and never finished, *Backoff* is the wait before the next dial."),
        diagram("states-d", "lifecycle", "connection"),
        callout("states-warn", "warning", "Two clocks, not one", "Reads wait one second at a time so `stop-all` can reach into a quiet connection; sixty silent seconds in a row mean the session is dead. A frame that has already started gets 45 s to finish, which is the stall guard."),
      ],
    },
    {
      id: "pipeline",
      title: "From bytes to four keys",
      blocks: [
        prose("pipeline-p", "A notification is decoded, routed by method name, reduced to `sig`, `err` and `logs`, classified, and encoded exactly once. The encoded string is what every subscriber receives — there is no per-client serialisation."),
        diagram("pipeline-d", "dataflow", "pipeline"),
        code("pipeline-c", "src-event-json"),
      ],
    },
    {
      id: "units",
      title: "Infantry, armor, air",
      blocks: [
        prose("units-p", "The vocabulary is the whole model: a transaction that errored never reached its target (*air*, and `blocked` is true), a transaction with more than 25 log lines is *armor*, and the rest is *infantry*."),
        diagram("units-d", "workflow", "classify"),
        {
          id: "units-table",
          type: "comparison",
          labelColumn: "unit",
          columns: ["condition", "blocked", "what it means"],
          rows: [
            {
              id: "row-air",
              label: "air",
              cells: [
                { text: "`err` is not null", assessment: "bad", verdict: "program error" },
                { text: "true", assessment: "caution", verdict: "rejected" },
                { text: "The transaction failed on chain; the logs say why." },
              ],
            },
            {
              id: "row-armor",
              label: "armor",
              cells: [
                { text: "log depth > 25", assessment: "caution", verdict: "talkative" },
                { text: "false", assessment: "good", verdict: "succeeded" },
                { text: "Succeeded, but heavy: deep CPI chains and many programs." },
              ],
            },
            {
              id: "row-inf",
              label: "infantry",
              cells: [
                { text: "everything else", assessment: "good", verdict: "the norm" },
                { text: "false", assessment: "good", verdict: "succeeded" },
                { text: "The ordinary USDC transfer: a handful of log lines." },
              ],
            },
          ],
        },
        code("units-c", "src-classify"),
      ],
    },
    {
      id: "clocks",
      title: "Keepalive, heartbeats, watchdogs",
      blocks: [
        prose("clocks-p", "Three timers move at different speeds on purpose: pings every 20 s on the WebSocket, an SSE comment every 15 s to keep proxies from closing an idle stream, and the read/watchdog clocks described above. Nothing depends on a pong arriving — silence is the only signal that matters."),
        diagram("clocks-d", "timeline", "clocks"),
        facts("clocks-f", [
          { key: "*ping-interval*", value: "20 s between keepalive pings" },
          { key: "*read-timeout*", value: "60 s of silence before reconnecting" },
          { key: "Stall guard", value: "45 s for the rest of a begun frame" },
          { key: "*max-backoff*", value: "30 s ceiling on the redial delay" },
          { key: "SSE retry", value: "`retry: 1500` tells EventSource to re-dial in 1.5 s" },
        ]),
      ],
    },
    {
      id: "fanout",
      title: "Fan-out without a queue",
      blocks: [
        prose("fanout-p", "`publish` formats one SSE frame and hands the same bytes to every subscriber. A write that fails removes that subscriber; it never removes the event. There is no queue, no buffer and no backpressure — which is exactly why one stuck browser cannot stall Solana."),
        diagram("fanout-d", "sequence", "fanout"),
        code("fanout-c", "src-publish"),
        callout("fanout-note", "note", "What a client sees", "Each event is `data: {...}` followed by a blank line; `: hb <timestamp>` comments arrive every 15 s and must be ignored by a parser [](source:sse)."),
      ],
    },
    {
      id: "code",
      title: "Where the code lives",
      blocks: [
        prose("code-p", "The file reads top to bottom in eight numbered sections, and each section only calls the ones above it: knobs, JSON, transport, WebSocket, classification, the subscription client, the SSE fan-out, and the lifecycle that ties them together."),
        diagram("code-d", "tree", "codemap"),
        code("code-c", "src-stop"),
      ],
    },
    {
      id: "run",
      title: "Running it, and watching it",
      blocks: [
        list("run-l", [
          "`(load \"chain-radar.lisp\")` then `(chain-radar:start-all 8080)` — the file loads without ASDF or Quicklisp.",
          "`curl -N http://127.0.0.1:8080/events` for the stream, `curl -s http://127.0.0.1:8080/status` for counters.",
          "`http://127.0.0.1:8080/` is a small browser view of the same stream, if you would rather watch it.",
          "`(chain-radar:stop-all)` joins every thread it started; it is safe to call twice.",
        ]),
        facts("run-f", [
          { key: "GET /events", value: "text/event-stream, one `data:` line per classified transaction" },
          { key: "GET /status", value: "JSON: running, subscribed, events, notifications, reconnects, bad_json, sse_clients" },
          { key: "GET /", value: "the same stream, rendered in a browser" },
        ]),
        callout("run-c", "open-question", "The one real startup error", "If port 8080 is already bound, `start-all` signals before any thread is spawned — that is the only failure it does not absorb. Everything after that point retries forever."),
      ],
    },
  ],
  sources: [
    src("src-start-all", "start-all: bind, then spawn three threads", "chain-radar.lisp", [990, 1003]),
    src("src-stop", "stop-all: close sockets, join threads, twice-safe", "chain-radar.lisp", [1005, 1030]),
    src("src-classify", "classify: two facts, two questions", "chain-radar.lisp", [607, 613]),
    src("src-event-json", "event-json: the wire shape, encoded once", "chain-radar.lisp", [364, 371]),
    src("src-publish", "publish: one frame, every subscriber", "chain-radar.lisp", [826, 828]),
    { id: "solana", title: "Solana RPC: WebSocket subscriptions, logsSubscribe", url: "https://solana.com/llms-full.txt" },
    { id: "rfc", title: "RFC 6455: the WebSocket Protocol", url: "https://www.rfc-editor.org/rfc/rfc6455" },
    { id: "sse", title: "HTML Standard: server-sent events", url: "https://html.spec.whatwg.org/multipage/server-sent-events.html" },
  ],
};

writeFileSync(join(here, "..", "guide.json"), JSON.stringify(guide, null, 2) + "\n");
console.log("wrote guide.json with", guide.panels.length, "panels");
