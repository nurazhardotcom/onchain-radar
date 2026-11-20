# guide.html: how it is built

> **State.** `guide.html` was rendered from `chain-radar.lisp` at revision
> `0d7f74a`, before the ring/backpressure/env-config work; the code cards in
> the page therefore quote that earlier text, and `guide.json` still pins that
> revision. Rebuild after the refactor with the instructions below — bump
> `meta.repository.revision` (or whatever `build-guide.mjs` reads) to a commit
> that exists, or `archify deliver` will refuse the pinned sources.

`../guide.html` is an Archify **explainer**: one self-contained HTML page whose
ten panels carry nine inline diagrams plus prose, tables, facts and pinned code
excerpts. It is generated, not hand-edited.

| File | What it is |
|---|---|
| `01-system.architecture.json` | components, boundaries, connections |
| `02-startup.workflow.json` | `start-all` as an ordered workflow (schema v2) |
| `03-handshake.sequence.json` | upgrade, subscribe, keepalive on the wire |
| `04-connection.lifecycle.json` | connection states and their escapes |
| `05-pipeline.dataflow.json` | bytes to the four event keys |
| `06-classify.workflow.json` | the two questions behind infantry / armor / air |
| `07-clocks.timeline.json` | ping, heartbeat, stall guard, silence |
| `08-codemap.tree.json` | the file as eight sections |
| `09-fanout.sequence.json` | one event, every subscriber |
| `build-guide.mjs` | reads the nine specs, writes `../guide.json` |
| `preview/*.html` | each diagram rendered alone, for review |

## Rebuild

```sh
cd /var/home/nurazhar/onchain-radar
node guide-src/build-guide.mjs
A=/tmp/archify/archify/bin/archify.mjs           # the Archify skill checkout
node $A validate explainer guide.json --repo-root . --quality standard --json
node $A deliver  explainer guide.json guide.html --repo-root . --quality standard --json
```

## Things that cost time the first time

- `--quality showcase` is strict about label clearance; `standard` is the sane
  default while authoring. Every diagnostic names the node or edge to fix.
- Architecture `pos`/`size` are authored, and a label needs ~74 px of clear
  gap: either widen the spacing or drop routing hints and let the renderer plan.
- Data flow allows at most **5** stages; fold later steps into one stage.
- Sequence messages must be **≥ 28 px** apart in `y` and may not be
  self-messages (write the meaning in a card or a note instead).
- Workflow: use `schema_version: 2` (readable compiler). v1 has a fixed 80 px
  column pitch and wide nodes overlap there.
- Explainer `meta.output` must be a portable relative `.html` path, and any
  `sources` entry with `path` requires `meta.repository` (url, 40-hex revision,
  provider) plus `--repo-root`; the code cards are pinned to that revision.
- Set `meta.locale: "en"` or the viewer chrome may resolve to another bundled
  catalogue.
