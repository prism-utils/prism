# prism — Design

> The authoritative description of *what* prism is and *why* it is shaped this
> way. Implementation lands phase-by-phase (see [`PLAN.md`](PLAN.md)); this
> document is the contract every phase is measured against. If code and this
> doc disagree, that is a bug in one of them — reconcile, don't drift.

---

## 1. Goals and non-goals

### Goals
- **Config-driven pipelines**: a config declares a **list of pipelines**, each
  `input → parser → processors → buffer → fan-out branches (encoder → output)`,
  in YAML/JSON, no recompilation to change topology.
- **Concurrent by construction**: each pipeline (one per input) runs in its own
  worker — inputs are processed independently, in isolation, in parallel.
- **Cleanly extensible**: adding an input, processor, encoder, or output is
  *implement one interface + register one factory*. Zero edits to core wiring.
- **Memory-efficient by construction**: bounded, streaming, columnar. Steady
  state must be flat regardless of input size (except explicit batch mode).
- **One static binary**, `CGO_ENABLED=0`, runs on Linux bare metal and in
  containers with no external runtime deps.
- **Testable to the seams**: every component is unit-testable in isolation;
  the pipeline is testable end-to-end from a config string.

### Non-goals (for the foundation)
- Not a general stream-processing platform (no clustering, no exactly-once,
  no distributed state, no cross-process coordination). It is an **edge agent**.
- **No ML and no scripted/plugin processors in this cut.** The `ml` detector and
  the `script` (Starlark/expr/wazero) engines remain future components the
  registry makes trivial to add; they are explicitly out of scope here.
- No embedded SQL/OLAP engine in the agent. The agent emits *summaries* as JSON;
  storing/querying them in SQLite is a **server-side (sink) concern**, not
  prism's. No SQLite/ClickHouse/S3-SDK outputs in the agent yet.
- No hot-reload of config in v1 (documented as a future extension point).

### In scope for this cut (the two working end-to-end paths)
- **Metrics:** `prometheus (scrape /metrics) → buffer → { parquet→file,
  summary→json→file }`.
- **Logging:** `file (tail) → parse → template → buffer → { parquet→file,
  summary→json→file }`.

---

## 2. Mental model (OTel-shaped, deliberately)

prism copies the **OpenTelemetry Collector** shape because it is proven and
familiar: typed components (`receiver`/`processor`/`exporter`) built by
**factories** from typed config, wired into pipelines. We keep that skeleton
and diverge only where our edge/columnar goals demand it.

Reference implementations we borrow patterns from (read before inventing):

| Project | What we take from it |
|---|---|
| **OpenTelemetry Collector** (Go) | factory + registry + typed config + `Start/Shutdown` lifecycle |
| **Redpanda Connect / Benthos** (Go) | config-first input→processor→output, plugin registration ergonomics, streaming batches |
| **Telegraf** (Go) | `execd`/shim external-plugin idea (informs our scripting boundary), aggregator model |
| **Vector** (Rust) | pipeline-as-config, backpressure discipline (what to imitate, in Go) |

**Deliberate divergence:** our unit of data on the wire between stages is a
**columnar Arrow record batch**, not a per-event struct. This is what makes
Parquet encoding free and vectorized processing cheap. See §5.

---

## 3. Component model

Five component kinds. Each is a tiny interface; everything else composes them.

```
Input      produces  RawBatch        (bytes/lines + metadata)
Parser     RawBatch  -> RecordBatch  (structured, Arrow)
Processor  RecordBatch -> RecordBatch (transform / enrich / aggregate / drop)
Encoder    RecordBatch -> EncodedBlock (parquet / json / raw bytes)
Output     consumes  EncodedBlock
```

`Parser` and `Encoder` are *specialized processors* at the pipeline edges, but
we give them their own interfaces because their contracts differ (a parser owns
schema discovery; an encoder owns framing/format). This keeps each interface
honest and single-responsibility (ISP).

### 3.1 Lifecycle — every component implements it

```go
// Component is the common lifecycle contract. Start must NOT block; long-running
// work belongs on a goroutine that respects ctx cancellation. Shutdown must be
// idempotent and flush/close cleanly within the caller's ctx deadline.
type Component interface {
    Start(ctx context.Context, host Host) error
    Shutdown(ctx context.Context) error
}
```

`Host` is the narrow capability surface a component is allowed to touch
(logger, metrics registry, temp dir, buffer allocator). Components get
capabilities via `Host`, never via globals — this is the seam that makes them
testable and prevents hidden coupling.

### 3.2 The kind interfaces

```go
type Input interface {
    Component
    // Batches emits RawBatches until the input is exhausted (batch/stdin) or
    // ctx is cancelled (tail). The channel is closed when no more data will
    // come. Backpressure is the channel: a slow pipeline slows the input.
    Batches() <-chan RawBatch
}

type Parser interface {
    Component
    // Parse converts raw bytes into a typed RecordBatch, discovering/merging
    // schema as needed. Never panics on malformed input; routes to an error
    // sink instead (see §8).
    Parse(ctx context.Context, in RawBatch) (RecordBatch, error)
}

type Processor interface {
    Component
    // Process transforms a batch. It may return a batch with fewer rows
    // (filtering), more columns (enrichment), or aggregated rows (summary).
    // Returning a zero-row batch is valid and means "fully filtered".
    Process(ctx context.Context, in RecordBatch) (RecordBatch, error)
}

type Encoder interface {
    Component
    // Encode serializes a batch into a self-contained block (e.g. a complete
    // Parquet file/row-group). Encoders own their buffering and MUST release
    // Arrow buffers back to the allocator when done.
    Encode(ctx context.Context, in RecordBatch) (EncodedBlock, error)
}

type Output interface {
    Component
    // Consume ships one encoded block. It owns ret/ack semantics for its
    // transport. Errors are returned for the pipeline's retry/DLQ policy.
    Consume(ctx context.Context, block EncodedBlock) error
}
```

**Why interfaces this small?** Interface Segregation + Dependency Inversion:
the pipeline runtime depends only on these abstractions, never on concrete
types. A test can substitute any stage with a fake in one line.

---

## 4. Extensibility: the factory + registry pattern

This is the backbone. **No core file changes when adding a component.**

```go
// Factory builds a typed component from its typed config. One factory per
// component "type" string used in YAML/JSON.
type Factory[T any] interface {
    Type() string                       // e.g. "file", "parquet", "http"
    DefaultConfig() Config              // zero value with sane defaults
    Create(cfg Config, set Settings) (T, error)
}

// Registry holds factories keyed by kind + type. Registration happens in each
// component package's init() (or an explicit RegisterAll for testability).
type Registry struct { /* inputs, parsers, processors, encoders, outputs */ }

func (r *Registry) RegisterInput(f Factory[Input]) error
func (r *Registry) RegisterProcessor(f Factory[Processor]) error
// ... one per kind
```

Config → component resolution:

```
YAML/JSON ──► decode into `pipelineConfig` (typed) ──►
  for each stage: registry.lookup(kind, type) ──►
    factory.DefaultConfig() ──► overlay user block ──► Validate() ──►
      factory.Create(cfg) ──► component instance
```

**Rules that keep this clean:**
- A component package **only** imports the `component` interfaces + its own
  libs. It never imports the pipeline runtime. (Acyclic, leaf packages.)
- Registration is explicit and injectable: production wires a `Registry` via a
  single `components.Default()` assembler; tests build a `Registry` with only
  the fakes they need. **No mandatory `init()` magic** — `init()` may be used
  for convenience, but the assembler is the source of truth so tests stay
  hermetic.
- Unknown `type` in config is a **load-time error with the list of known
  types**, never a silent no-op.

Adding "write to SQLite" later is: new package `output/sqlite`, implement
`Output`, add one line to the assembler, done. That is the whole point.

---

## 5. Data model — Apache Arrow record batches

The in-memory unit flowing between stages is an **Arrow `RecordBatch`** wrapped
in a thin `RecordBatch` type (schema + columnar arrays + provenance metadata).

**Why Arrow:**
- **Columnar** → Parquet encoding is close to free (Arrow→Parquet is native).
- **Memory-efficient** → contiguous, poolable buffers via Arrow's allocator;
  we reuse buffers instead of GC-thrashing per event.
- **Vectorized processing** → summary/aggregation over columns, not row loops.
- **Schema is first-class** → field auto-discovery is "evolve the schema".

**Contract:**
- Batches are **bounded** (`max_rows` / `max_bytes`, configurable). An input
  never materializes an unbounded batch.
- Ownership is **linear**: whoever receives a batch owns releasing it. Encoders
  and outputs `Release()` buffers when done. This is enforced by tests that
  assert allocator balance (allocated == released) — a leak fails CI.
- Row-oriented inputs (log lines) are converted to columnar by the **parser**,
  which is also where **field auto-discovery** happens (infer columns/types
  from the first N records, then evolve).
- The **`logs`** parser is deliberately conservative: it does **not** guess
  fields. By default it keeps the raw line in a normalized `message` column and
  extracts nothing else. It extracts fields **only** for a known format — `k8s`
  (CRI container-log), `json`, `syslog` (RFC3164/5424), `clf`, `cef` — selected
  explicitly via `format`, or discovered per line with `format: auto` (falling
  back to raw). Every row carries a stable `message` (the templatable text) and
  a `format` column; timestamp fields are never ingested. Downstream is then
  format-agnostic: template on `message`, summarize per template for any input,
  and add extracted fields to `group_by` for a known-format source.

`RawBatch` (pre-parse) is intentionally dumb: a slice of records (offsets into a
reused byte buffer) + source metadata (path, offset, timestamp). No per-line
allocations in the hot path.

---

## 6. Pipeline runtime

The runtime runs a **set of pipelines concurrently** — one per input, each in
its own worker, fully isolated from the others (a crash-safe error in one does
not stop the rest; see §10). A single pipeline is:

```
input ─chan RawBatch─► parser ─► [pre-processor…]* ─► buffer(window) ─┬─► [proc…]* ─► encoder ─► output   (branch: raw)
                                                                       ├─► [proc…]* ─► encoder ─► output   (branch: template)
                                                                       └─► [proc…]* ─► encoder ─► output   (branch: summary)
```

- **One worker per input.** The runtime builds N pipelines from `pipelines: [ … ]`
  and runs each under its own `errgroup` sub-context. Inputs never share state;
  parallelism is "N inputs → N workers". This is the concurrency model: isolate
  per input, not a shared thread pool fighting over one queue.
- **Stages communicate over bounded channels.** Channel capacity *is* the
  backpressure mechanism: a slow output blocks its branch, which (once every
  branch is blocked) blocks the buffer, which blocks the parser, which blocks
  the input. No unbounded in-memory queue.
- **Accumulation buffer (§6.1).** Between the parser/pre-processors and the
  fan-out sits a windowing buffer that accumulates records and flushes a bounded
  `RecordBatch` on the first of: max age, max rows, or max bytes. "Process"
  (summary, encode) happens per flushed window, not per record.
- **Fan-out branches.** After the buffer, the flushed window is dispatched to
  each configured branch. Every branch gets its **own** `RecordBatch` (a
  retained/sliced view — never a shared mutable batch), owns releasing it, and
  runs its own `[processors] → encoder → output` tail. A branch is where the
  raw / template / summary phases diverge from the same window (each a
  self-contained, time-range-named parquet artifact).
- **One goroutine per stage** within a pipeline (buffer, each branch), each
  owning a `for range ch { … }` loop with `ctx` selected.
- **Graceful shutdown**: `ctx` cancel → inputs stop emitting and close their
  channel → close propagates downstream → the buffer flushes its partial window
  → branches drain → `Shutdown` called in reverse order. Batch/stdin inputs
  reach natural EOF and drive the same drain.
- **Goroutine hygiene**: every goroutine is owned by an `errgroup` tied to the
  run context. `goleak` in tests guarantees no leaks.

`prism run` = build registry → load+validate config → build pipelines →
run each pipeline's `errgroup` under a parent `errgroup` → wait for all inputs
to reach EOF or for a signal → drain → exit code reflects success.

### 6.1 Accumulation buffer (windowing)

The buffer is the "accumulate before processing" stage. It is bounded three
ways, and flushes the accumulated window on **whichever bound is hit first**:

- `max_age` — wall-clock age of the oldest buffered record (**default `30s`**).
- `max_rows` — number of buffered rows (default: unset/no row cap).
- `max_bytes` — accumulated in-memory size (**default `12MiB`**) — the "agent
  memory queue" cap; this is the hard ceiling that keeps steady-state memory
  flat regardless of input rate.

A flush emits one bounded `RecordBatch` downstream to the fan-out. On shutdown
or EOF the buffer flushes whatever partial window it holds so no data is lost.
Because it enforces `max_bytes`, the buffer — not the input — is the component
that guarantees the memory discipline of §11 for windowed pipelines.

---

## 7. Configuration

> For the exhaustive option-by-option reference (every component, its options,
> defaults, and validation), see [`CONFIG.md`](CONFIG.md). This section covers
> the design rationale.

- **One schema, two encodings.** Config is a Go struct tree with `json` tags.
  YAML is parsed via a yaml→json shim so a single struct + `encoding/json`
  serves both. No divergent YAML/JSON code paths.
- **Layering**: file → environment overrides → CLI flags (later precedence
  wins). Kept minimal in v1 (file + env).
- **Every config type implements `Validate() error`.** Validation is total and
  runs at load time — a bad config never reaches the runtime. Errors name the
  offending path (`processors[2].ml.window: must be > 0`).
- **Defaults come from the factory**, not from scattered literals.

Shape — the top level is `pipelines: [ … ]`. Each pipeline has an `input`, a
`parser`, optional pre-buffer `processors`, a `buffer`, and one or more
`branches`; each branch has optional `processors`, an `encoder`, and an
`output`. Every stage is `type` (selects the factory) + `options` (the
type-specific block the factory decodes into its own typed struct + validates).
Keeping `options` opaque at the top level is what lets `internal/config` stay
free of any component import (dependencies point inward, §14):

```yaml
pipelines:
  # ── metrics: prometheus → buffer → raw parquet (no summary) ──
  - name: metrics
    input:
      type: prometheus
      options:
        targets: ["http://localhost:9100/metrics"]
        interval: 15s
    parser:
      type: prometheus            # exposition text → columnar samples
    buffer:
      max_age: 30s                # flush on first of these three
      max_bytes: 12MiB
      max_rows: 0                 # 0 = no row cap
    branches:
      # No summary branch: server-side analytics aggregate the columnar parquet
      # directly, which is cheaper than pre-aggregating a fixed set here.
      - name: raw
        encoder: { type: parquet, options: { compression: zstd, row_group_rows: 50000 } }
        output:  { type: dir, options: { dir: /var/lib/prism/metrics/raw } }

  # ── logging: file(tail) → parse → buffer → three parquet phases ──
  - name: logging
    input:
      type: file
      options: { path: /var/log/app.log, mode: tail }
    parser:
      type: logs                  # no field-guessing; format: none|auto|k8s|json|syslog|clf|cef
      options: { format: auto }   # sniff known formats per line, else keep raw
    buffer:
      max_age: 30s
      max_bytes: 12MiB
    branches:
      # phase raw: records exactly as parsed, no template column.
      - name: raw
        encoder: { type: parquet, options: { compression: zstd } }
        output:  { type: dir, options: { dir: /var/lib/prism/logs/raw } }
      # phase template: records plus a mined, stable template column.
      - name: template
        processors:
          - type: template        # normalizes the message into a template key
            options: { source: message, target: template }
        encoder: { type: parquet, options: { compression: zstd } }
        output:  { type: dir, options: { dir: /var/lib/prism/logs/template } }
      # phase summary: count per template, as parquet (chart "template → count").
      - name: summary
        processors:
          - type: template
            options: { source: message, target: template }
          - type: summary
            options: { group_by: [template], aggregates: [count] }
        encoder: { type: parquet, options: { compression: zstd } }
        output:  { type: dir, options: { dir: /var/lib/prism/logs/summary } }
```

Secrets in any `options` block use `${VAR}` env interpolation (§12).

---

## 8. Processors: built-in (compiled)

All processors in this cut are **built-in / compiled** Go, sharing the one
`Processor` interface. Fast (no interpreter), toggled by config
(`enabled: true|false`, where a disabled processor is a proven identity no-op).

- `template` normalizes semi-structured log lines into a stable **template key**
  (the invariant skeleton with variable tokens masked, e.g.
  `user <*> logged in from <*>`), so summaries can group by log shape rather
  than by unique message. It wraps the Go logging-normalization library
  (`github.com/air-gapped/lessence`, in-process, pure-Go) when available; the
  fallback is a Drain-style streaming template miner implemented in-tree (a
  fixed-depth parse tree that clusters lines into templates online). Either way
  it adds a `template` column and never drops data.
- `summary` does the roll-ups — `count/sum/avg/min/max/percentiles`, grouped by
  configured columns — over the Arrow columns of one flushed window. Its output
  is a small `RecordBatch` of aggregate rows; paired with the `json` encoder
  (§9) it becomes the `[{...}, ...]` summary the sink stores. prism itself does
  **no** SQL — the "store in SQLite / query" step is server-side.

Deferred (registry makes them additive later, out of scope now): `ml`
(anomaly/aggregate detection behind a `Detector` interface) and `script`
(Starlark/expr/wazero runtime engines).

**Ordering is explicit and honored.** `processors:` is an ordered list;
prism runs them in exactly that order. No implicit reordering.

---

## 9. Encoders & outputs

- **Encoders**: `parquet` (Arrow→Parquet via `apache/arrow-go`, configurable
  compression, row-group sizing, and optional footer KV substring blooms over
  configured string columns — default `message`) encodes the full window; `json` serializes a
  batch as a JSON array `[{col: val, …}, …]` (one object per row) — this is the
  encoder the `summary` branch uses to emit its aggregate rows. `arrow`
  serializes the window as an Arrow IPC stream (schema + record batch) — the
  columnar wire format for the `flight` output, so a receiver ingests the
  columns directly instead of re-parsing a row format. `raw` remains for
  debug/passthrough. An encoder emits a self-contained `EncodedBlock` (a
  complete Parquet file or a framed byte blob) plus metadata (row count, byte
  size).
- **Outputs**:
  - `file` — write blocks to files with time/size rotation and atomic rename.
  - `dir` — write each block to its own file (temp-file + atomic rename), the
    sink for self-contained Parquet windows. Files are named
    `<pipeline>-<phase>-<start>-<end>-<seq>.<ext>`, where `phase` is the branch
    name (`raw` | `template` | `summary`) and `start`/`end` are the flushed
    window's UTC bounds in a compact, fixed-width, lexically-sortable form
    (`20060102T150405.000000000Z`). Consumers select files for a timestamp range
    by name alone, without opening footers; the runtime stamps this provenance
    onto each `EncodedBlock` (`BlockMeta`) and the buffer stamps the window range
    onto the flushed `RecordBatch`. Absent provenance falls back to a legacy
    `<nanos>-<seq>` name. One output writes one directory.
  - `flight` — ship the window to an Apache Arrow Flight server via `DoPut`
    (client side), optionally over **TLS** with a **per-RPC bearer `token`
    (`${ENV}`)** so it reaches an authenticated tenant ingress. It pairs with the
    `arrow` encoder: the block's IPC records are
    reframed as `FlightData` so the network payload lands directly in the
    receiver's columnar storage — no row-by-row re-parse on the server, the
    memory/CPU win Arrow Flight is designed for. Producing pipeline/branch/window
    provenance rides in the `FlightDescriptor` path
    (`[pipeline, branch, startNano, endNano]`) so the receiver can name artifacts
    with the same time-range scheme as `dir`. The receiver is
    `prism collect -addr <a> -dir <d>` (§below): a minimal Flight server whose
    `DoPut` handler persists each window as a range-named Parquet file, making the
    transport end-to-end testable and a usable ingest endpoint.
  - `stdout` — write block bytes (debug/pipe).
  - `http` — POST the block (a self-contained Parquet window) as a binary body,
    with configurable method/headers, **bearer auth (`token`, `${ENV}`)**, and
    **client TLS**, retrying transient failures (429/5xx/transport) with bounded
    exponential backoff and a clear typed give-up. This is the authenticated
    egress that reaches a Bearer-checking ingress (e.g. Traefik ForwardAuth).

The `flight` output + `prism collect` receiver form the columnar-network path:
a per-branch `flight` sink can run *alongside* the durable `dir` Parquet sink, so
the same window is both persisted locally and streamed columnar to an analytics
ingest endpoint.

Outputs own transport-level retry. Cross-cutting failure policy (drop vs block
vs dead-letter) is a pipeline concern (§10), configured once.

The artifact taxonomy, file/descriptor naming, and per-phase Parquet schemas
these outputs produce are frozen and versioned as a consumer-facing contract in
[`OUTPUT_CONTRACT.md`](OUTPUT_CONTRACT.md).

---

## 10. Errors, failure policy, and observability

- **No panics in library code.** Malformed records are data, not crashes — they
  route to a configurable failure policy: `drop` (count it), `block`
  (backpressure), or `dead_letter` (future). Parsers/processors return errors;
  the runtime applies policy.
- **Per-pipeline isolation.** Each input's pipeline runs in its own worker; a
  fatal error in one pipeline is logged and stops *that* pipeline, but the
  others keep running. One bad input never takes down the agent.
- **Errors wrap with `%w`** and are inspected with `errors.Is/As`. Sentinel
  errors for expected conditions (EOF, config-not-found).
- **Self-observability**: structured logs via `log/slog`; internal metrics
  (records in/out/dropped, batch sizes, bytes emitted, output latency, retries)
  exposed via an optional Prometheus endpoint. `pprof` is off by default
  (`PRISM_PPROF_ENABLED`); when enabled it serves `/debug/pprof` only on an
  internal listener (`PRISM_PPROF_ADDR`, default `127.0.0.1:6060`), never on the
  public ingest/query mux. These are
  first-class because "silent zero-data" is the failure mode we most fear.

---

## 11. Memory & performance discipline (best practices)

Non-negotiables, enforced by tests/benches (see [`TESTING.md`](TESTING.md)):

1. **Stream, never slurp.** Only `batch` mode reads a whole file, and even then
   in bounded chunks. `tail`/`stdin` are constant-memory.
2. **Bounded everything.** Batches, channels, buffers all have configured caps.
3. **Reuse buffers.** Arrow allocator + `sync.Pool` for scratch; no per-record
   heap allocations on the hot path.
4. **Release ownership.** Allocator balance asserted in tests (leak == fail).
5. **Backpressure, not buffering.** Channels bound memory; we slow the source,
   we do not grow a queue.
6. **Benchmarks gate regressions.** `allocs/op` and `bytes/op` tracked for the
   parser and encoder hot paths.

---

## 12. Packaging & runtime targets

- **Single static binary**, `CGO_ENABLED=0`, cross-compiled per arch
  (`linux/amd64`, `linux/arm64`). Chosen SQLite driver (when added) and all
  current deps are pure-Go to preserve this.
- **Container image**: multi-stage build → `scratch`/`distroless` final, non-root,
  read-only rootfs friendly. See `Dockerfile`.
- **Bare metal**: shipped with a `systemd` unit (`deploy/systemd/prism.service`),
  config at `/etc/prism/prism.yaml`.
- **Config + secrets**: secrets come from env (`${VAR}` interpolation) so the
  same config file is safe to commit; no secrets on disk in the config.

---

## 13. Dependency budget (reuse over rewrite)

We reuse libraries aggressively but each one must earn its place. Intended set
(pinned in Phase 0 at latest release — never invent versions):

| Concern | Library | Why |
|---|---|---|
| Columnar model + Parquet | `github.com/apache/arrow-go/v18` | native Arrow↔Parquet, pure Go, poolable buffers |
| Config (yaml+json+env) | `github.com/knadh/koanf/v2` | layered config, light, one struct for both formats |
| File tailing | `github.com/nxadm/tail` | rotation-aware follow |
| Prometheus scrape | `github.com/prometheus/common/expfmt` | parse `/metrics` exposition text (pure-Go) |
| CLI | stdlib `flag` (cobra a possible later swap) | `run` / `validate` / `version` subcommands |
| Scripting *(deferred)* | `go.starlark.net`, `github.com/expr-lang/expr`, `github.com/tetratelabs/wazero` | runtime injection — out of scope this cut |
| Logging normalization | `github.com/air-gapped/lessence` | the `template` built-in (Go, in-process); Drain-style in-tree fallback |
| Retry/backoff | `github.com/cenkalti/backoff/v4` | http output retry |
| Metrics | `github.com/prometheus/client_golang` | self-observability |
| Testing | `github.com/stretchr/testify`, `go.uber.org/goleak`, `github.com/google/go-cmp` | assertions, leak detection, diffs |

**Rule:** no dependency that forces CGO or breaks the static-binary/cross-compile
guarantee. If a lib would, we wrap the pure-Go alternative or write the thin
piece ourselves.

---

## 14. Package layout

```
cmd/prism/                 # main: run/validate/version, wires components.Default()
internal/
  component/               # the interfaces + Registry + Factory + Host (§3,§4)
  config/                  # typed config tree (pipelines[]), loader, Validate()
  pipeline/                # runtime: builder + per-input workers + buffer +
                           #   fan-out branches + staged channels + errgroup (§6)
  buffer/                  # windowing accumulator (max_age/max_rows/max_bytes) (§6.1)
  data/                    # RecordBatch/RawBatch/EncodedBlock + Arrow helpers (§5)
  input/{stdin,file,prometheus}/   # Input implementations (prometheus = scrape)
  parser/{raw,json,logfmt,regex,prometheus}/
  processor/{summary,template}/    # built-ins in this cut (ml, script deferred)
  encoder/{raw,parquet,json}/
  output/{stdout,file,http}/
  obs/                     # slog + metrics (store pprof is a gated internal listener, not this package)
  components/              # Default() assembler: registers the built-ins
pkg/                       # (only if we ever expose a stable public API)
```

`internal/` by default — nothing is a public API contract until we say so.
Leaf component packages never import `pipeline`; `pipeline` and `components`
depend on `component` interfaces only. Dependency direction points inward.

---

## 15. ADR — prism-store (store/query server)

**Status:** accepted (2026-07, issue #22).

### Context

prism ships two runtime components: the **agent** (`cmd/prism`), an edge
collector that emits columnar artifacts, and the **store** (`cmd/prism-store`),
which durably lands those artifacts, maintains a per-tenant embedded OLAP
catalog, and serves read-only queries. The store replaces the legacy
**`prism-proxy`** name used in early deployments; behavior and on-disk layout
carry forward under the new binary and image name
(`ghcr.io/prism-utils/prism-store`).

### Decision

- **One Go module, two binaries, one release.** Module
  `github.com/prism-utils/prism` hosts `cmd/prism` (agent) and
  `cmd/prism-store` (store) beside each other, sharing `internal/` packages.
  Producer and consumer of `docs/OUTPUT_CONTRACT.md` compile and evolve
  together in one supply chain.
- **Store package layout** under `internal/store/`:
  `ingest`, `engine`, `lifecycle`, `merge`, `rollup`, `query`, `tenant`,
  `stats`, `logmeta`, `metricsmeta` — one package per responsibility, leaf
  packages that do not import each other beyond documented reuse.
- **Reuse boundaries (do not fork):** `internal/columnar`,
  `internal/encoder/parquet`, `internal/config`, `internal/tlsconf`,
  `internal/obs`, and `internal/version`. The store is the **consumer** side of
  the frozen output contract; the agent remains the producer.
- **CGO / DuckDB.** The store links DuckDB via
  `github.com/marcboeker/go-duckdb/v2` (CGO; bundled DuckDB ≥1.2). Its container image uses
  `debian:trixie-slim` plus `libstdc++6`, running as uid/gid **472**. The
  agent release is also CGO so the real `duckdb` encoder can seal checkpointed
  `.duckdb` windows for logs/metrics transfer (`Dockerfile.release` /
  `Dockerfile.agent.cgo`); a `CGO_ENABLED=0` local build still compiles with the
  stub encoder. The agent still must not import `internal/store`.
- **Build invariant.** Build and static-analysis each binary by explicit path
  (`./cmd/prism`, `./cmd/prism-store`). Never run `CGO_ENABLED=0 go build ./...`
  or `go vet ./...` under a blanket `CGO_ENABLED=0` export when the store
  packages are present — that would mis-compile or skip CGO surfaces. CI unit
  tests run with `CGO_ENABLED=1` (`make test`). Agent release builds use
  `CGO_ENABLED=1` for `./cmd/prism` (real duckdb encoder).

### Consequences

- Goals in §1 and packaging in §12 that describe a **single static agent
  binary** remain true for `cmd/prism`; they do not apply to `cmd/prism-store`.
- §13’s “no CGO in the dependency budget” applies to the **agent**; the store
  introduces an isolated CGO boundary in its own binary and image.
- Sub-issues #23–#29 flesh out ingest, engine, lifecycle, query, provisioning,
  Helm, and release wiring on the skeleton paths established here.

### Deployment modes and query federation (2026-07)

**Decision:** optional bootstrap `MODE` with three roles — `standalone` (default,
unchanged), `client` (engine-backed leaf with an owned-tenant isolation guard),
and `cluster` (stateless HTTP coordinator that forwards queries to the single
owning client per tenant via static `CLUSTER_CLIENTS` config).

**Rationale:** route-to-single-owner gives hard per-tenant data isolation (the
seam future RBAC builds on) while keeping the coordinator free of DuckDB/CGO.
Reference: ClickHouse Distributed-table routing pattern (QueryPlane cluster
replication notes); stdlib `httputil.ReverseProxy` with `Rewrite`/`SetURL` for
forwarding (Decision Protocol in `store-mode-cluster` spec).

**Consequences:** `internal/store/cluster` is a leaf package with no engine
import; cluster-mode `prism-store` opens no `DATA_DIR` catalog. Ingest and
admin remain on client/standalone nodes only until a later federation slice.

### Shared query plane + metrics open-set (2026-08, issue #141)

**Decision:** Grafana PromQL/`/sql`/`/query` execute on the shared store process
(standalone or `RUN_JOBS=false` replica). They are **not** proxied to tenant
`prism-cache`. Writer PromQL and `GET /query` SELECT live `hot_current` /
`hot_prev` (plus overlapping L* unless `hot_only`). Replica PromQL/`/sql` /
`GET /query` read the ticker `hot/current.*` sandbox and never open
`engine.duckdb`. There is no request-path snapshot export. `hot_only` means
live hot tables only (writer) or the ticker snapshot only (replica), not
“tenant does hot / shared does cold.” Metrics planners skip files whose
`[min_ts, max_ts]` cannot overlap the query window (Iceberg-style manifest
min/max skip; same overlap test as logs). Replica auto-hot uses the snapshot’s
actual min/max, not the reader’s `HOT_WINDOW_*`.

**References:** Apache Iceberg scan planning —
https://iceberg.apache.org/docs/latest/performance/

**Consequences:** a 1h Explore panel opens O(hot + overlapping L0), not every
live tier file. Tenant writer CPU stays ingest/merge. `MODE=cluster`
scatter-gather and Grafana URL changes are out of this slice.

### RBAC — JWT/OIDC identity + per-tenant roles (2026-07)

**Decision:** optional HTTP RBAC enabled by `AUTHZ_POLICY_FILE`: JWT verified
against OIDC/JWKS (`internal/store/auth`); deny-by-default YAML policy with
fixed reader/writer/admin roles and per-tenant bindings (`internal/store/authz`);
404 for unauthorized tenants (anti-enumeration); enforce at cluster coordinator
**and** client (defense-in-depth); forward the original JWT, trust no identity
header.

**References:** Kubernetes RBAC deny-by-default model —
https://kubernetes.io/docs/reference/access-authn-authz/rbac/ ; OWASP API1:2023
BOLA — https://owasp.org/API-Security/editions/2023/en/0xa1-broken-object-level-authorization/ ;
Kubernetes projected SA tokens (OIDC JWT, audience-bound) —
https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/ .

**Consequences:** RBAC deps (`go-oidc`, YAML) live only under `internal/store`
and `cmd/prism-store`; `cmd/prism` import graph stays free of them. Flight ingest
keeps `AUTH_MODE`. Policy is read-only (mounted file); no API mutates bindings.

### Arbitrary read-only SQL API — tenant sandbox (2026-07)

**Decision:** `POST /{ns}/sql` executes untrusted read-only SQL in a per-request
in-memory DuckDB sandbox. A writer prefers ATTACH of `engine.duckdb` READ_ONLY
into that sandbox (fallback: SELECT-only on the query handle) and exposes
`metrics` as live `hot_current` ∪ `hot_prev` ∪ overlapping L*. A replica pins
the ticker snapshot and overlapping L* and never opens `engine.duckdb`. Neither
path exports a snapshot on the request. Mixed trees during format flips are
supported (Parquet via `read_parquet`, `.duckdb` via read-only ATTACH;
`allowed_directories=[tenantRoot]` on DuckDB ≥1.2), then DuckDB hardening
(`enable_external_access=false`, extension knobs, `lock_configuration=true`).
RBAC action `query`; same admin plane and cluster routing as structured query.

**References:** DuckDB Securing guide —
https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview ;
OWASP API1 BOLA —
https://owasp.org/API-Security/editions/2023/en/0xa1-broken-object-level-authorization/ .

**Consequences:** Store-only surface (`internal/store/query`, `cmd/prism-store`);
agent binary unchanged. Writer: ATTACH or query handle per SQL request, no COPY.
Replica: one snapshot pin + sandbox per SQL request. Bounded by
`SQL_API_MAX_ROWS`, `SQL_API_TIMEOUT_SECONDS`, and `DUCKDB_MEMORY_LIMIT`.

### Arrow IPC streaming for POST /{ns}/sql (2026-07)

**Decision:** content-negotiate an optional Arrow IPC stream on the existing SQL
endpoint (`Accept: application/vnd.apache.arrow.stream`). DuckDB RecordBatches
stream zero-copy via go-duckdb v2's Arrow interface (`duckdb_arrow` build tag);
JSON remains default. Same per-request sandbox, RBAC, row cap
(`LIMIT rowCap+1` in-engine), and `X-Prism-Truncated` HTTP trailer. Cluster
reverse proxy sets `FlushInterval=-1` for streaming.

**References:** Arrow IPC streaming format —
https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format ;
go-duckdb v2 Arrow interface (`duckdb_arrow` tag).

**Consequences:** Arrow code lives under `internal/store/query` behind
`duckdb_arrow`; stub returns `406` without the tag so `go build ./...` still
works. `cmd/prism` import graph unchanged (CGO-free). Production store builds
(`Makefile`, goreleaser, docker-store) always include the tag.

### Optional `/sql` in-flight limiter + uniform DuckDB caps (2026-07)

**Decision:** optional bounded queue on `POST /{ns}/sql` (`SQL_API_QUEUE_ENABLED`,
default off) with `429` + `Retry-After` backpressure on data nodes only; reuse
`DUCKDB_THREADS` / `DUCKDB_MEMORY_LIMIT` for merge and rollup workers (not just
engine/sandbox); wire `MAX_OPEN_TENANTS` LRU on the tenant engine.

**Consequences:** turns unbounded `concurrent /sql × memory_limit` into a
configurable ceiling when enabled; one knob set governs every DuckDB instance.
See [`MEMORY.md`](MEMORY.md) and [`CONFIG.md`](CONFIG.md) §14.

### PromQL-compatible read API (2026-07)

**Decision:** serve the Prometheus HTTP read API
(`/{ns}/api/v1/{query,query_range,series,labels,label/<name>/values}`) by
embedding the canonical `github.com/prometheus/prometheus/promql` engine over a
DuckDB-backed `storage.Queryable`. On a writer the adapter SELECTs live
`hot_current`/`hot_prev` union overlapping L* on the query handle (same
Connector as ingest, `MaxOpenConns=1`) — not a per-request snapshot. On a
replica it reads the ticker snapshot sandbox `metrics` view. It pushes the
`__name__` equality plus time bounds and an `ORDER BY "__name__", labels, ts`
into DuckDB, streams the sorted cursor into series, and **parses the opaque
`labels` text into a Prometheus label set at query time** — so there is **no
data-model, schema, or output-contract change** and PromQL works over all
existing Parquet. The stored ingest `ts` is the sample timestamp. Read-only and
additive: RBAC action `query`, the `/sql` in-flight queue, `QUERY_HOT_ONLY`
(live hot tables on a writer; ticker snapshot on a replica), and cluster
routing are reused unchanged; registration is gated by `PROMQL_API_ENABLED`
(default on) and is metrics-only.

**References:** Prometheus PromQL engine (`EngineOpts.MaxSamples`) —
https://github.com/prometheus/prometheus/blob/main/promql/engine.go ; Prometheus
HTTP API response format —
https://prometheus.io/docs/prometheus/latest/querying/api/ .

**Consequences:** `github.com/prometheus/prometheus` is added to `internal/store`
only; the `cmd/prism` import graph stays free of it and the `CGO_ENABLED=0` agent
build is unchanged (verified in CI). Memory is bounded by `PROMQL_MAX_SAMPLES`
(mirrors Prometheus `--query.max-samples`), the shared DuckDB caps, and live
hot tables (writer query handle, no extra DuckDB instance) or the replica
sandbox hot-only union. Rollup projections are excluded (they drop labels).
Native histograms and PromQL write/rules/remote_write are out of scope.

### Loki-compatible logs read API (2026-08)

**Decision:** serve the Grafana Loki HTTP read API
(`/{ns}/loki/api/v1/{query,query_range,labels,label/<name>/values}`) over the existing
file-backed `logs` relation, with a **LogQL subset** — stream selectors plus line
filters — parsed in-repo and pushed into DuckDB `WHERE` clauses. It reuses the
**same per-request `/sql` sandbox** (tenant isolation, `allowed_directories`,
memory/thread caps), RBAC action `query`, the in-flight queue, and cluster
routing; registration is gated by `LOKI_API_ENABLED` (default on) and is
logs-only. Read-only and additive: no ingest, agent, or output-contract change.

Chosen over a custom Grafana datasource plugin (no plugin signing/ship matrix)
and over embedding Loki (no second storage engine or index). Metric LogQL
(`rate`, `count_over_time`, aggregations) and pipeline stages (`| json`,
`| logfmt`, label filters, formatters) return `400` rather than a partial
answer. A logs Parquet has no event-time column, so a landed window's **file
mtime** stamps its rows (one `Stat` per file), the `message` (or mined
`template`) is the line, text columns plus a synthetic `job="prism"` are stream
labels, and `count` is exposed as a label string.

**References:** Grafana Loki HTTP API —
https://grafana.com/docs/loki/latest/reference/loki-http-api/ ; LogQL log queries
— https://grafana.com/docs/loki/latest/query/log_queries/ .

**Consequences:** no new dependency (the subset parser is stdlib `regexp` +
hand-rolled scanning) and the agent build is untouched. Bounds are the shared
`/sql` caps: `SQL_API_MAX_ROWS` caps entries per query (`limit` defaults to
Loki's 100), `SQL_API_TIMEOUT_SECONDS` bounds execution. Because logs never enter
the metrics hot catalog, the API is unaffected by `QUERY_HOT_ONLY` and a
`RUN_JOBS=false` reader on a read-only data mount serves it identically to the
writer (proved by `make loki-e2e`). Tail/websocket, push, `series`, and volume
endpoints are out of scope.

### prism-alert — PromQL ruler + Alertmanager webhook (2026-07)

**Status:** accepted (2026-07, issue #68).

**Context:** the store serves a PromQL read API but has no alerting. We need a
third binary (`cmd/prism-alert`) that loads Prometheus alerting-rule YAML,
evaluates each rule against the store's `/{ns}/api/v1/query` endpoint, runs the
`for`/`keep_firing_for`/resolve state machine with `$value`/`$labels`
templating, groups alerts Alertmanager-style, and POSTs the **identical
Alertmanager v4 webhook** the existing prism notifier already consumes. One
instance rules for exactly one tenant.

**Decision — lean in-tree state machine, not `rules.Manager`.** We reuse only
the canonical, dependency-light Prometheus packages — `model/rulefmt` (rule
parse + expression validation), `promql/parser`, `template` ($value/$labels),
and `promql` (types) — and implement the pending→firing→resolved state machine
in `internal/alert/ruler` ourselves. Importing `prometheus/rules.Manager` would
transitively pull the Alertmanager notifier and its cloud service-discovery
config (`storage/remote` sigv4 → AWS/Azure/GCP SDKs, ~124 packages), bloating a
binary that keeps no TSDB and talks to exactly one notifier over one webhook.
The ruler is pure Go (`CGO_ENABLED=0`) like the agent.

**Decision — package + transport.** `internal/alert/{config,ruler,notify,events}`:
`ruler` owns rule compilation, the HTTP PromQL `QueryFunc` (reader JWT read
fresh per request from a mounted file so rotation needs no restart), and the
state machine; `notify` owns the Alertmanager-style dispatcher (`group_wait` /
`group_interval` / `repeat_interval` / `resolve_timeout`) and the v4 webhook
client (bearer auth, ≥256 KiB payload chunking, bounded backoff); `events`
POSTs one parquet row to prism-store ingest on pending→firing and
firing→resolved only (`alert_events` `/sql` relation). Query failures
**fail open** — a rule's alert state is left untouched rather than spuriously
resolved. Persist and webhook delivery are independently fail-open.

**References:** Prometheus alerting rules & `for`/`keep_firing_for` semantics —
https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/ ;
Alertmanager webhook (v4) payload —
https://prometheus.io/docs/alerting/latest/configuration/#webhook_config ;
Alertmanager routing/grouping (`group_wait`/`group_interval`/`repeat_interval`) —
https://prometheus.io/docs/alerting/latest/configuration/#route .

**Consequences:** the alerting contract, env reference, and route table live in
[`ALERTING.md`](ALERTING.md) and [`CONFIG.md`](CONFIG.md) §15. `cmd/prism` and
`cmd/prism-store` import graphs are unchanged; `go.mod` gains no cloud SDK
(verified in CI). The e2e (`test/e2e`, build tag `e2e`) drives the full chain
against the **real** `promql` engine over an in-memory `storage.Queryable`
(no `teststorage`/`promqltest`, which would re-introduce the sigv4 SDKs),
covering a firing→resolved transition end to end. Packaged as a signed
multi-arch image (`ghcr.io/prism-utils/prism-alert`) and the project-agnostic
`deploy/charts/prism-alert` Helm chart.

### Read queue on by default + live snapshot route (2026-08)

**Decision:** the read limiter now defaults **on** (`SQL_API_QUEUE_ENABLED=true`)
with `MaxInFlight=2`, `MaxQueue=128`, and a `120 s` wait, and the limiter's live
state is served on the admin plane as `GET /admin/queue` (caps, in-flight,
waiting, cumulative shed total) behind the same auth as `/stats`. Sizing follows
**per-sandbox memory**, not CPU: `DUCKDB_MEMORY_LIMIT` is a shared engine+extra
budget (one extra instance at a time); a shared writer OOM-kills long before it
saturates cores (`inflight=16` was OOMKilled at 6Gi; `inflight=10` does not fit
10Gi at a `6500MB` cap). Depth plus a long wait, not concurrency, absorbs 100+ panel
dashboard fan-out. The snapshot is a plain JSON route rather than a Prometheus
exporter: atomic reads, no scrape registry or cardinality, and the same admin
plane a UI already calls for `/stats`.

**References:** Loki `querier.max-concurrent` (CPU-sized default of 4) —
https://github.com/grafana/loki/blob/main/pkg/querier/querier.go ; running /
waiting / limit / rejected as the minimal load-shedder surface —
https://pkg.go.dev/github.com/pior/loadshedder .

**Consequences:** a fresh or misconfigured deploy is memory-safe without
operator env; explicit env still wins, and `SQL_API_QUEUE_ENABLED=false` restores
unbounded reads. The frozen `/stats` billing JSON is untouched. A `MODE=cluster`
coordinator holds no limiter, so it does not register the route (`404`) rather
than publish zeros an operator would misread. See [`MEMORY.md`](MEMORY.md),

### Prometheus USE exporter on the store (2026-08)

**Decision:** prism-store serves `GET /metrics` from a **private**
`prometheus.Registry` — never the global default, so no test or library can
leak collectors into it — carrying the standard Go and process collectors plus
a USE-shaped store surface: utilization and saturation as gauges (queue
in-flight and waiting against their caps, resident tenant handles against
`MAX_OPEN_TENANTS`, landing-file depth against `MAX_LOG_FILES`), errors as
counters (HTTP status classes, reason-tagged queue sheds, lifecycle tick
failures), and latency as histograms. `METRICS_ENABLED` defaults **on**,
`METRICS_PATH` defaults `/metrics`, and `METRICS_PER_TENANT` defaults **off**
(set `METRICS_PER_TENANT=true` to add a capped `tenant` label and derive ALL as
`sum without (tenant)`). `MEMORY_OBSERVE` defaults **off**. When it is on and
metrics are enabled, the same scrape adds cgroup v2 memory files, parsed
`GOMEMLIMIT` / `DUCKDB_MEMORY_LIMIT`, live DuckDB instance counts on a closed
`role` set, and per-lifecycle-job RSS / heap / cgroup snapshots. It does not
duplicate `go_*` or `process_*`.

The endpoint sits on the same listener as the health probes on every plane —
including the `MODE=cluster` coordinator, which exports the runtime view even
though it owns no engine or queue — and is unauthenticated. A dedicated
metrics port is deferred; a NetworkPolicy is the gate.

Two invariants keep cardinality finite. HTTP route labels come from a closed
set supplied at wiring time and are never derived from a request path, so no
URL can mint a series. Tenant labels are validated, capped at 256 distinct
values, and fold into a single overflow series beyond that. File gauges are
handed over from scans the lifecycle ticks already ran, so a scrape performs no
disk I/O and its cost does not grow with the data directory.

**References:** client_golang registry + Go/process collectors —
https://prometheus.io/docs/guides/go-application/ ; the USE method (utilization
/ saturation / errors) — https://www.brendangregg.com/usemethod.html ; metric
and label naming, including cardinality guidance —
https://prometheus.io/docs/practices/naming/ .

**Consequences:** `github.com/prometheus/client_golang` becomes a direct
dependency of `internal/store` only; it is pure Go, so the `CGO_ENABLED=0`
agent build is unaffected. The frozen `/stats` billing JSON and the
`/admin/queue` snapshot are unchanged — the exporter is additive, and
`/admin/queue` remains the authenticated, tenant-free JSON a UI already calls.
Turning the exporter off registers no collectors at all, so the cost of running
without it is zero. Homelab scrape wiring, alert rules, and `/admin/resources`
charts are a sibling task. See [`STORE.md`](STORE.md) and
[`CONFIG.md`](CONFIG.md) §14.

### Merge-time materializations (2026-08)

**Decision:** named read-only SQL runs after merge dest rename **and** after flush writes L0 (`internal/store/materialize`), writing `<tenant>/materializations/<name>/<ts>-<id>.parquet`. Grafana queries `mat_<name>` via `/sql`. This is not `ROLLUP_STEPS` (labels dropped; PromQL unused). Empty config is a merge/flush no-op. Shared RO (`RUN_JOBS=false`) does not write. Materialization parquet ages on `MATERIALIZATION_RETENTION_DAYS` (default 365) by `MAX(bucket)`, independent of raw `RETENTION_DAYS`.

**References:** ClickHouse incremental materialized views —
https://clickhouse.com/docs/concepts/features/materialized-views/incremental-materialized-view
; Prometheus recording rules —
https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/
; dbt incremental merge —
https://docs.getdbt.com/docs/build/incremental-strategy .

**Consequences:** extra COPY per configured name per merge dest and per flush L0, capped by existing DuckDB limits and the extra-instance gate. Compaction identity is dest basename + `.compacted` sidecar (write dest, then compact sources). v1 serving API is `/sql` only. Retention deletes a mat file only when `MAX(bucket)` is a real timestamp strictly before the 365d cutoff; missing `bucket` / unreadable / NULL max is skipped so arbitrary-schema names are not treated as expired rollups. See [`STORE.md`](STORE.md) and [`CONFIG.md`](CONFIG.md).

