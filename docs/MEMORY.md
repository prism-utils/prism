# prism-store memory model

Standalone reference for sizing and limiting memory on `prism-store` data nodes
(standalone and `client` modes). Configuration knobs live in
[`CONFIG.md`](CONFIG.md) §14; operational features in [`STORE.md`](STORE.md).

---

## No global DuckDB pool

`prism-store` does **not** share one DuckDB memory pool across tenants or
requests. Each tenant gets a **separate on-disk DuckDB** at
`<DATA_DIR>/<tenant>/engine.duckdb`, opened on demand and cached in an LRU
bounded by `MAX_OPEN_TENANTS` (default `32`). Each tenant opens **three** `sql.DB` handles on **one** Connector (ingest,
snapshot/L0 COPY, query), each `SetMaxOpenConns(1)`. That is in-process
multi-connection, not a second DuckDB instance.

Writer PromQL uses the query handle (no extra `:memory:` instance). Every
`POST /{ns}/sql` request may open an additional **ephemeral in-memory**
DuckDB sandbox (`:memory:`) that is discarded when the request completes
(replica always; writer prefers ATTACH of `engine.duckdb` READ_ONLY into that
sandbox).

`DUCKDB_MEMORY_LIMIT` is a **shared budget**, not a per-instance cap. The
tenant engine gets two thirds; one extra instance (`/sql` sandbox, COUNT
DISTINCT parquet, merge, or rollup) gets one third (`PRISM_EPHEMERAL_DUCKDB_MEMORY`
overrides the extra slice, clamped to half the budget). A process-wide
semaphore admits **at most one** extra instance at a time. Further `/sql`
requests wait on the request deadline then return `429`.

---

## Worst-case peak model

Treat soft caps as ceilings, not reservations — idle open tenants hold only
their buffered working set; hot data is disk-backed in `engine.duckdb`.

```
peak ≈ engine(2/3 × DUCKDB_MEMORY_LIMIT)
     + one extra instance(1/3 × DUCKDB_MEMORY_LIMIT)
     + Go heap (GOMEMLIMIT)
```

768Mi writer (apps 35/40/25): `GOMEMLIMIT=268MiB`, `DUCKDB_MEMORY_LIMIT=307MB`
→ engine 205MB + extra 102MB + 268MiB ≈ **561Mi** (73% of 768, under 90%/691Mi).
Two extra instances cannot stack: `/sql`, COUNT DISTINCT, merge, and rollup
share one slot.

Multiply by **concurrently active** operations, not by `MAX_OPEN_TENANTS`.
An LRU-evicted tenant closes its engine and releases DuckDB memory.

With `RUN_JOBS=false`, the merge/rollup term drops to zero (see below).

---

## `DUCKDB_MEMORY_LIMIT` — meaning and scaling

When set, DuckDB applies `SET memory_limit='…'` on the tenant engine (2/3 of
the budget) and on the single extra instance (1/3, or `PRISM_EPHEMERAL_DUCKDB_MEMORY`).
When **unset**, DuckDB defaults to roughly **80% of host RAM** on the engine —
always set this in containers. Extra instances still SET `128MB` so a COUNT
DISTINCT or `/sql` sandbox cannot inherit host RAM.

| Query shape | Memory growth |
|---|---|
| Scans, filters, `COUNT`, `LIKE` | ~constant (streamed row-groups) |
| `GROUP BY`, `DISTINCT`, `JOIN` | ~cardinality (hash tables) |
| `ORDER BY`, large result sets | ~rows (engine and replica PromQL sandbox can spill; writer PromQL uses the query handle, no extra instance; `/sql` cannot) |

Peak working set often scales with **`DUCKDB_THREADS`** (parallel operators).

The limit is a **soft cap**: supported operators may spill to a temp directory.
True overflow surfaces as a **catchable query error**, not a process crash.

---

## Sandbox vs tenant engine spill behavior

| Instance | Temp directory | On limit exceeded |
|---|---|---|
| `/sql` sandbox | `max_temp_directory_size='0B'` | **Fail-fast** — query errors immediately; bounded, predictable |
| Writer PromQL (query handle) | Tenant engine temp dir | **No extra instance** — SELECT live hot on the query `sql.DB` |
| Replica PromQL sandbox | `max_temp_directory_size` = sandbox `memory_limit` | **Bounded spill** — `ORDER BY` of a pruned selector can finish |
| Tenant engine | Default temp dir | **Can spill** to disk under the tenant root |

Ad-hoc `/sql` stays at `0B` so untrusted SQL cannot grow unbounded via spill.
Writer PromQL is a controlled `SELECT` on the query handle (no extra instance).
Replica PromQL may spill up to the sandbox memory cap. The tenant engine keeps
spill as a safety valve.

---

## Hot-buffer growth (time-bounded only)

The hot ingest path (`hot_current` / `hot_prev`) has **no row or byte cap** —
only a **time window** (`HOT_WINDOW_MINUTES` or `HOT_WINDOW_SECONDS`), drained
by `FLUSH_TICK_SECONDS` and opportunistically on ingest when the deadline
passes.

High ingest within one window grows `hot_current` until flush. During L0 COPY,
transient peak includes both `hot_current` and `hot_prev`.

Sizing formula (from [`STORE.md`](STORE.md)):

```
mem ≈ 128 MiB + (ingest_rate × HOT_WINDOW_seconds × ~0.4 KiB/row) × ~1.5
```

Example: 5,000 samples/s with a 5-minute window ≈ **~1 GiB** hot-path memory.

---

## `RUN_JOBS=false` reader/writer split

When `RUN_JOBS=false`, background tickers (hot snapshot, flush, merge, rollups,
retention) are **not started**. This removes the merge/rollup DuckDB memory
term and makes reader nodes more predictable.

Ingest and query still run. Ingest can still trigger opportunistic hot flush.
Operators should treat such nodes as **read-only** — do not rely on them to
compact or enforce retention.

Reader pods over shared storage (`DATA_DIR` on a PVC or object-store FUSE) scale
horizontally for query load while a single writer pod runs `RUN_JOBS=true`.

---

## Arrow transport vs DuckDB memory

Arrow IPC is a **response encoding** of the same `POST /{ns}/sql` endpoint
(chosen via `Accept: application/vnd.apache.arrow.stream`). It is **not** a
separate route and did not replace `/sql`.

Arrow reduces **Go heap** and **wire size** (streaming batches vs a buffered
JSON array). It does **not** reduce the sandbox DuckDB working set.

JSON and Arrow requests count **equally** toward `/sql` concurrency when the
queue is enabled.

---

## Read queue (v1.3+, on by default since v1.9.6)

Without the queue, concurrent reads are unbounded — worst-case memory scales as
`concurrent_requests × DUCKDB_MEMORY_LIMIT`.

| Env | Default | Role |
|---|---|---|
| `SQL_API_QUEUE_ENABLED` | `true` | Master switch (`false` = unbounded reads) |
| `SQL_API_MAX_INFLIGHT` | `2` | Max concurrent read executions |
| `SQL_API_MAX_QUEUE` | `128` | Max requests waiting for a slot |
| `SQL_API_QUEUE_TIMEOUT_MS` | `120000` | Max wait before `429` |

On a **data node** (standalone or client — **not** the cluster coordinator),
middleware order is: auth → `OwnedTenantGuard` → limiter → handler. Cheap
rejections do not consume a slot. One limiter is shared by `/sql`, PromQL, and
Loki reads, so the caps bound total heavy-read concurrency on the node.

Backpressure: `429 Too Many Requests`, body `too many concurrent queries`,
header `Retry-After: 1`. `GET /admin/queue` on the admin plane reports live
in-flight, waiting, and cumulative shed counts — read it before changing caps.

**Sizing rule — memory first, then CPU.** Extra DuckDB instances share one
slot, so the hard constraint is

```
engine(2/3 × DUCKDB_MEMORY_LIMIT) + extra(1/3 × DUCKDB_MEMORY_LIMIT) + Go heap < ~90% of pod limit
```

and only then **`SQL_API_MAX_INFLIGHT × DUCKDB_THREADS ≈ CPU cores`**.

Production evidence for the `2 / 128 / 120s` default, from a shared
multi-tenant writer with `DUCKDB_MEMORY_LIMIT=6500MB` behind admin Grafana
dashboards that fan out to 100+ panels per refresh:

- `SQL_API_MAX_INFLIGHT=16` with a 6Gi pod limit → **OOMKilled**.
- `SQL_API_MAX_INFLIGHT=10` is likewise unsafe at that DuckDB cap: `10 ×
  6500MB` cannot fit under a 10Gi limit with merge and Go headroom.
- `2 / 128 / 120000` with a 10Gi limit soaks at a **~7.5 GiB** 7-day working-set
  peak, no restarts.

So raise in-flight only together with pod memory (or by lowering
`DUCKDB_MEMORY_LIMIT`). Prefer **depth + a long wait** over concurrency for
dashboard fan-out: a queued panel renders a second late, a shed panel renders
an error.

---

## Setting limits — recipe

1. Choose container hard memory limit **`M`**.
2. Reserve headroom **`H`** (~25–30%) for Go GC, OS page cache, and spikes.
3. Set **`GOMEMLIMIT`** and **`GOMAXPROCS`** via pod env — honored by the Go
   runtime automatically; the binary does not read them.
4. Compute per-instance DuckDB cap:

   ```
   DUCKDB_MEMORY_LIMIT ≈ 0.40 × M   # total DuckDB budget; store splits engine vs extra
   ```

5. Keep **`M` > Σ soft caps + headroom** so DuckDB spills (engine) or returns
   query errors (sandbox) before the kernel OOM-kills the pod.

See [`CONFIG.md`](CONFIG.md) §14 for every env var.

---

## Heterogeneous tenants

There is **no per-tenant memory limit map** in a single process today — one
global `DUCKDB_MEMORY_LIMIT` and `DUCKDB_THREADS` apply to all tenants on that
node.

**Recommended isolation:** cluster `MODE` with per-tenant or per-tenant-class
**client pods**, each with its own `DUCKDB_MEMORY_LIMIT`, `GOMEMLIMIT`, and
Kubernetes requests/limits. The pod limit **is** the per-tenant limit in
practice. Combine with RBAC bindings and Vault-issued JWTs (see
[`STORE.md`](STORE.md#rbac)).

`MAX_OPEN_TENANTS` bounds how many tenant **engines** stay resident simultaneously;
it does not cap concurrent `/sql` sandboxes — use the queue for that.

---

## Related docs

- [`CONFIG.md`](CONFIG.md) §14 — complete env reference
- [`STORE.md`](STORE.md) — features, SQL API, sizing table
- [`DESIGN.md`](DESIGN.md) §15 — store ADRs
