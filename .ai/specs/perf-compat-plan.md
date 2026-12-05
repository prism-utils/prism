# Spec: Compatibility-preserving performance plan (prism-store + agent)

Status: READY
<!-- Implementation landed on cursor/perf-compat-plan-2378. Defaults preserve today.
     Loki /labels names skip DuckDB (G). METRICS_LABEL_INDEX default off (P). -->

- **Slug / branch:** `cursor/perf-compat-plan-2378`
- **Owner phase:** orchestrator (plan only)
- **PLAN phase(s):** Store query + ingest + agent HTTP (post store-query / logs-plane-perf)

## 1. Task

Keep prism working, make it faster, and **do not break current clients**.

A five-agent swarm reviewed HTTP/gRPC transport, the DuckDB query sandbox, ingest/write amplification, Grafana/cluster hops, and metadata caches. This spec is the voted plan: well-known patterns (connection reuse, generation-stamped caches, fewer roundtrips, less copy) shipped as **additive defaults** where behavior is identical, and **env flags** wherever freshness, isolation, or wire format could change.

## 2. Scope

- **In scope:** a ranked, compatibility-safe plan for `cmd/prism-store`, `internal/store/**`, agent `internal/output/http`, `internal/input/prometheus`, and (later) Flight keepalive. Child PRs implement one row of §6 at a time, TDD, no breaking OUTPUT_CONTRACT / PromQL / Loki / `/sql` JSON.
- **Out of scope for this file:** implementing the child PRs; raising `SQL_API_MAX_INFLIGHT` without cutting per-sandbox cost; scatter-gather `MODE=cluster`; PromQL over `mat_*`; skipping leaf JWT verify; HTTP/2 ingest as default.

## 3. Open questions

Resolved during the swarm + a topology check against homelab-apps charts (not guessed):

- [x] Q: Where does Homelab Grafana actually query? — A: **Shared `prism-proxy`**, `RUN_JOBS=false`, `dataReadOnly: true`, loopback `http://localhost:8080`. Per-tenant **`prism-cache`** is the writer (`RUN_JOBS=true`). Grafana is **not** on the writer and **not** `MODE=cluster`. Confirmed in `homelab-apps/services/prism-proxy/{README.md,chart/values.yaml}` and `prism-central.ts` (`grafanaProxyUrl`).
- [x] Q: Who still hits the writer query path? — A: **Ingest** (public Traefik → `prism-cache`) and **prism-alert** PromQL against the writer. Standalone / live-demo all-in-one also export-on-query.
- [x] Q: May PromQL reuse a DuckDB sandbox across requests? — A: **Not in Wave 1.** `/sql` isolation stays inviolable (lock + discard). PromQL may later reuse an **unlocked bootstrap** pool (`LOAD parquet` only) behind a flag; skip-`lock_configuration` reuse is Wave 3.
- [x] Q: Breaking changes? — A: **None by default.** Freshness, HTTP/2 ingest, result cache, flush-on-ACK, and descriptor mapping are flags defaulting to today’s behavior.

## 4. Decision log

- **Topology-first ranking, not generic “make DuckDB faster”:**
  - ref: homelab-apps `services/prism-proxy/README.md` reader/writer table; DESIGN.md “Shared query plane” (Grafana on the shared store, not tenant `prism-cache`).
  - perf: Grafana pays RO-replica costs (copy-pin, per-request `:memory:` DuckDB, metrics `FileBounds`, label APIs on the shared inflight queue). Writer pays ingest copies + export-on-query for alerts/all-in-one.
  - product: optimizing cluster h2c or writer snapshot-on-query does not move Homelab dashboards.

- **No breaking wire/API changes; flags for freshness:**
  - ref: `docs/OUTPUT_CONTRACT.md`; Prometheus HTTP API; Loki query_range JSON; DESIGN.md per-request SQL sandbox.
  - perf: pooling, generation caches, stream-to-final, and skip-sandbox metadata are byte-identical.
  - product: operators keep today’s freshness until they opt in (`HOT_SNAPSHOT_ON_QUERY`, result cache, flush-inline).

- **Do not raise `SQL_API_MAX_INFLIGHT` until per-query RSS drops:**
  - ref: `docs/MEMORY.md`; homelab-apps prism-proxy values (`sqlAPIMaxInFlight: 6`, comment: inflight=16 OOM’d 2026-08-06).
  - perf: more inflight multiplies `:memory:` DuckDB × `DUCKDB_MEMORY_LIMIT`.
  - product: queue wait is preferable to cgroup OOM of Grafana+store.

- **Logs already have the catalog pattern; metrics must copy it:**
  - ref: `.ai/specs/logs-plane-perf.md` (`logsFileMetaCache`); Iceberg scan planning https://iceberg.apache.org/docs/latest/performance/
  - perf: every PromQL still opens a bounds DuckDB for hot `FileBounds` because snapshot export does not bump `.meta_generation`.
  - product: same skip/overlap rules; fail closed (open overlapping L0) on cache miss.

- **Grafana will not call a batch PromQL route:**
  - ref: Grafana Prometheus datasource = N independent `/api/v1/query` + `query_range` + labels (HTTP/1.1 loopback).
  - perf: server-side **identical-query singleflight** coalesces duplicate panels/retries without a new API.
  - product: no client change.

- **HTTP/2 ingest stays off by default:**
  - ref: Go `http.Transport`: custom `DialContext`/`TLSClientConfig` disables HTTP/2 unless `ForceAttemptHTTP2`; large POST + h2 flow-control can lose to HTTP/1.1 keep-alive.
  - perf: cloning `DefaultTransport` restores `MaxIdleConnsPerHost` (today **2** on the TLS path) and TLS session cache.
  - product: optional `PRISM_HTTP_CLIENT_HTTP2` later.

## 5. What already works (do not redo)

- Tenant engine LRU (`MAX_OPEN_TENANTS`), hot snapshot **export** singleflight, hot snapshot **inode pin** (hardlink on RW).
- Logs generation cache, time prune, `read_parquet([...])` O(1) depth, label cardinality index (underused by handlers).
- Metrics open-set prune + auto-hot (`metrics-openset-prune`); footer `parquet_metadata` (`metrics-bounds-footer`).
- RO replica skips `ExportHotSnapshot` and never opens writable `engine.duckdb`.
- JWKS cached by `go-oidc` / static file (not a per-request HTTP hop). Do **not** skip leaf JWT.
- Cluster authorize-before-proxy; `FlushInterval=-1` for Arrow; 499 on client cancel.
- Agent HTTP client reused for process lifetime; Flight client dial-once; log coalesce machinery exists (default **off**).
- Arrow `/sql` already negotiated; Grafana Prom/Loki stay JSON.

## 6. Ranked plan (waves)

Compatibility key: **identical** = ship as the new default, tests lock today’s JSON/status/bytes. **flag** = env opt-in, default = current behavior.

### Wave 1 — Homelab Grafana / shared RO query plane

These are the live dashboard path (`prism-proxy`, `RUN_JOBS=false`).

| PR | ID | Change | Compat | Why |
|---|---|---|---|---|
| 1.1 | **E** | Process-local `metricsFileMetaCache` like logs: tier list/bounds stamped on `metricsmeta` generation; **hot** bounds keyed by `(path, size, mtime)` / inode — never generation-only (export does not bump gen). No live `FileBounds` DuckDB when the hot file is unchanged. | identical | Every PromQL/`/sql` metrics hit currently opens a 128MB bounds DuckDB for hot stats. |
| 1.2 | **F** | Share the hot-snapshot pin by inode + refcount. On `EROFS`/`EACCES`, **one** copy per inode (writable emptyDir or `/tmp` cache), not one `io.Copy` of `current.parquet` per Grafana panel. | identical | RO query plane cannot `link(2)` beside `hot/`; pin falls back to `copyPinToTemp` per request (`hot_snapshot_pin.go`). |
| 1.3 | **G** | Loki `/labels` and `/label/{name}/values` (empty/indexable selector): answer from `.label_index.json` / synthetic `job=prism` **without** `:memory:` DuckDB and **without** taking the shared SQL/PromQL/Loki inflight slot. Fall back to today’s sandbox when matchers need a scan. PromQL labels stay on sandbox until Wave 3 **P**. | identical JSON | Grafana variables share `sqlAPIMaxInFlight` with `query_range` and still `openLokiSandbox` after the index exists. |
| 1.4 | **H** | `POST /{ns}/sql`: bind only referenced views (`metrics` / `logs` / `mat_*` / `alert_events`). Fail closed: if parse is unsure, bind all (today). Do **not** apply `start`/`end` to logs without a flag. | identical | Infinity home panels (`FROM alert_events`) still ATTACH every log segment. |
| 1.5 | **K** | PromQL identical-query **singleflight** keyed by `ns + expr + start/end/step/time + hot_only + metricsGen + hotMtime`. Cancelled waiter must not abort siblings (same rule as export singleflight). Not a stored cache. | identical bytes; optional `QUERY_SINGLEFLIGHT=false` kill switch | Dashboard refresh of the same `up` / `rate(...)` still opens N sandboxes after export coalesce. |

### Wave 2 — Writer ingest + agent connections + cluster insurance

| PR | ID | Change | Compat | Why |
|---|---|---|---|---|
| 2.1 | **I** | `LandLogWindow`: peek magic, stream once, `Rename` into landing / `.pending`. Drop `ReadFile` + second `WriteFile`. | identical 204/names | Peak RAM = full window twice; two disk writes on the ACK path. |
| 2.2 | **C** | Clone `http.DefaultTransport` then overlay `TLSClientConfig` for agent HTTP output + Prometheus scrape. Restore pooling, `IdleConnTimeout`, `ClientSessionCache`. **HTTP/2 ingest default off.** | identical; `PRISM_HTTP_CLIENT_HTTP2` later | TLS path today is a bare `Transport` → `MaxIdleConnsPerHost=2`, no HTTP/2, idle timeout 0. |
| 2.3 | **N** | Writer (`RUN_JOBS=true`): serve ticker snapshot when mtime is within `HOT_SNAPSHOT_SECONDS`; skip per-request `ExportHotSnapshot`. | **flag** `HOT_SNAPSHOT_ON_QUERY` default **true** (today) | Grafana already skips this. Alerts + standalone still COPY `hot_current` under exclusive `te.mu` (ingest convoy). Operators opt into ticker freshness. |
| 2.4 | **M** | Metrics ingest: `INSERT` + schedule flush; L0 `COPY` stays on `FLUSH_TICK`. Keep inline flush if jobs/ticker are off. | **flag** `INGEST_FLUSH_INLINE` default **true** (today) | First ingest after a missed tick currently flushes L0 before 204. |
| 2.5 | **A+B** | Cluster `ReverseProxy`: `MaxIdleConns` / `MaxIdleConnsPerHost` like DefaultTransport. Raise `ResponseHeaderTimeout` to ≥ queue wait + query timeout (or 0). | pooling identical; timeout **env** `CLUSTER_PROXY_RESPONSE_HEADER_TIMEOUT` safer default | Unused by Homelab Grafana; still a real 502-vs-120s-queue bug when `MODE=cluster` is used. Cheap. |

### Wave 3 — Flagged bigger bets (after Wave 1 measured)

| PR | ID | Change | Compat |
|---|---|---|---|
| 3.1 | **J** | Sandbox **bootstrap** pool: reuse connectors after `LOAD parquet`, still pin + `CREATE VIEW` + lock + **discard**. Never reuse locked `/sql` conns. | **flag** `PRISM_SANDBOX_POOL=off\|bootstrap` default `off` |
| 3.2 | **L** | PromQL result cache keyed `ns+expr+range+step+metricsGen+hotMtime`. Never cache errors. Short TTL ≤ snapshot interval. | **flag** `QUERY_RESULT_CACHE` default **off** |
| 3.3 | **P** | Metrics series/label index at flush/merge + cheap hot overlay; PromQL `/labels` `/series` skip full DISTINCT. | **flag** until proven vs open-set |
| 3.4 | **O** | Optional `Idempotency-Key` / content hash on ingest; without header, today’s insert-always. | **flag** + new header (additive) |
| 3.5 | **Q** | Loki `|=` bloom prune from parquet footer KV already written by the encoder. Fail open (scan) if missing. Never prune regexp. | **flag** `LOGS_BLOOM_PRUNE` |
| 3.6 | **D** | Flight gRPC keepalive pings (client+server). | additive; Homelab ingest is HTTP parquet |

### Explicitly later / drop (this epic)

| ID | Item | Why |
|---|---|---|
| **R** | JWT token verify cache | JWKS already cached; CPU dust vs DuckDB. **Never skip leaf JWT.** |
| **S** | Cluster h2c | Grafana is loopback HTTP/1.1; flag only if coordinator is actually in front. |
| **T** | Route `GET /{ns}/query` through the sandbox | Changes freshness (live `hot_current` → snapshot). Grafana unused. |
| — | Batch PromQL HTTP API | Grafana will not call it. Singleflight (K) is the server-side equivalent. |
| — | Query through tenant `engine.duckdb` | Breaks RO replica + writer lock isolation. Two DuckDB worlds stay. |
| — | Default-on HTTP/2 for large ingest POST | Measure first; h2 window/HOL risk. |
| — | Raise inflight without Wave 1 | Documented OOM. |
| — | Enable log coalesce by default | Changes land timing; knobs already exist. |

## 7. Compatibility contract (every child PR)

1. **Prometheus / Loki / `/sql` JSON envelopes stay byte-stable** unless a test documents an additive header (`ETag`, `X-Prism-Truncated` already exists).
2. **OUTPUT_CONTRACT** ingest status codes, artifact names, and parquet schema do not change.
3. **Default env = today’s semantics.** Flags may change freshness or pooling only.
4. **Fail closed** on cache miss (open more files / bind more views), never serve empty as success.
5. **RBAC and anti-enumeration 404 bodies** stay byte-identical.
6. **Do not add `IdleTimeout`/`WriteTimeout`** on `http.Server` (keep-alive + Arrow streams).

## 8. Suggested child specs (implement later, one per PR)

Wave 1:

1. `feat/metrics-meta-cache` — E
2. `feat/hot-pin-share` — F
3. `feat/loki-label-fastpath` — G
4. `feat/sql-bind-used-views` — H
5. `feat/promql-query-singleflight` — K

Wave 2+: open only after the matching Wave 1 PR is `ALL_OK` or when ingest is the explicit ask.

## 9. Acceptance checklist (this plan document)

- [x] Five-agent swarm + discussion/vote recorded
- [x] Homelab Grafana topology verified (RO `prism-proxy`, not writer, not cluster)
- [x] Each change labeled identical vs flag, with default = current behavior
- [x] Breaking ideas parked or flagged
- [x] Implementation on `cursor/perf-compat-plan-2378` (query plane + ingest/HTTP + SQL/PromQL flags)
- [x] Tests written first on each implementer branch
- [x] `make test` green on the merge (`golangci-lint` not installed in this environment)

## 10. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines** (plan lives in `.ai/specs/`, Decision Protocol filled)
- [ ] **Gate 2 — Tests cover edge cases** — N/A plan-only; child PRs own this
- [ ] **Gate 3 — Docs & comments match**
- [ ] **Gate 4 — Comments are atomic**
- [ ] Full docs/REVIEW.md checklist — N/A product code

## 11. Reviewer notes

_(empty until first review)_

## 12. Swarm vote appendix

Agents: (1) HTTP/gRPC transport, (2) query/DuckDB sandbox, (3) ingest/write amp, (4) Grafana/cluster hops, (5) cache/metadata.

After the discussion round, Agent 4 corrected its own first topology claim: Homelab Grafana is the **RO sidecar**, not the writer. That correction is authoritative (charts + `grafanaProxyUrl`). Consequences:

- **F (shared RO pin)** and **E (metrics catalog cache)** and **G (Loki label fast path)** are Wave 1, not “writer snapshot” work.
- **N (stop per-query export)** is Wave 2 + flag: already skipped on Grafana; still hits prism-alert / standalone.
- **A/B cluster pooling/timeout** ship as a small insurance PR, not the dashboard bottleneck.
- **K before L:** singleflight stores nothing; result cache is a new stale-result surface and stays default-off.
