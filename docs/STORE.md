# prism-store — Store design

> The durable, tiered columnar store and query server for prism pipeline
> outputs. Today it accepts **metrics** artifacts only (`metrics-raw` per
> `docs/OUTPUT_CONTRACT.md` v1); logging artifacts land in later sub-issues.
> The store is the **consumer** side of that contract — the agent (`cmd/prism`)
> is the producer.

Architecture decisions live in [`DESIGN.md`](DESIGN.md) §15. Implementation
lands sub-issue by sub-issue; this page describes the target shape.

---

## Role

`prism-store` receives HTTP-parquet and optional Arrow Flight windows from edge
agents, lands them into per-tenant DuckDB hot catalogs, maintains tiered Parquet
segments, materializes rollups, and exposes read-only query endpoints.

### Features

| Area | Capability |
|---|---|
| **Ingest** | HTTP `POST /{ns}/ingest/{artifact}` (Parquet windows) and optional Arrow Flight `DoPut` when `FLIGHT_ADDR` is set — shared validation chain, lands in `hot_current`. |
| **Hot window** | Time-bounded ingest buffer (`HOT_WINDOW_*`); rolled to `hot_prev`, flushed to L0 on schedule (`FLUSH_TICK_SECONDS`) reconstructed from on-disk hot rows (survives restart), or opportunistically on ingest. |
| **Hot snapshot** | Ticker export of `hot_current` to `hot/current.parquet` or `hot/current.duckdb` (`HOT_SEGMENT_FORMAT`, default `parquet`; every `HOT_SNAPSHOT_SECONDS`). Writer PromQL/`GET /query` SELECT live hot tables; replicas pin this file. Request-path COPY is forbidden on the writer. |
| **Tiered storage** | Immutable Parquet segments `L0`…`L{n}` (`MAX_TIER`); Lucene-style merge compaction when `SEGMENTS_PER_TIER` reached. |
| **Merges** | Background tier merges (`MERGE_TICK_SECONDS`); honors `DUCKDB_THREADS` / `DUCKDB_MEMORY_LIMIT`. |
| **Rollups** | Downsampled Parquet under `rollups/{step}/` after L1+ merges (`ROLLUP_STEPS`); same DuckDB caps as merges. PromQL/`/sql` do not read them. |
| **Materializations** | Named SQL parquet under `materializations/<name>/` after merge dest and flush L0 (`MATERIALIZATIONS_FILE`); `/sql` view `mat_<name>`. |
| **Retention** | Deletes expired tier segments, rollups, log windows, published hot snapshots, and engine hot rows (`RETENTION_DAYS`); materializations by `MAX(bucket)` (`MATERIALIZATION_RETENTION_DAYS`, default 365). |
| **Structured query** | `GET /{ns}/query?start=&end=&step=` — union over hot + tiers + rollups; optional hot-only (`QUERY_HOT_ONLY`). |
| **Arbitrary SQL** | `POST /{ns}/sql` — read-only SQL in a per-request sandbox; JSON (default) or Arrow IPC stream on the **same route** via `Accept`. |
| **PromQL API** | `GET`/`POST /{ns}/api/v1/{query,query_range,series,labels,label/<name>/values}` — Prometheus-compatible read API over the tenant metrics view (`PROMQL_API_ENABLED`, default on). Metrics-only. |
| **Loki logs API** | `GET`/`POST /{ns}/loki/api/v1/{query,query_range,labels,label/<name>/values}` — Loki-compatible log read API plus a `vector()` instant subset for Grafana health (`LOKI_API_ENABLED`, default on). Logs-only. |
| **Read queue** | In-flight limiter on heavy reads (`SQL_API_QUEUE_ENABLED`, **default on**) with `429` + `Retry-After` backpressure on live clients; a gone waiter is `499`. |
| **Queue snapshot** | `GET /admin/queue` — live caps, in-flight, waiting, and shed total for operators. |
| **Prometheus metrics** | `GET /metrics` on every plane (`METRICS_ENABLED`, **default on**) — Go/process collectors plus USE series for HTTP, per-tenant queries, the read queue, the tenant LRU, and lifecycle jobs. |
| **RBAC** | Optional JWT/OIDC + deny-by-default YAML policy (`AUTHZ_POLICY_FILE`); fixed roles `reader` / `writer` / `admin`. |
| **Cluster modes** | `MODE=standalone` (all-in-one), `client` (owned tenants + local engine), `cluster` (stateless coordinator proxy). |
| **Metering / stats** | `GET /stats?ns=` — frozen billing JSON + on-disk bytes and compaction CPU seconds. |
| **Reader/writer split** | `RUN_JOBS=false` disables background maintenance; `/admin/tenants/{ns}/ensure` is a no-op 204 (query/ingest only). |
| **Tenant engine LRU** | `MAX_OPEN_TENANTS` caps resident per-tenant DuckDB handles. |

Memory sizing: [`MEMORY.md`](MEMORY.md). Full env reference: [`CONFIG.md`](CONFIG.md) §14.

### Deployment modes (`MODE`)

Bootstrap **`MODE`** selects one of three roles (default **`standalone`**):

| Mode | Role | Data | Query routing |
|---|---|---|---|
| `standalone` | Self-contained node | Engine + ingest + jobs on `DATA_DIR` | Local engine |
| `client` | Data-holding leaf fronted by a coordinator | Same as standalone | Local engine, but only for tenants listed in `CLIENT_TENANTS`; other tenants → `404` before the engine runs |
| `cluster` | Stateless coordinator/router | **None** — no engine, ingest, or background jobs | Forwards `GET` and `POST` `<prefix>/{ns}/query`, `{ns}/sql`, `{ns}/api/v1/*`, and `{ns}/loki/api/v1/*` to the owning client URL from `CLUSTER_CLIENTS` |

**Isolation guarantee:** identifier == tenant/namespace (`ns`). The coordinator routes
each query to **exactly one** owning client; unknown/unmapped tenants get `404`
with **no** upstream contact. Client mode adds a second layer: the owned-tenant
guard rejects non-owned `ns` before the engine is touched.

| Variable | Default | Purpose |
|---|---|---|
| `MODE` | `standalone` | `standalone` \| `client` \| `cluster` |
| `CLIENT_TENANTS` | _(empty)_ | Comma-separated owned tenants; **required** in `client` mode |
| `CLUSTER_CLIENTS` | _(empty)_ | Static map `tenant=http://host:port,...`; **required** in `cluster` mode |

Cluster mode serves `/healthz`, `/readyz`, and query routing only on
`LISTEN_ADDR`. It forwards the inbound `Authorization` header and preserves
the full path + query string via `httputil.ReverseProxy`. An inbound request
the client abandoned surfaces as **`499 client closed`** (not `502`); other
proxy failures remain `502 bad gateway`.

When **`AUTHZ_POLICY_FILE`** is set, RBAC is enforced on HTTP data and admin
routes in **all** modes (standalone, client, cluster coordinator, and client
leaves). See [RBAC](#rbac) below.

**Future / out of scope:** routing ingest, admin, `/stats`, `/ensure`, or
`/admin/queue` through the coordinator; scatter-gather across clients; dynamic
service discovery; per-client mTLS; health-aware routing and failover.

---

## RBAC

Self-contained guide for operators and integrators. RBAC is **optional** — set
`AUTHZ_POLICY_FILE` to enable; leave unset for legacy static-token auth.

### When RBAC is on

HTTP query, ingest, ensure, stats, and `/sql` routes require:

1. A verified **JWT** in `Authorization: Bearer <token>`.
2. A **binding** in the mounted policy file granting the requested **action** on
   the path **tenant** (`ns`).

Static `ADMIN_TOKEN` / `INGEST_TOKEN` gates are **not** used on those HTTP
routes when RBAC is enabled. `AUTH_MODE` still governs **Arrow Flight** independently.

### Identity (JWT / OIDC)

Configuration (all required when RBAC is on except JWKS source):

| Env | Purpose |
|---|---|
| `OIDC_ISSUER` | Expected JWT `iss`; used for OIDC discovery when JWKS file/URL unset. |
| `OIDC_AUDIENCE` | Comma-separated accepted `aud` values (bind k8s SA tokens to this audience). |
| `OIDC_JWKS_URL` | Optional static JWKS URL instead of discovery. |
| `OIDC_JWKS_FILE` | Optional mounted JWKS JSON (air-gapped / Vault-rendered). |

Verification behavior:

- Signature checked against JWKS (discovery, URL, or file).
- Validates `iss`, `aud`, `exp` / `nbf` / `iat`.
- **`alg=none` and algorithm-confusion (e.g. HMAC vs RSA) tokens are rejected.**
- Principal = non-empty JWT `sub` claim.
- Identity headers (`X-Tenant`, `X-User`, …) are **ignored** — only the JWT counts.

Missing or invalid JWT → **`401 unauthorized`**.

### Roles and HTTP actions

Three fixed roles; custom roles are not supported.

| Role | HTTP actions |
|---|---|
| `reader` | `query` — `GET /{ns}/query`, `POST /{ns}/sql` |
| `writer` | `ingest` — `POST /{ns}/ingest/{artifact}` |
| `admin` | `query`, `ingest`, `ensure`, `stats` — all of the above plus `POST /admin/tenants/{ns}/ensure` and `GET /stats` |

A principal with `reader` on tenant A cannot ingest, ensure, or read stats for A.
A `writer` cannot query. Only `admin` covers provisioning and billing stats.

### Policy file format

Deny-by-default YAML mounted at `AUTHZ_POLICY_FILE`:

```yaml
bindings:
  - subject: "system:serviceaccount:team-a:ingest"
    role: writer
    tenants: ["team-a"]
  - subject: "alice@corp.example"
    role: reader
    tenants: ["team-a", "team-b"]
  - subject: "platform-admin"
    role: admin
    tenants: ["*"]
```

- **`subject`** — must match JWT `sub` exactly.
- **`role`** — `reader`, `writer`, or `admin` only.
- **`tenants`** — list of namespace strings, or `["*"]` for all tenants (high blast radius).

Invalid policy at **startup** → process exit. Invalid policy on **reload** → keep
last-good policy and log (never fail-open).

**Hot reload:** poll file mtime every `AUTHZ_RELOAD_SECONDS` (default `15`).

### HTTP status semantics (anti-enumeration)

| Condition | Status | Body |
|---|---|---|
| Missing / invalid JWT | `401` | `unauthorized` |
| Authenticated, no binding for tenant | `404` | `unknown tenant` |
| Bound for tenant, role lacks action | `403` | `forbidden` |

Unauthorized tenants return the **same** `404` body as a malformed or unknown
tenant (`unknown tenant`) — byte-identical across handlers, cluster router, and
client guard. This blocks tenant enumeration (OWASP BOLA).

### `/stats` scoping

- `GET /stats?ns=X` — requires `stats` action on `X`; else `404` or `403` as above.
- `GET /stats` (no `ns`) — aggregates only tenants the principal may `stats` on;
  `*`-admin sees all; principals with no `stats` scope → `403`.

### `/admin/queue` scoping

`GET /admin/queue` reuses the `stats` action but reports **process-wide** limiter
state, not per-tenant data: it exposes no tenant names, query text, or row
counts. Grant it with the same care as any node-level operational metric.

- `GET /admin/queue` (no `ns`) — a principal with a `stats` binding on **any**
  tenant sees the node's caps, occupancy, and shed total; no `stats` scope → `403`.
- `GET /admin/queue?ns=X` — the route has no tenant dimension, but the shared
  stats wall still scopes on `X` before authorizing, so an `X` the principal may
  not `stats` on → `404` or `403` as above. `ns` can only narrow access here; it
  never changes the response body.

### Arrow Flight (fail-fast)

RBAC middleware covers **HTTP only**. Flight `DoPut` keeps operator `AUTH_MODE`
(`bearer`, `mtls`, `trusted-header`).

If `AUTHZ_POLICY_FILE` is set **and** `FLIGHT_ADDR` is set **and**
`AUTH_MODE=none`, startup **fails** with an explicit error. Operators must either:

- Configure non-`none` Flight auth, or
- Disable Flight (`FLIGHT_ADDR` unset).

HTTP ingest under RBAC always uses JWT regardless of `AUTH_MODE`.

### Cluster defense-in-depth

| Layer | Behavior |
|---|---|
| **Coordinator** (`MODE=cluster`) | Authenticate + authorize **before** reverse-proxy; denied tenants get `401`/`403`/`404` with **no upstream contact**; forwards original JWT. No engine, ingest, jobs, or `/sql` queue on the coordinator. |
| **Client** (`MODE=client`) | Re-verify JWT and re-authorize; **`OwnedTenantGuard`** returns `404` for tenants not in `CLIENT_TENANTS` before the engine runs. |

### Kubernetes integration

1. Mount policy YAML (ConfigMap or Vault Agent template) and set
   `AUTHZ_POLICY_FILE=/etc/prism/rbac/policy.yaml`.
2. Issue **projected ServiceAccount tokens** with `audience` matching
   `OIDC_AUDIENCE` (align with API server `--service-account-issuer`).
3. Set `OIDC_ISSUER` to the cluster issuer URL, or mount JWKS via
   `OIDC_JWKS_FILE` when discovery is unavailable.
4. Bind each workload's SA `sub` (`system:serviceaccount:ns:name`) in the policy.

Example pod env fragment:

```yaml
env:
  - name: AUTHZ_POLICY_FILE
    value: /etc/prism/rbac/policy.yaml
  - name: OIDC_ISSUER
    value: https://kubernetes.default.svc.cluster.local
  - name: OIDC_AUDIENCE
    value: prism-store
volumeMounts:
  - name: rbac-policy
    mountPath: /etc/prism/rbac
    readOnly: true
```

### Vault / secrets integration

1. **Policy file** — Vault Agent (or CSI provider) renders `policy.yaml` into a
   shared volume; point `AUTHZ_POLICY_FILE` at the rendered path.
2. **JWKS** — render static JWKS to a file (`OIDC_JWKS_FILE`) or expose a
   Vault OIDC/JWT auth JWKS URL (`OIDC_JWKS_URL`).
3. **Client tokens** — workloads obtain short-lived JWTs from Vault (or k8s SA
   tokens) with `aud` matching `OIDC_AUDIENCE`; rotate by updating bindings or
   token TTL, not store restarts.
4. On policy rotation, rely on hot reload; on JWKS rotation, update the mounted
   file or URL — verifier picks up keys on next validation.

---

## Ingest (`internal/store/ingest`)

Write entry point for contract-v1 windows (Parquet or DuckDB). Two transports
share one validation chain and land via `engine.Ingest` / `engine.IngestDuckDB`.

### HTTP

`POST <ROUTE_PREFIX>/{tenant}/ingest/{artifact}` — raw window body.

| Content-Type | Body |
|---|---|
| `application/vnd.duckdb` | Checkpointed `.duckdb` (table `data`) |
| `application/octet-stream` or empty | Magic sniff: DuckDB (`DUCK` at offset 8) or Parquet (`PAR1`) |

Empty body → `204` no-op. An unreadable / incompatible DuckDB storage version
returns **`400`** with an actionable error (not `500`). Per-window success lines
(HTTP and Flight) log at **Debug**; startup/shutdown/config stay at Info.

**Logs artifacts** (`logs-raw`/`logs-template`/`logs-summary`, opt-in via
`ALLOWED_ARTIFACTS`) skip the metrics hot catalog: each window is landed as an
immutable file under `<tenant>/logs/<artifact>/` (`.parquet` or `.duckdb` by
magic) and read back through the `logs` relation on `/sql`. Metrics ingest
inserts into `hot_current`. Both HTTP and Flight ingest land logs the same way.

**Alert-events artifact** (`alert-events`, opt-in via `ALLOWED_ARTIFACTS`) is a
separate file-backed plane: each window lands under
`<tenant>/alerts/alert-events/` as immutable parquet (not under `logs/`, not
the metrics hot catalog). `/sql` exposes relation `alert_events` with columns
`ts`, `fingerprint`, `alertname`, `severity`, `status`, `summary`,
`description`, `recommendation`, `starts_at`, `ends_at`, `labels`. Zero files
yield a typed empty stub (HTTP 200, zero rows). `QUERY_HOT_ONLY` does not
hide this relation. `status` is `firing` or `resolved`; `ends_at` is null
while firing. prism-alert POSTs one row per pending→firing and firing→resolved
transition (see [`ALERTING.md`](ALERTING.md)).

After land, `HOT_SEGMENT_FORMAT` governs the metrics hot export. Merge dest for
DuckDB sources follows payload magic (`.duckdb`); parquet sources honor
`MERGE_SEGMENT_FORMAT`.

### Arrow Flight

When `FLIGHT_ADDR` is set, a Flight server accepts `DoPut` streams.

- **Arrow IPC** (default): record batches are encoded to Parquet and ingested
  like HTTP Parquet. Descriptor path `[tenant, artifact, startUnixNano, endUnixNano]`.
- **DuckDB**: when app metadata or a path segment carries `format=duckdb`, the
  payload is treated as raw `.duckdb` file bytes and landed via
  `IngestDuckDB` / log land (same as HTTP duckdb).

Flight is **not** covered by JWT/RBAC. When RBAC is enabled (`AUTHZ_POLICY_FILE`
set) and Flight is enabled, startup fails if `AUTH_MODE=none` — configure
`bearer`, `mtls`, or `trusted-header` for Flight, or disable `FLIGHT_ADDR`.
HTTP ingest under RBAC uses JWT; Flight keeps the operator `AUTH_MODE` unchanged.

### Validation chain (order → status)

1. Auth (see below) → `401` / tenant mismatch → `403`
2. Unknown/malformed tenant → `404 unknown tenant`
3. Unknown/malformed artifact → `404 unknown artifact type`
4. HTTP body over `MAX_BODY_BYTES` → `413 window too large`
5. Per-tenant **metrics** writer caps (opt-in, `0` = off). Logs and `alert-events` are never gated by these. `MAX_SERIES_PER_TENANT` is a cached `COUNT DISTINCT` of hot series plus a DuckDB `EXCEPT` of the incoming window; the Go heap does not retain the series key set. New series over the cap are dropped from the window (a window of only overflowing new series is `429`). HTTP ingest spills the body to a temp file (already capped by `MAX_BODY_BYTES`) instead of `ReadAll` when any cap is set; both caps `0` skip this work. `MAX_INGEST_BYTES_PER_TENANT_PER_MIN` is a token bucket that refills every minute (`MAX_INGEST_BYTES_PER_TENANT` is a legacy alias). Over bytes budget → `429`. `prism_store_ingest_dropped_total{reason="series"|"bytes"}` + warn log `ingest dropped over tenant limit`.
6. Client closed mid-body (`unexpected EOF` / canceled) → `499 client closed`
   (nginx-style; not a server fault — agents must not retry-storm on it)
7. Success → `204 No Content` (rows in `hot_current`, log window landed, or alert-events window landed)

`logs/.meta_generation` bump is concurrency-safe (unique tmp + per-tenant
mutex) so parallel land/merge/retention cannot 500 on rename ENOENT.

True internal land failures (disk, catalog) still return `500 ingest failed`.

### Auth modes (`AUTH_MODE`)

Unset `AUTH_MODE` fails process start (the compiled default is `none`, which is
only allowed when `AUTH_MODE=none` is set explicitly — tests, compose, secret-less
helm — or `PRISM_DEV_PROFILE` is `dev`/`test`/`local`). Helm emits `bearer` when
`secrets.existingSecret` is set.

| Mode | Check | Tenant match |
|---|---|---|
| `none` | open | path tenant authoritative |
| `bearer` | `Authorization: Bearer <INGEST_TOKEN>` | path authoritative |
| `mtls` | verified TLS client cert | cert CN == path tenant |
| `trusted-header` | `X-Tenant` header | header == path tenant |

Flight bearer auth mirrors HTTP via gRPC metadata `authorization`.

---

## Configuration (environment)

All `prism-store` environment variables are documented in
[`CONFIG.md`](CONFIG.md) §14 (authoritative table). Memory model and sizing:
[`MEMORY.md`](MEMORY.md).

Notable groups:

- **Listen / routing:** `LISTEN_ADDR`, `ADMIN_LISTEN_ADDR`, `ROUTE_PREFIX`, `MODE`, `CLIENT_TENANTS`, `CLUSTER_CLIENTS`
- **Ingest / Flight:** `DATA_DIR`, `ALLOWED_ARTIFACTS`, `MAX_BODY_BYTES`, `FLIGHT_ADDR`, `AUTH_MODE`, `INGEST_TOKEN`
- **Hot / lifecycle:** `HOT_WINDOW_*`, tickers, `SEGMENTS_PER_TIER`, `MAX_SEGMENT_BYTES`, `RETENTION_*`, `ROLLUP_STEPS`, `MATERIALIZATIONS_FILE`, `MAX_TIER`, `RUN_JOBS`
- **Query / SQL:** `QUERY_HOT_ONLY`, `SQL_API_*`, `SQL_API_QUEUE_*`, `E2E_EXPOSE_QUERY_SQL`
- **DuckDB governance:** `DUCKDB_THREADS`, `DUCKDB_MEMORY_LIMIT`, `PRISM_EPHEMERAL_DUCKDB_MEMORY`, `MAX_OPEN_TENANTS`
- **RBAC:** `AUTHZ_POLICY_FILE`, `OIDC_*`, `AUTHZ_RELOAD_SECONDS`
- **Legacy admin token:** `ADMIN_TOKEN` (RBAC off only)
- **Observability:** `METRICS_ENABLED`, `METRICS_PATH`, `METRICS_PER_TENANT`, `MEMORY_OBSERVE`, `PRISM_PPROF_ENABLED`, `PRISM_PPROF_ADDR`

---

## Observability — Prometheus metrics

`GET /metrics` serves Prometheus text exposition from a registry private to the
process. It is mounted next to `/healthz` on **every** HTTP plane — public,
admin, and the `MODE=cluster` coordinator — so a scraper needs no second port.
Disable with `METRICS_ENABLED=false` (the path then returns `404`); relocate
with `METRICS_PATH`.

**The endpoint is unauthenticated.** That is the standard scrape contract and
deliberate: a `NetworkPolicy` is the gate, not a bearer token. The endpoint
exposes counts, latencies, and caps — never tenant data, query text, or rows.
On the shared listener, anyone allowed to reach the public port can read it.

### What is exported

Runtime and process series come from the standard collectors (`go_*`,
`process_*`, including `process_resident_memory_bytes` and
`process_open_fds`). On top of those, grouped the USE way:

| Metric | Type | Labels | Reads as |
|---|---|---|---|
| `prism_store_http_requests_total` | counter | `route`, `method`, `code` | Request rate and error rate per surface |
| `prism_store_http_request_duration_seconds` | histogram | `route` | Latency per surface |
| `prism_store_queries_total` | counter | `tenant`, `route` | Read load per tenant; ALL is `sum without (tenant)` |
| `prism_store_query_errors_total` | counter | `tenant`, `route`, `code_class` | Errors per tenant, bucketed `4xx` / `5xx` |
| `prism_store_query_requests_total` | counter | `api`, `code`, `tenant?` | Query-plane RED rate/errors; `api` ∈ `promql` \| `loki` \| `sql` |
| `prism_store_query_duration_seconds` | histogram | `api`, `tenant?` | Query-plane end-to-end latency (includes queue wait) |
| `prism_store_query_inflight` | gauge | `api` | Query-plane requests inside the handler (includes queued waits) |
| `prism_store_queue_enabled` | gauge | — | Whether heavy reads are gated at all |
| `prism_store_queue_in_flight` | gauge | — | **Utilization** against `max_in_flight` |
| `prism_store_queue_waiting` | gauge | — | **Saturation**: reads parked for a slot |
| `prism_store_queue_max_in_flight` | gauge | — | Configured execution ceiling |
| `prism_store_queue_max_queue` | gauge | — | Configured wait-queue ceiling |
| `prism_store_queue_wait_timeout_seconds` | gauge | — | Configured wait budget |
| `prism_store_queue_rejected_total` | counter | `reason` | **Errors**: `queue_full`, `wait_timeout`, `client_canceled` |
| `prism_store_queue_wait_seconds` | histogram | — | How long admitted reads queued |
| `prism_store_engine_open_tenants` | gauge | — | Resident tenant databases |
| `prism_store_engine_max_open_tenants` | gauge | — | `MAX_OPEN_TENANTS` ceiling |
| `prism_store_engine_tenant_evictions_total` | counter | — | LRU thrash (shutdown closes excluded) |
| `prism_store_lifecycle_ticks_total` | counter | `job` | Maintenance passes run |
| `prism_store_lifecycle_tick_errors_total` | counter | `job` | Failing maintenance |
| `prism_store_lifecycle_tick_duration_seconds` | histogram | `job` | Pass cost |
| `prism_store_lifecycle_last_success_timestamp_seconds` | gauge | `job` | Alert on age: a stalled job stops advancing |
| `prism_store_tier_segment_files` | gauge | `tenant` | Compaction backlog |
| `prism_store_log_landing_files` | gauge | `tenant`, `artifact` | Landing depth vs the cap |
| `prism_store_log_landing_files_limit` | gauge | — | `MAX_LOG_FILES` (`0` = off) |
| `prism_store_compaction_cpu_seconds_total` | counter | `tenant` | Compaction cost per tenant |
| `prism_store_catalog_lookup_total` | counter | `plane`, `result` | Merge-scan catalog lookups; `plane` ∈ `metrics` \| `logs`, `result` ∈ `hit` \| `miss` |
| `prism_store_catalog_rebuild_total` | counter | `plane`, `reason` | Full catalog rebuilds; production `reason` is `corrupt` |
| `prism_store_memory_observe` | gauge | — | **Opt-in** (`MEMORY_OBSERVE=true`): 1 while extra memory series are registered |
| `prism_store_cgroup_memory_bytes` | gauge | `kind` ∈ `current`,`peak`,`max` | cgroup v2 (kind omitted if the file is missing) |
| `prism_store_gomemlimit_bytes` | gauge | — | Parsed `GOMEMLIMIT` (`0` if unset) |
| `prism_store_duckdb_memory_limit_bytes` | gauge | — | Parsed `DUCKDB_MEMORY_LIMIT` (`0` if unset) |
| `prism_store_duckdb_open` | gauge | `role` | Live DuckDB instances (`engine`,`merge`,`rollup`,`materialize`,`sql`,`promql`,`loki`,`bounds`,`stat`) |
| `prism_store_duckdb_opens_total` | counter | `role` | DuckDB instances opened (`stat` is merge-scan bounds) |
| `prism_store_job_rss_bytes` | gauge | `job`,`phase` ∈ `start`,`end` | RSS at the last lifecycle pass boundary |
| `prism_store_job_cgroup_current_bytes` | gauge | `job`,`phase` | cgroup `memory.current` at the last pass boundary (omitted without cgroup) |
| `prism_store_job_heap_alloc_bytes` | gauge | `job`,`phase` | `HeapAlloc` at the last pass boundary |

`job` is one of `hot_snapshot`, `flush`, `merge`, `retention`.

The memory-observe families (`prism_store_memory_observe` and the cgroup /
DuckDB-open / job RSS-heap gauges) are **absent** unless `MEMORY_OBSERVE=true`
and metrics are enabled. They do not duplicate `go_*` or `process_*`. A job
that finishes while observe is on also emits one slog line
`msg="memory observe job"` with `job`, `duration_ms`, `rss_bytes`,
`heap_alloc_bytes`, and `cgroup_current_bytes` when cgroup is available.

**A scrape never touches the data directory.** File gauges are refreshed from
scans the lifecycle ticks already performed for their own work, so scrape cost
is independent of how many segments exist. A store with `RUN_JOBS=false`
therefore reports no file gauges — it runs no ticks. When `MEMORY_OBSERVE=true`,
a scrape additionally reads the process cgroup memory files (small, not tenant
data).

### Cardinality

Two rules keep the series count bounded:

- **Route labels are a closed set** chosen by the wiring (`healthz`, `readyz`,
  `metrics`, `ingest`, `query`, `sql`, `promql`, `loki`, `stats`,
  `admin_queue`, `admin_ensure`, `admin_compact`) and are **never** derived from a request path.
  A tenant id can never appear in a route label. Query-plane RED uses a separate
  closed `api` label (`promql` \| `loki` \| `sql`) with the same rule.
- **Tenant labels are opt-in and capped.** `METRICS_PER_TENANT=true` (set this
  to enable; default is `false`) adds `tenant` to the query, error, file, and
  query-plane RED request/duration families (`query_inflight` stays `api`-only).
  The store admits at most **256** distinct tenant label values; every namespace
  past that folds into `tenant="__over_limit__"`, a value no real namespace can
  take. With the default `METRICS_PER_TENANT=false`, the older per-tenant USE
  families are absent and query RED series remain but **drop** the `tenant`
  label (they do not emit an empty one).

Series budget with per-tenant on: roughly `T × (routes + code classes +
artifacts + query APIs + 2)` where `T` is the active tenant count capped at 256 — on the
order of a few thousand series for a busy multi-tenant writer. Leave
`METRICS_PER_TENANT=false` on a store with many short-lived namespaces; the
route-level HTTP, query RED (without tenant), queue, engine, and lifecycle-job
series stay on. Enable with `METRICS_PER_TENANT=true` or chart
`metrics.perTenant: "true"`.

### Scraping in Kubernetes

The chart ships the exporter on by default and an optional ServiceMonitor:

```yaml
metrics:
  serviceMonitor:
    enabled: true
    interval: 30s
```

It targets the existing `http` service port and overrides only the path, since
metrics share the public listener. `networkPolicy.enabled` defaults **on**;
widen the ingest selector to admit the monitoring namespace — otherwise the
policy blocks the scrape along with everything else on that port. Set
`networkPolicy.enabled=false` only for clusters without NetworkPolicy support.

---

## Storage engine (`internal/store/engine`)

Per-tenant embedded DuckDB at `<DATA_DIR>/<tenant>/engine.duckdb`. The engine owns the hot ingest path, hot→L0 flush, near-real-time hot snapshots, a bounded tenant LRU, and a one-time legacy `metrics-raw` importer. Background compaction, rollups, retention, and tickers are described below.

### On-disk layout (per tenant)

All paths are relative to `DATA_DIR` (default `/data`):

```
DATA_DIR/
  <tenant>/
    engine.duckdb          # embedded DuckDB catalog (hot + view definitions)
    hot/                   # current hot-window Parquet snapshot
    tiers/
      _manifest.json       # metrics open-set catalog (per-file min/max ts, bytes, mtime_ns)
      .meta_generation     # bump stamp so planners rescan after flush/merge
      L0/ … L7/            # immutable merged segments, coarsest at L7
    rollups/
      1m/  5m/  1h/        # time-bucket aggregate Parquet (labels dropped)
    materializations/
      <name>/              # merge-time named SQL parquet (Grafana `/sql` `mat_<name>`)
    .metering.json         # on-disk usage / compaction metering (operator-facing)
```

When `COLD_DATA_DIR` is set, compacted metrics and logs land there after their max
timestamp is older than `COLD_AFTER` (default 12h). Aged L0 is force-packed
same-type when a pack exists, then leftover L0 parquet is still eligible.
**Undersized** L0 `.duckdb` stays on `DATA_DIR` so merge can compact it to L1.
**Oversized** L0 `.duckdb` (`Bytes >= MAX_SEGMENT_BYTES`) converts to cold parquet
when Eligible — merge never packs a sealed file. **Hot stays DuckDB when
configured; cold is always parquet.** Promote byte-copies `.parquet` sources
(SHA-256 + `PAR1`). Compacted DuckDB sources that leave hot are converted on the
cold filesystem (`COPY … FORMAT parquet` into `*.promote.tmp`, then rename) —
they are not byte-copied onto HDD. `hot/`, rollups, materializations, and
`_manifest.json` stay on `DATA_DIR`. Query, PromQL, Loki, and `/sql` union both
roots (ATTACH duckdb + `read_parquet`; no Grafana glob change). Merge still writes
new L1+ onto `DATA_DIR`, then the promote pass places them. Empty `COLD_DATA_DIR`
is a no-op.

Recommended writer env (binary defaults remain parquet for back-compat):

```
HOT_SEGMENT_FORMAT=duckdb
MERGE_SEGMENT_FORMAT=duckdb
COLD_DATA_DIR=/path/to/hdd
```

Each new L0 flush is one hot-window of rows (default 10 minutes), catalogued with
`min_ts_ns` / `max_ts_ns`. Existing large files stay until merge; planners skip
any file whose `[min_ts, max_ts]` misses the query range. Grafana PromQL and
`/sql` always execute on this process (shared read-only replica or standalone) —
tenant `prism-cache` does not serve Grafana.

Each tenant namespace must satisfy the validators in `internal/store/tenant`
(`^[a-z0-9][a-z0-9._-]{0,62}$`). Artifact types follow the output-contract
taxonomy (`metrics-raw` first).

### Hot catalog

Two tables, created idempotently on first open:

- `hot_current` — rows currently accepting ingest
- `hot_prev` — rolled window awaiting L0 export

Schema: `("__name__" VARCHAR, labels VARCHAR, value DOUBLE, timestamp_ms BIGINT, ts TIMESTAMP)`.

**Ingest** streams a contract-v1 parquet window into `hot_current`. Empty bodies are a no-op `(0, nil)`. Non-empty inserts use `ts = clock().UTC()` (ingest time, bound as a SQL parameter — not `timestamp_ms`). The first insert into an empty schedule sets flush at `now + HotWindow` (default 10 minutes). If that in-memory deadline is missing (process restart, or a tenant that was never ingested in this process), it is reconstructed as `min(hot_current.ts) + HotWindow`. An empty or missing table does not arm. Later ingest does not move an already-armed deadline. Expired hot rows are dropped by the retention tick even if this window never elapsed.

### Hot → L0 flush

`FlushDue` walks on-disk tenant directories that contain `engine.duckdb`, reconstructs a missing deadline from hot rows, then flushes tenants whose `clock ≥ scheduled` (ingest past the deadline does the same opportunistically):

1. Exclusive lock: `DROP hot_prev` → `RENAME hot_current → hot_prev` → recreate empty `hot_current`
2. If `hot_prev` is empty: drop it and clear the schedule (no L0 file)
3. Else: unlocked `COPY` of `hot_prev` to `tiers/L0/<unixNano>.*` on the snapshot handle (ingest and query connections stay free), then exclusive `DROP hot_prev`, then catalog sync. Query retries catalog/transaction conflicts from the rename.

Multiple ingests within one hot window accumulate in `hot_current` and produce a **single** L0 segment on flush.

### Hot snapshot

`ExportHotSnapshots` atomically writes `<tenant>/hot/current.parquet` (default) or
`<tenant>/hot/current.duckdb` when `HOT_SEGMENT_FORMAT=duckdb`, from
`hot_current ORDER BY ts` (temp + rename / ATTACH+CHECKPOINT). DuckDB exports are
self-contained (no required sibling `.wal`). The alternate hot filename is removed
on successful export so a format flip does not double-count. Live tenant
`engine.duckdb` is unchanged. Reads see in-flight rows; a background ticker
exports every `HOT_SNAPSHOT_SECONDS` (default 15s). Retention unlinks the
published snapshot when no hot rows remain, or rewrites it from `hot_current`
when expired rows were dropped and some rows stay. Crash temps and query pins
under `hot/` are scratch: the retention tick (and boot when jobs run) deletes
them after a short grace; in-flight files younger than that grace stay.

A **writer** (`RUN_JOBS=true`) PromQL and structured `GET /query` SELECT live
`hot_current` / `hot_prev` union overlapping `tiers/L*` on a dedicated query
handle (same Connector as ingest, `MaxOpenConns=1`). They never call
`ExportHotSnapshot` / `ExportHotSnapshotIfStale` and never union `hot/current.*`
with live tables (that would double-count). Writer `/sql` prefers a `:memory:`
sandbox that ATTACHes `engine.duckdb` READ_ONLY; if that attach fails it runs
SELECT-only SQL on the query handle. `/sql` cannot mutate `hot_current` /
`hot_prev`.

A **replica** (`RUN_JOBS=false`) PromQL/`/sql`/`GET /query` stay on the ticker
snapshot file sandbox (pin `hot/current.*` + overlapping L*) and never open
`engine.duckdb`. The sandbox pins `hot/current.parquet` and `hot/current.duckdb`
to a unique sibling (`hot/.read-*`) for the request lifetime (hardlink; copy if
the pin directory is a different filesystem). A read-only replica mount cannot
create a sibling under `hot/`, so the pin is copied into a private temporary
directory that the sandbox also allows. Replica freshness lags live ingest by
up to `HOT_SNAPSHOT_SECONDS`.

A Grafana plugin that `read_parquet`s the published `current.parquet` path
can still race with export; that glob path is unsupported. Metrics dashboards
use PromQL (writer: live tables; replica: sandbox pin).

Exports for one tenant are serialized. Overlapping callers share one in-flight
COPY (`ATTACH` of the same file/alias twice on a connection is a DuckDB error).
The snapshot ticker always rewrites `hot/current.*`. A read-only replica never
exports.

Metrics flush→L0 and parquet-source tier merges emit `.parquet` or `.duckdb`
according to `MERGE_SEGMENT_FORMAT` (default `parquet`). DuckDB-source packs stay
`.duckdb`. Query sandboxes ATTACH files whose payload is DuckDB (including a
`.parquet` name) and keep `read_parquet` for Parquet magic; mixed trees are
unioned. ATTACH/read failure skips that file. Tenant isolation
(`allowed_directories`, sandbox lock) is unchanged.

#### DuckDB storage upgrade procedure

Before upgrading the store’s bundled DuckDB major/storage version, convert every
on-disk `.duckdb` hot/tier segment to Parquet so older storage files are not
opened by a newer engine that cannot read them:

1. Set `HOT_SEGMENT_FORMAT=parquet` and `MERGE_SEGMENT_FORMAT=parquet` (or stop
   writers).
2. Run `prism-store convert-duckdb-to-parquet --data-dir <DATA_DIR> [--tenant <ns>]`
   (omit `--tenant` to convert all tenants).
3. Upgrade the store image / go-duckdb pin.
4. Optionally re-enable `duckdb` formats after the upgrade.

The convert command rewrites each `.duckdb` to a sibling `.parquet` and removes
the source (and any leftover `.wal`).

### Legacy `metrics-raw` import

On first tenant open (once per tenant, gated by `.legacy-import-done`):

- Scan `<tenant>/metrics-raw/*.parquet` (skip `_seed.parquet` and dotfiles)
- Copy each file to `tiers/L0/legacy-<nanos>.parquet` with `ts` parsed from the `metrics-raw-<nanos>-` filename prefix
- Skip targets that already exist; write the marker even when the directory is absent

### Tenant LRU

Open DuckDB handles are cached in a bounded LRU sized by `MAX_OPEN_TENANTS`
(default `32`). Eviction closes the oldest connection. A single mutex guards the
LRU and the per-tenant `flushAt` schedule map. `Close()` evicts all handles.
Each open tenant engine uses `SetMaxOpenConns(1)`.

### On-disk permissions

Directories `0750`, files `0640`.

---

## Lifecycle (`internal/store/lifecycle`, `merge`, `rollup`, `stats`)

Background work runs in one goroutine with four independent tickers started from `cmd/prism-store serve` and stopped on shutdown. Tick errors are logged (`slog`) and never fatal. Within each tick, **per-tenant** (and for rollups, **per-file**) failures are logged and skipped so one noisy tenant cannot starve flush, merge, retention, or hot snapshots for others; only catastrophic data-dir listing failures abort the tick.

| Ticker | Default | Action |
|---|---|---|
| Hot snapshot | 15s | `ExportHotSnapshots` |
| Flush | 30s | `FlushDue` (hot→L0) |
| Merge | 60s | One bounded merge per tenant (lowest tier first) |
| Retention | 1h | Delete expired tier segments, rollups, log windows, published hot snapshots, and engine hot rows |

### Tiered compaction (`internal/store/merge`)

Lucene **TieredMergePolicy** analogue over immutable Parquet tiers. Merge DuckDB
connections honor `DUCKDB_THREADS` and `DUCKDB_MEMORY_LIMIT` from the store config.

Each merge tick **readdirs** hot and cold tier directories, then looks up each
live file in `_manifest.json` by relative path + size + `mtime_ns`. A hit builds
the planner segment from stored min/max/bytes (no DuckDB). A miss stats that
file once and upserts. Compact, flush, and promote persist dest upserts and
source drops incrementally. A **full rebuild** (`RebuildManifestRoots`) runs
only when the JSON file exists and `json.Unmarshal` fails: the process logs
`ERROR` `metrics catalog full rebuild` / `logs catalog full rebuild` with
`reason=corrupt` and increments `prism_store_catalog_rebuild_total`. A missing
manifest is an empty catalog filled by misses, not a rebuild. Cold L0 files are
catalogued. Planner policy is unchanged: unsealed cold files remain merge
candidates; `Bytes >= MaxSegmentBytes` still skips.

- **Seal:** segments with `Bytes ≥ MAX_SEGMENT_BYTES` (default 2 GiB) are never merge inputs (metrics tiers **and** logs landing / log tiers).
- **Trigger:** when a tier (or logs landing) has ≥ `SEGMENTS_PER_TIER` (default 6) **unsealed** live segments, compaction may start. `SEGMENTS_PER_TIER` is the trigger only — not the pack size. Logs landing has a second, age-based trigger (`LOGS_REFRESH_INTERVAL`, below).
- **Pack:** once triggered, the planner packs as many time-ordered unsealed candidates as fit under `MAX_SEGMENT_BYTES` (capped by a derived `MaxMergeAtOnce` ≈ `MAX_SEGMENT_BYTES / floor`, never below `SEGMENTS_PER_TIER`), then shrinks the set down to 1 if needed so summed bytes ≤ `MAX_SEGMENT_BYTES`. Metrics tiers group by size level (floor-rounded log scale) and require a time-adjacent contiguous run (gap ≤ one segment span). Logs landing uses the same seal exclusion and fill-toward-max / shrink-to-fit rule without size-level grouping; when the shared floor is larger than 1 MiB, log pack width re-derives from 1 MiB and caps at 64 files.
- **One action per tick (metrics):** no cascade — at most one merge per tenant per merge tick, lowest tier first. After purging expired `.compacted` holds, the tick picks **one** of: an admin-enqueued compact, else Lucene `FindMerges` (young files, size-level + time-adjacency), else built-in **age catch-up** (default on), else the first named `COMPACT_FILE` policy whose `every` has elapsed.
- **Age catch-up:** when Lucene returns nothing, fully-aged unsealed files (`max_ts ≤ now − 15m`) pack without adjacency, up to 32 sources or 256 MiB (including a large file that still fits). A file that does not fit the remaining `maxBytes` budget is skipped so later eligible files can still pack. Disable with `COMPACT_AGE_CATCHUP=false`. Destination is `L{n+1}` on `DATA_DIR` (hot); catch-up never writes into `COLD_DATA_DIR`.
- **Named window policies (`COMPACT_FILE`):** YAML `compact.policies[]` with `olderThan` / `newerThan` / optional UTC `bucket: day|hour|none`, `maxSources`, `maxBytes`, and `every`. Empty path = no named policies. Invalid names, duplicate names, or missing caps fail start. `POST /admin/tenants/{ns}/compact` dry-runs a plan (`dryRun: true` → 200) or enqueues for the next tick (202). `RUN_JOBS=false` is 204. RBAC action is `ensure`.

```yaml
compact:
  policies:
    - name: recent
      tier: 0
      olderThan: 15m
      newerThan: 1h
      maxSources: 32
      maxBytes: 256Mi
      every: 45m
      bucket: none
    - name: daily
      tier: 0
      bucket: day
      olderThan: 1d
      newerThan: 3d
      maxSources: 64
      maxBytes: 512Mi
      every: 1h
```

- **Logs:** one tick may run up to `LOGS_REFRESH_MAX_ACTIONS` landing→L0 refreshes per artifact plus one cold-tier pack (time-ordered fill toward `MAX_SEGMENT_BYTES`, no Lucene adjacency — L0 files from merge ticks are often minutes apart). When the action budget is at least two and the live landing set is larger than one pack, the first refresh is newest-first so last-hour queries become searchable before the rest of the backlog drains oldest-first. Landing pack width re-derives from a 1 MiB floor (capped at 64 files) when the shared planner floor is larger than 1 MiB, so tiny landings fill toward the seal budget instead of packing only a handful of files. Files smaller than 8 bytes or with unknown payload magic are skipped on scan, query, and promote (crash leftovers). DuckDB magic at a `.parquet` name is opened by ATTACH; ATTACH failure skips that file only. The writer rename pass matches live log extensions to payload magic and clears format-mismatch skip sidecars. Refreshes are planned before the cold pack, so searchable lag stays bounded while tier catch-up still progresses.
- **Promotion:** merged output lands in `L{dest}` with rows ordered by `ts`; source files are released only after the output is atomically renamed.
- **Metrics rewrite:** parquet sources with identical footers are concatenated (one row group at a time, `MinTs` order). Unreadable footers are skipped when grouping; if no group of two or more readable same-schema files remains, merge returns without COPY and those files stay live. Dest extension follows source payload: DuckDB sources write `.duckdb` even when `MERGE_SEGMENT_FORMAT=parquet`. Parquet sources honor `MERGE_SEGMENT_FORMAT` (concat when dest is parquet; COPY when dest is duckdb). DuckDB `COPY (… ORDER BY ts)` runs after a homogeneous parquet pack is selected and concat fails (I/O, schema drift mid-file, or a test-forced failure), or for DuckDB-source packs. Schema mismatches split the pack: the first homogeneous group of two or more files is rewritten; a leftover singleton stays live. After five failed rewrites a `<segment>.merge-skip` sidecar keeps the file out of `ScanTier` / merge planning while queries still read it.
- **Logs rewrite:** same-type packs only. Dest extension follows source payload magic (DuckDB sources stay `.duckdb` even when `MERGE_SEGMENT_FORMAT=parquet`). Mixed parquet+duckdb lists error. Parquet-only packs are k-way merged by `__prism_ts_ns`, then event `ts` when that column exists, then source index (stamped from the source window when `__prism_ts_ns` is missing). Missing columns are null-filled. DuckDB `UNION ALL BY NAME` + `ORDER BY __prism_ts_ns` is the fallback for parquet-only packs when k-way fails, and the path for DuckDB-source packs. Same five-attempt skip sidecar.
- **Delete grace:** releasing a source does not unlink it. For `LOGS_DELETE_GRACE_SECONDS` (default 120, `0` = unlink at once) its bytes stay at the exact path they were found at, marked by a `<segment>.compacted` sidecar holding the delete deadline; the merge tick unlinks segment and marker once that deadline passes. The window exists for readers that resolve a path and open it later — a Grafana `read_parquet('…/tiers/**/*.parquet')` glob is bound before execution and DuckDB cannot skip a file that vanished, so it fails the whole panel. A held segment is not live: log landing/tier scans, metrics tier scans, the manifest, the logs catalog, and the metrics view all skip it, so it is never a merge input twice and prism's own queries never double-count its rows. A client reading the tree by glob has no such marker to consult and can see those rows twice until the purge, which is the accepted cost of the window.

  Two properties do the work, and neither makes the unlink invisible. First, a path stays valid for at least the whole window after it stops being live, so a reader that resolved it while it was live has that long to open it — which is what a long scan over a wide glob needs. Second, the purge is one batched pass per tenant at the top of the merge tick rather than one unlink per completed merge, so a tick exposes a single brief instant at which a file leaves the tree instead of one per merge action. A reader that binds during that instant can still lose the race; the durable fix for a client that cannot skip a missing file is to read the manifest instead of globbing.

Path helpers live in `internal/store/layout` (`TierDir`, `RollupDir`, `ToSlash`).

### Rollups (`internal/store/rollup`)

After a merge promotes to **L1 or above**, the store materializes downsampled
Parquet under `rollups/{step}/` for each step in `ROLLUP_STEPS` (default
`1m,5m,1h`). Schema: `bucket`, `"__name__"`, `avg`, `min`, `max`, `count`, `sum`
from `time_bucket(step, ts)` grouped by bucket and name. L0 merges do not build
rollups (avoids rework on volatile data). Rollup DuckDB workers apply the same
`DUCKDB_THREADS` / `DUCKDB_MEMORY_LIMIT` as the engine and merges.

**PromQL home panels must not assume these files.** PromQL and `/sql` do not
read `ROLLUP_STEPS` output (labels are dropped). Dashboard-shaped precomputes
belong in merge-time materializations below.

### Merge-time materializations (`internal/store/materialize`)

When a merge dest is durable, or when flush writes an L0 segment, the writer
optionally runs named read-only DuckDB SQL against `merge_output` (the dest)
and `merge_input` (UNION ALL BY NAME of sources; empty on flush) and writes:

```
<DATA_DIR>/<tenant>/materializations/<name>/<ts>-<id>.parquet
```

Those views bind by payload magic: DuckDB dests and sources are
`ATTACH … (READ_ONLY)` then scanned from the plane table (`logs` under log
`/tiers/`, `metrics` on the metrics plane); Parquet files use `read_parquet`.
Unusable dests fail the bind without opening as parquet.

The basename matches the dest segment so a later merge that retires that dest
also marks the matching materialization `.compacted` (same sidecar rule as
tiers). The dest file is written first; sources are compacted only after that
rename, so a failed COPY does not retire live billing rows. Flush L0 uses
empty sources (no compact). `POST /{ns}/sql` binds `mat_<name>` from the live
(non-compacted) files only — never from `tiers/` or `hot/` or `engine.duckdb`.
Empty `MATERIALIZATIONS_FILE` (or unset) is a no-op: merge output is
byte-identical to a store without this feature. The extra DuckDB instance takes
the same ephemeral slot as merge/rollup/`/sql`.

Config is a YAML file, not an env blob:

```yaml
materializations:
  - name: last_events          # ^[a-z][a-z0-9_]{0,63}$
    sql: |
      SELECT 1 AS x FROM merge_output
    on: metrics                # metrics | logs; default metrics
    format: parquet            # parquet | duckdb; default parquet
    minTier: 0                 # skip dest tier < N; default 0 (includes L0)
```

Point at it with `MATERIALIZATIONS_FILE`. Invalid name / non-SELECT SQL fails
process start. A runtime SQL error logs and skips that name; merge, flush, and
`ROLLUP_STEPS` still succeed. `RUN_JOBS=false` never writes these files (query
replicas still serve existing ones via `mat_<name>`). `minTier: 0` (default)
runs on flush L0 and later re-merges.

`QUERY_HOT_ONLY` does not hide `mat_*` — they are their own open set, not a
hot-window substitute. Grafana should query `SELECT … FROM mat_<name>`; PromQL
does not read arbitrary-schema materializations in v1.

### Retention

The retention tick deletes data whose timestamp is **strictly before**
`now − RETENTION_DAYS` (default 15 days kept; a value equal to the cutoff is
kept). That window covers metrics tier segments (`MaxTs`), rollup files (max
`bucket`), log window age, published hot snapshots, and rows in the live engine
catalog (`hot_current` and `hot_prev`). Unmerged L0 older than the window is
deleted even if it was never compacted or promoted.

Materialization parquet uses a second clock, `MATERIALIZATION_RETENTION_DAYS`
(default 365). A file is deleted only when `MAX(bucket)` is a real timestamp
strictly before that cutoff. Missing `bucket`, unreadable parquet, or a NULL
max is logged and skipped — arbitrary-schema names such as `last_events` are
not treated as expired rollups. Compacted-held files stay until delete-grace
purge. Zero or negative days keep the 365 default. Raw `RETENTION_DAYS` is
unchanged.

Live `engine.duckdb` is never unlinked while the tenant may still be open;
expired rows are dropped in place and the catalog is checkpointed. If no hot
rows remain, the published snapshot (`hot/current.parquet` /
`hot/current.duckdb` and its `.wal`) is removed. If some rows remain, the
snapshot is rewritten from `hot_current`. Retention does not flush hot rows to
L0; flush stays on its own ticker so a quiet tenant still loses rows older than
`RETENTION_DAYS` even when they never left the hot catalog.

Rollup files that are empty or corrupt (`MAX(bucket)` NULL / unreadable) are
deleted on the retention tick without aborting the pass. `MAX_LOG_FILES` (when
set) caps log files per artifact on the landing zone; enforcement continues even
if a peer tenant's rollup step fails. Scratch under `hot/` (orphan export temps,
query pins) and engine spill are reclaimed on the same tick, and once at boot
when jobs run, with a short grace so in-flight files stay.

### Metering (`internal/store/stats`)

Per-tenant `.metering.json` tracks cumulative `compactionCpuSeconds` (JSON field name preserved for billing). Each merge tick adds the **wall-clock elapsed seconds** of the DuckDB COPY merge (single-threaded burst ≈ CPU for billing purposes). `TenantOnDiskBytes` sums every regular file under the tenant root (`tiers/`, `rollups/`, `materializations/`, `hot/`, `engine.duckdb` + `.wal`, logs landing); when `COLD_DATA_DIR` is set, `/stats` also adds that tenant's cold `tiers/` and `logs/`. Legacy `metrics-raw/` and dotfiles are excluded. Materializations stay on `DATA_DIR` (not cold-copied).

---

## Query (`internal/store/query`)

Read-only time-range queries over the unified hot + tier + rollup view. Writer
queries execute under `engine.WithQuery` (dedicated query handle; ingest lock is
not held across L0 COPY). Replica queries stay file-only and never open
`engine.duckdb`. Catalog conflicts from a concurrent flush rename are retried.

### HTTP

`GET <ROUTE_PREFIX>/{tenant}/query?start=&end=&step=`

| Query param | Required | Format |
|---|---|---|
| `start` | yes | RFC3339 inclusive lower bound |
| `end` | yes | RFC3339 exclusive upper bound |
| `step` | no | Rollup step override (`1m`, `5m`, `1h`); when omitted, auto-selected from range width |

| Condition | Status |
|---|---|
| missing/invalid `start` or `end` | `400` |
| unknown/malformed tenant | `404 unknown tenant` |
| tenant root absent on disk | `400 bad query` |
| client gone (request context canceled) | `499 client closed` |
| execution failure | `500 query failed` |
| success | `200 application/json` `{ "rows": […], "sql"? }` |

The optional `sql` field appears only when `E2E_EXPOSE_QUERY_SQL=1` (regression
guards; not for production).

When `QUERY_HOT_ONLY=true`, the union includes only live hot on a **writer**
(`hot_current`/`hot_prev`) or the ticker snapshot on a **replica**
(`hot/current.*`); tier and rollup Parquet reads are skipped for lower latency
on freshness-only queries. The same flag also constrains the **SQL API**
(`POST /{tenant}/sql`): writer `metrics` is live hot tables only; replica
`metrics` unions only the ticker snapshot and skips `tiers/L*`. A request
`hot_only=true` can only **tighten** (never widen a process that is already
hot-only). `hot_only=false` still time-prunes overlapping files.

**Auto-hot:** when the query `[start, end)` sits entirely inside hot coverage,
overlapping L* is skipped even without `hot_only`. Writer PromQL and
`GET /query` SELECT live `hot_current`/`hot_prev` and never open
`hot/current.*`. Replica PromQL/`/sql`/`GET /query` read the ticker snapshot
sandbox (`hot/current.*` stats or the metrics manifest). Coverage comes from
live tables (writer) or the **file** (replica), not the reader’s
`HOT_WINDOW_*` (a replica often has an unused 24h env while the writer flushes
every 10m). `HOT_WINDOW_*` is a fallback only when stats are missing.

**Open-set prune:** PromQL, `/sql` (when `start`/`end` are supplied), and
structured `/query` never `open()` a metrics file whose `[min_ts, max_ts]`
misses `[start, end)` (`MaxTs < start || MinTs >= end`). `/sql` applies the
same window to **log** files via filename window id (`MinTsNs`/`MaxTsNs`).
Catalog bounds for metrics Parquet come from footer column stats
(`parquet_metadata` `ts` min/max), not a full `MIN(ts)` scan. Files whose
bounds cannot be read are skipped and logged. Grafana must call `/sql`, Loki,
or PromQL — a sidecar DuckDB `initSQL` glob has no per-query window and is
not a supported read path.

By default the structured query unions hot + overlapping tiers + rollups; the
`/sql` sandbox unions hot + overlapping tiers only (never rollups — see "When
rollups help").

### Union SQL shape

`Builder.BuildSQL` unions (each part filtered with bound `?` parameters):

1. `hot_current` — `ts >= ? AND ts < ?`
2. `hot_prev` — same
3. each overlapping live tier file `L0`…`L7` — `read_parquet('<abs path>')` (or
   read-only `ATTACH` for `.duckdb`), filtered on `ts`. Directory globs are not
   used; the metrics catalog supplies the open set.
4. optional rollup — `read_parquet('<tenant>/rollups/<step>/*.parquet')` projected to the row shape, filtered on `bucket`

Wrapped as `SELECT * FROM (…) ORDER BY ts`. **Fixed schema only:** no
`union_by_name`, no `filename=true`.

### Rollup step auto-selection

When `step` is omitted:

| Range width | Rollup step |
|---|---|
| ≥ 7 days | `1h` |
| ≥ 24 hours | `5m` |
| ≥ 1 hour | `1m` |
| shorter | raw tiers only (no rollup part) |

Explicit `step` always wins when rollup files exist for that step.

### When rollups help (and who reads them)

A rollup trades **label fidelity and raw resolution** for a large reduction in
rows scanned: it pre-aggregates each metric into `(bucket, "__name__")` buckets
holding `avg/min/max/count/sum`, so **all labels are dropped**. That shape
determines which readers can use them:

| Reader | hot + `tiers/L*` (raw, labeled) | `rollups/{step}` (downsampled, no labels) |
|---|---|---|
| Structured query `GET /{ns}/query` | ✅ | ✅ (auto-selected by range width, or explicit `step`) |
| Arbitrary SQL `POST /{ns}/sql` | ✅ | ❌ (sandbox `metrics` view unions hot + tiers only) |
| PromQL `GET`/`POST /{ns}/api/v1/*` | ✅ | ❌ (needs per-series labels) |

**Only the structured query endpoint reads rollups.** `/sql` and PromQL always
read the raw hot + tier union, so they never return silently-delabeled results.
Rollups are metrics-only — logs never take the rollup path.

**Worth using when:**

- Wide-range structured-query panels (hours → weeks): a 30-day overview reads
  pre-bucketed `1h` rows instead of millions of raw samples.
- Aggregate-only questions where per-metric `avg/min/max/count/sum` is enough
  (capacity trends, long-horizon SLO lines), not a per-label breakdown.
- High-cardinality metrics over long windows, where the bucket collapse to one
  row per `(bucket, "__name__")` is the point.

**Not worth using (raw is better) when:**

- You need per-label detail or filtering (`by (instance)`, `{job="api"}`) — the
  labels are gone.
- Short/recent ranges (< 1h): auto-selection returns raw tiers anyway.
- Alerting or exact values, where bucket aggregates lose precision.
- Consumption is primarily **PromQL** (e.g. Grafana's Prometheus datasource) or
  `/sql` — neither path reads rollups, so `ROLLUP_STEPS` is pure background
  compute + disk for those tenants. Disable rollups (empty `ROLLUP_STEPS`) if no
  structured-query dashboards rely on them.

### Grafana view SQL

Grafana panels must not `read_parquet` tenant files. Logs and events go through
`POST /{ns}/sql` (Infinity or equivalent) with `start`/`end`; raw lines go
through Loki; metrics through PromQL. `query.ViewSQL` / `print-view-sql` remain
operator debug helpers for the metrics union only.

---

## Arbitrary SQL API

Read-only **arbitrary SQL** over a single tenant's metrics, RBAC-guarded
(action **`query`**, same plane as structured query). Each request runs in a
**fresh in-memory DuckDB sandbox** (never shared across tenants or requests).

### HTTP

`POST <ROUTE_PREFIX>/{tenant}/sql`

Request JSON: `{"sql": "<single SELECT or WITH>", "max_rows": <optional int>, "start": "<optional RFC3339>", "end": "<optional RFC3339>"}`.
`start` / `end` may also be query parameters (RFC3339 or Prometheus unix). When
both are present, the `metrics` view opens only overlapping hot/tier files and
log views open only overlapping log segments (filename window id). When omitted,
`/sql` does not time-prune (an unbounded `SELECT` is valid); `QUERY_HOT_ONLY`
and request `hot_only` still apply to metrics.

Success `200 application/json`:

```json
{"columns":["…"],"rows":[[…],…],"records":[{…},…],"row_count":N,"truncated":false}
```

`records` is the same result as objects keyed by column name (Grafana Infinity
root selector).

**Arrow IPC stream (optional):** send
`Accept: application/vnd.apache.arrow.stream` to receive a streaming Arrow IPC
response (`Content-Type: application/vnd.apache.arrow.stream`) instead of JSON.
JSON remains the default when `Accept` is absent, `*/*`, or `application/json`.
The stream carries the same sandboxed query result; row-cap truncation is
signaled by the HTTP trailer **`X-Prism-Truncated: true|false`** (declared in
the `Trailer` response header). Clients must read the full response body before
trailer fields are available. Mid-stream failures after `200` terminate the IPC
stream (status cannot change).

Arrow transport requires building **`prism-store`** with the **`duckdb_arrow`**
build tag (CGO enabled). Production `Makefile` / release targets include it;
`go build ./...` without the tag returns **`406 Not Acceptable`** for Arrow
`Accept` requests (stub). RBAC action **`query`** applies identically.

| Condition | Status |
|---|---|
| malformed JSON / empty SQL / non-SELECT / multi-statement / exec error | `400 bad query` |
| query timeout (`SQL_API_TIMEOUT_SECONDS`) | `400 bad query` |
| client gone (request context canceled; in-flight sandbox query is interrupted) | `499 client closed` |
| unknown/malformed tenant / missing tenant root | `404 unknown tenant` |
| internal failure (snapshot, sandbox) | `500 query failed` |

When **`SQL_API_ENABLED=false`** (default `true`), the route is not registered
(`404`).

### Relation and schema

| Relation | Schema |
|---|---|
| `metrics` | `"__name__"`, `labels`, `value`, `timestamp_ms`, `ts` |
| `logs` | union of every log artifact; `message`, `format` (guaranteed) + `__prism_ts_ns` + `proxy_ts` + per-format/`template`/`count` columns (varies) |
| `logs_raw` | `logs-raw` segments only |
| `logs_template` | `logs-template` segments only |
| `logs_summary` | `logs-summary` segments only |

Artifact views exist so a summary panel does not open raw files. `proxy_ts` is
`make_timestamp(__prism_ts_ns // 1000)` (ingest time). The **`logs`** relation
unions the tenant's refreshed `logs-*/tiers/L*/*.parquet`
segments with `union_by_name=true` (variable per-format schemas; missing columns
are NULL). Windows still sitting in the landing buffer are **not** part of it —
they become visible once a refresh opens them into a tier (see "Refresh
(searchable lag)"). The relation is present in every sandbox (empty — zero rows —
when a tenant has no refreshed logs, including a last-hour window that
opens no files). That empty stub still declares `stream` and `job` as
NULL VARCHAR so Grafana/Loki filters on those labels return HTTP 200 with
zero rows instead of a Binder-Error 400. It is tenant-scoped like `metrics`, and is
unaffected by `QUERY_HOT_ONLY` (logs have no hot/tier split). Every sandbox row
also carries **`__prism_ts_ns`** (BIGINT nanoseconds): prefer a per-row column
written at land/merge; otherwise stamp from the segment filename window id (same
axis Loki uses). There is **no event-time Timestamp** column — filter time
windows on `__prism_ts_ns`. Logs are **file-backed**: they never enter the metrics
hot catalog, so they need no hot snapshot export and a **reader** node
(`RUN_JOBS=false`, read-only mount of the writer's `DATA_DIR`) serves them in
full — the same rows the writer sees, one refresh after they land. Only the
writer refreshes, so a reader-only deployment needs a writer with `RUN_JOBS=true`
behind it. `make loki-e2e` runs exactly that topology. Typical use — total count
per mined template, and last-hour ingest count:

```sql
SELECT template, CAST(sum(count) AS BIGINT) AS count FROM logs GROUP BY template ORDER BY count DESC
```

```sql
SELECT CAST(COUNT(*) AS BIGINT) AS ingested
FROM logs
WHERE __prism_ts_ns >= (CAST(epoch_ns(now()) AS BIGINT) - 3600000000000)
```

When summary windows are present (`count` column), prefer
`SUM(COALESCE(count, 1))` so each raw row counts as 1 and summary rows use
their group count.

On a **writer**, the `metrics` relation is live `hot_current` ∪ `hot_prev` ∪
**overlapping** `tiers/L*` (`QUERY_HOT_ONLY` skips L*). `hot/current.*` is not
in that union. On a **replica**, `metrics` is the pinned ticker snapshot plus
overlapping L* when `QUERY_HOT_ONLY` is off. Directory-wide globs are not used.
Auto-hot (query range inside snapshot coverage) and request `hot_only` restrict
the replica view to the snapshot. Grafana must not glob those files; it calls
this `/sql` sandbox.

### Sandbox guarantees

Per request, on a dedicated `:memory:` DuckDB connection (settings applied in
order; **`lock_configuration=true` last**). Bundled DuckDB is **≥1.2** via
`go-duckdb/v2`.

1. `SET threads` / `SET memory_limit` — from config when set
2. `SET max_temp_directory_size='0B'` on `/sql`; PromQL sets this to the sandbox `memory_limit` so `ORDER BY` can spill
3. `LOAD parquet`
4. `SET allowed_directories=['<abs tenantRoot>']` — required read boundary
5. `CREATE VIEW metrics AS …` — replica: lazy union over a pinned hot snapshot inode + tier parquet
   (zero-copy; no materialization). Writer PromQL uses the query handle instead of this extra instance.
6. `SET enable_external_access=false` + extension hardening knobs
7. `SET lock_configuration=true`

User SQL cannot re-enable external access or reach paths outside the tenant.
Cross-tenant `read_parquet`, `ATTACH`, `COPY`, host reads, and writes fail.
Defense-in-depth: only `SELECT`/`WITH` accepted upfront; `SET`/`RESET`/`PRAGMA`
rejected before execution. Tenant directories that are symlinks or resolve outside
`DATA_DIR` are treated as unknown tenants (`404`).

**Residual (within-tenant only):** catalog introspection (`duckdb_views()`,
`information_schema`, etc.) may expose absolute parquet paths under the tenant
root; this does not cross tenant boundaries.

References: [DuckDB — Securing DuckDB](https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview);
OWASP API1 BOLA.

### Limits

| Env | Default | Effect |
|---|---|---|
| `SQL_API_MAX_ROWS` | `100000` | Server cap; `min(request.max_rows, cap)` |
| `SQL_API_TIMEOUT_SECONDS` | `30` | Query timeout (deadline; still `400`, not client-cancel) |
| `SQL_API_MAX_BODY_BYTES` | `1048576` | Maximum JSON request body (1 MiB) |
| `SQL_API_ENABLED` | `true` | Register route when `true` |
| `DUCKDB_MEMORY_LIMIT` | _(empty)_ | Sandbox (and engine) memory cap when set |
| `DUCKDB_THREADS` | _(empty)_ | Sandbox (and engine) thread cap when `> 0` |
| `SQL_API_QUEUE_ENABLED` | `true` | In-flight limiter (data nodes only); `false` restores unbounded reads |
| `SQL_API_MAX_INFLIGHT` | `2` | Max concurrent heavy reads when queue on |
| `SQL_API_MAX_QUEUE` | `128` | Max waiters when queue on |
| `SQL_API_QUEUE_TIMEOUT_MS` | `120000` | Max wait for slot; then `429` |

#### In-flight queue (default on)

When `SQL_API_QUEUE_ENABLED=true` on a **data node** (standalone or client —
**not** the cluster coordinator), middleware order is:

**auth → `OwnedTenantGuard` → limiter → `SQLHandler`**

Cheap auth/guard rejections do not consume a slot. At most
`SQL_API_MAX_INFLIGHT` requests execute concurrently; additional requests wait up
to `SQL_API_QUEUE_TIMEOUT_MS` for a slot, with at most `SQL_API_MAX_QUEUE`
waiters. When the wait queue is full or the wait times out →
**`429 Too Many Requests`**, body `too many concurrent queries`, header
**`Retry-After: 1`**. When the client goes away while queued → **`499`**, body
`client closed`, **no** `Retry-After` (the slot was never held).

Default **on** since v1.9.6 (previously off): a fresh or misconfigured deploy is
protected without operator env. One shared limiter serves public and admin HTTP
planes on the same process, and `/sql`, PromQL, and Loki reads all pass through
it, so the caps bound total heavy-read concurrency, not per-API concurrency.

The live state of that limiter is served on the admin plane at
[`GET /admin/queue`](#get-adminqueue--live-read-queue-snapshot).

Sizing: see [`MEMORY.md`](MEMORY.md) — the binding constraint is
`MAX_INFLIGHT × DUCKDB_MEMORY_LIMIT` fitting under the pod memory limit, then
`MAX_INFLIGHT × DUCKDB_THREADS ≈ cores`.

### Auth

Same as structured query: RBAC **`query`** when `AUTHZ_POLICY_FILE` is set; else
`ADMIN_TOKEN` on the admin plane. Cluster coordinators forward `POST /{ns}/sql`
to the owning client (authorize-before-proxy; client re-enforces).

---

## PromQL API

Prometheus-compatible **read** API over a single tenant's metrics, so any
Prometheus exporter (scraped by the `prism` agent) can be queried with PromQL and
consumed by Grafana's Prometheus datasource or any PromQL client. It embeds the
canonical `github.com/prometheus/prometheus/promql` engine over a DuckDB-backed
`storage.Queryable`. On a **writer** that queryable SELECTs live `hot_current` /
`hot_prev` ∪ overlapping L* on the tenant query handle (no extra DuckDB instance,
no request-path snapshot COPY). On a **replica** it reads the **same per-request
sandbox `metrics` view** as `/sql` (pinned ticker snapshot, never `engine.duckdb`).
It is **read-only and additive**: no ingest, agent, or output-contract change.

`cmd/prism-alert` is the in-repo consumer of this API: a per-tenant PromQL ruler
that evaluates alerting rules against `/{ns}/api/v1/query` and posts
Alertmanager v4 webhooks to the prism notifier. See [`ALERTING.md`](ALERTING.md).

### HTTP

| Method | Path | Purpose |
|---|---|---|
| `GET`/`POST` | `<prefix>/{ns}/api/v1/query` | Instant query at `time` (default now). |
| `GET`/`POST` | `<prefix>/{ns}/api/v1/query_range` | Range query over `start`..`end` at `step`. |
| `GET`/`POST` | `<prefix>/{ns}/api/v1/series` | Series matching one or more `match[]` selectors. |
| `GET`/`POST` | `<prefix>/{ns}/api/v1/labels` | Label names (optional `match[]`, `start`/`end`). |
| `GET` | `<prefix>/{ns}/api/v1/label/{name}/values` | Values of a label. |

Repeated `match[]` selectors **union** (OR), and `series`/`labels`/`label
values` honor the Prometheus `limit` result cap (early-stop, so the response
stays bounded by `limit` rather than tenant cardinality).

**`hot_only` extension** — any endpoint accepts an optional `hot_only` param
(`true`/`1`/`yes`/`on`). It restricts that single request to live hot tables
(writer) or the hot snapshot (replica), skipping cold Parquet tiers. It can only **tighten** scope: on a store already
running with `QUERY_HOT_ONLY=true` the param is a no-op (a request can never
widen back to the tiers). `prism-alert` sets it on every evaluation so recurring
rules stay cheap and never touch cold storage (see [`ALERTING.md`](ALERTING.md)).

PromQL also **time-prunes** overlapping L* files whose catalog min/max miss
`[start, end)`. Instant/range windows are expanded by
`PROMQL_LOOKBACK_DELTA_SECONDS` and by the expression’s longest range/subquery
selector (so `rate(x[5m])` still sees enough samples). A replica whose expanded
window sits inside snapshot coverage opens only that snapshot (auto-hot). A
writer always reads live hot tables and skips `hot/current.*`.
DuckDB L* files that attach without a `metrics` table are omitted from the
union so one logs-only or mid-merge file cannot 500 the whole query.

Responses use the exact Prometheus envelope: `{"status":"success","data":{"resultType":"vector|matrix|scalar|string","result":…}}`;
errors are `{"status":"error","errorType":"…","error":"…"}`.

| Condition | Status / errorType |
|---|---|
| missing/invalid param, malformed expression, `> PROMQL_MAX_POINTS` steps | `400` / `bad_data` |
| unknown/malformed tenant / missing tenant root | `404` (`unknown tenant`) |
| evaluation error, `> PROMQL_MAX_SAMPLES` samples | `422` / `execution` |
| query timeout | `503` / `timeout` |
| client gone (request context canceled) | `499` / `canceled` |

### Semantics and memory

- **Time axis:** the stored ingest `ts` is the sample timestamp (the same axis as
  structured query / `/sql`).
- **Labels:** the opaque `labels` text is parsed into a Prometheus label set at
  query time — no schema or contract change, and it works on all existing Parquet.
- **Pushdown:** a `__name__` equality matcher and the time bounds are pushed into
  DuckDB with `ORDER BY "__name__", labels, ts`; the adapter streams the sorted
  cursor into series (peak memory is one series, not the whole result set) and
  applies the remaining matchers in Go. `series`/`labels` endpoints read only
  distinct `(name, labels)` pairs, so they stay bounded by series cardinality.
- **Bounds:** `PROMQL_MAX_SAMPLES` (default 50,000,000, mirrors Prometheus
  `--query.max-samples`) caps samples per query; `QUERY_HOT_ONLY` restricts to
  live hot tables on a writer and the ticker snapshot on a replica; the shared
  read queue (on by default) also gates PromQL. Rollup projections are
  intentionally excluded (they drop labels).

### Auth, cluster, gating

RBAC action **`query`** (same as structured query / `/sql`). Cluster coordinators
forward every `/{ns}/api/v1/*` pattern to the owning client (authorize-before-proxy;
client re-enforces via the owned-tenant guard). Registered when
`PROMQL_API_ENABLED=true` (default); the API is metrics-only, so logs-only
deployments simply never receive PromQL traffic.

---

## Loki logs API

Loki-compatible **read** API over a single tenant's `logs` relation, so a stock
Grafana **Loki datasource** can browse prism logs the same way the Prometheus
datasource browses prism metrics. It queries the **same per-request DuckDB
sandbox** `/sql` uses (identical tenant isolation and DuckDB caps) — there is no
second storage engine. Both surfaces share one list-based `read_parquet([...],
union_by_name=true)` relation builder (not a per-file `UNION`), so expression
depth stays O(1) as window count grows.

### Logs lifecycle (parity with metrics)

Landed windows live under `<tenant>/logs/<artifact>/*.parquet`. Background jobs
(`RUN_JOBS=true`) also compact logs:

| Path | Role |
|---|---|
| `logs/<artifact>/*.parquet` | Landing buffer (agent seals) — **not searchable** |
| `logs/<artifact>/tiers/L{n}/*.parquet` | Refreshed / compacted segments — the searchable set |
| `logs/<artifact>/**/*.compacted` | Delete deadline of a merged-away segment held for readers |
| `logs/<artifact>/_manifest.json` | Atomic file catalog for planners |
| `logs/.meta_generation` | Cache invalidation stamp |

### Refresh (searchable lag)

Landing is a write buffer, the way an Elasticsearch index buffer is: rows are
durable as soon as they land, but no query returns them until a **refresh** packs
them into `tiers/L0/`. A refresh is planned on the merge tick when either arm
fires — the oldest buffered window has reached `LOGS_REFRESH_INTERVAL`
(default 60s) **or** the buffer holds `SEGMENTS_PER_TIER` unsealed windows — so a
low-volume artifact becomes searchable on a clock rather than waiting for volume.
Worst-case lag is the interval plus up to one `MERGE_TICK_SECONDS`.
`LOGS_REFRESH_INTERVAL=0` drops the age arm and restores count-only triggering.

Refresh dest follows source payload: DuckDB landings stay `.duckdb`; parquet
landings honor `MERGE_SEGMENT_FORMAT` (parquet by default). A dashboard globbing
`tiers/L*/*.parquet` still sees parquet refreshes; DuckDB refreshes are
catalogued and searchable via `ATTACH`. A writer rename pass fixes mismatched
extensions before merge. A backlog drains over
several ticks: each tick applies up to `LOGS_REFRESH_MAX_ACTIONS` (default 8)
packs per artifact, which bounds rewrite CPU while still shrinking a buffer that
multiple agents are filling.

Because only tiers are searchable, query cost no longer tracks how deep the
buffer is, and neither Loki nor `/sql` opens landing files.

A refresh publishes its output before it releases the windows it packed, and
those windows keep their bytes at their original paths for
`LOGS_DELETE_GRACE_SECONDS` (default 120) so a dashboard that already resolved
one over a glob can still open it. They stop being searchable the moment the
output lands, so the extra files never reach a prism query — a client that
reads the tree by glob is the one that sees both copies until the window
closes.

Planners **time-prune** the open set using the window id in
`<unix_ns>-*.parquet` (else mtime) before opening Parquet. Label APIs omit the
`message` column and prefer an in-process cardinality index for
`format`/`template`/`stream`/`job`. That index is built from **parquet** tier
segments, so the label dropdown never offers a value that has not been
refreshed yet; a landing window contributes its values when a refresh opens it.
It reads parquet schemas, so a tier segment written under
`MERGE_SEGMENT_FORMAT=duckdb` contributes nothing: `query_range` and `/sql`
still return its rows (they `ATTACH` the segment), but its label values may be
missing from `label/<name>/values` until a duckdb-aware index path exists.
Optional knobs: `MAX_LOG_FILES`,
`LOG_COALESCE_MAX_*` (buffered lands sealed on the flush tick),
`LOGS_RECENT_LOOKBACK_HOURS`, `QUERY_DUCKDB_THREADS`
(see [`CONFIG.md`](CONFIG.md)).

Reference: [Grafana Loki HTTP API](https://grafana.com/docs/loki/latest/reference/loki-http-api/).

### HTTP

| Method | Path | Purpose |
|---|---|---|
| `GET`/`POST` | `<prefix>/{ns}/loki/api/v1/query_range` | Log entries over `start`..`end`. |
| `GET`/`POST` | `<prefix>/{ns}/loki/api/v1/query` | Instant query. Grafana 13 Loki health uses `vector(1)+vector(1)` and expects a **vector** result of `2`. This store implements that subset (`vector(N)` and `vector(A)+vector(B)`); other instant LogQL is `400`. No log files are required. |
| `GET`/`POST` | `<prefix>/{ns}/loki/api/v1/labels` | Stream label names present in the window. |
| `GET`/`POST` | `<prefix>/{ns}/loki/api/v1/label/{name}/values` | Values of one stream label. |

Success bodies use the Loki envelope
`{"status":"success","data":{"resultType":"streams","result":[{"stream":{…},"values":[["<ns>","<line>"],…]}],"stats":{}}}`;
the label endpoints put a JSON string array in `data`. Errors are
`{"status":"error","error":"…"}`.

| Parameter | Default | Notes |
|---|---|---|
| `query` | match-all | LogQL subset (below). Empty/missing selector matches every stream. |
| `start` / `end` | `end` = now; `start` = `end - 1h` on `query_range`; on label endpoints omitted `start` means “everything” unless `LOGS_RECENT_LOOKBACK_HOURS` raises the floor | Nanosecond Unix epoch, fractional-second epoch, or RFC3339. `start` inclusive, `end` exclusive. Explicit wide ranges still open cold files. |
| `limit` | `100` | Entries per query; capped by `SQL_API_MAX_ROWS`. |
| `direction` | `backward` | `backward` (newest first) or `forward`. |

| Condition | Status |
|---|---|
| unsupported LogQL, malformed query/params, invalid label name, `end` before `start` | `400` (`status: error`) |
| unknown/malformed tenant / missing tenant root | `404` (`unknown tenant`) |
| query timeout | `503` |
| client gone (request context canceled) | `499` |
| sandbox or scan failure | `500` (`query failed`) |

A provisioned tenant with **no landed logs** answers `200` with an empty
`result`, never a `500`.

### LogQL subset

Supported: a stream selector with `=`, `!=`, `=~`, `!~` label matchers (regex
matchers are fully anchored, as in LogQL) followed by any number of line filters
`|=`, `!=`, `|~`, `!~` (regex filters match a substring). Label predicates and
line filters are pushed into DuckDB, and `limit` bounds the scan, so a request
never materializes more entries than it returns.

```logql
{format="json"} |= "logged in" !~ "healthz"
```

**Not supported** (returns `400` with the reason): metric queries (`rate`,
`count_over_time`, aggregations), parser stages (`| json`, `| logfmt`), label
filters, and formatters. A clear rejection beats a half-answered query.

### Streams, lines, and timestamps

- **Timestamp:** parsers must not emit event timestamps
  ([`OUTPUT_CONTRACT.md`](OUTPUT_CONTRACT.md) §3.2). Storage stamps **ingest
  time** at land/merge — required for honest charts after compaction. Prefer a
  per-row `__prism_ts_ns` column when present; otherwise use the leading
  `<unix_ns>` from the filename (`layout.SegmentName`), else the file mtime.
- **Line:** `message` when it has text, else the mined `template`, else empty.
  Label endpoints never project `message`.
- **Labels:** the remaining **text** columns (`format`, `template`, extracted
  fields, and when present Kubernetes identity **`namespace`**, **`pod`**,
  **`container`**) plus a synthetic **`job="prism"`** on every stream, so
  Grafana's default `{job="prism"}` query works out of the box. Operators can
  scope like kubectl, e.g. `{namespace="user-fknjdouh-apps", pod=~"prism-cache-.*"}`.
  `count` (from a summary window) is exposed as a label string; other numeric
  columns are not labels. NULL/empty values and names that are not legal label
  names are omitted. **Cardinality:** prefer these identity keys over raw file
  paths (paths are never labels). `namespace`/`container` stay bounded;
  `pod` is bounded by concurrent tailed pods (Homelab caps files via
  `PRISM_LOG_PATH_MAX`). Do not promote UIDs, container IDs, or request IDs to
  labels.
- **Grouping:** rows with an identical label set form one stream; streams are
  returned in a deterministic order.

### Auth, cluster, gating

RBAC action **`query`** (same as structured query / `/sql`), and the shared read
queue (on by default) gates these reads too. Cluster coordinators forward every
`/{ns}/loki/api/v1/*` pattern to the owning client (authorize-before-proxy;
client re-enforces via the owned-tenant guard). Registered when
`LOKI_API_ENABLED=true` (default); the API is logs-only, so metrics-only
deployments simply never receive Loki traffic. Limits are shared with `/sql`:
`SQL_API_MAX_ROWS` caps entries per query, `SQL_API_TIMEOUT_SECONDS` bounds
execution, `DUCKDB_MEMORY_LIMIT` governs memory, and `QUERY_DUCKDB_THREADS`
(falling back to `DUCKDB_THREADS`) governs the query sandbox — merge workers
keep `DUCKDB_THREADS` separately so a raised query thread count does not reopen
merge OOM risk.

Because logs are file-backed, this API is **unaffected by `QUERY_HOT_ONLY`**.
With `RUN_JOBS=true`, logs compaction/retention run alongside metrics jobs; a
read-only reader replica still serves queries from the shared tree.

---

## Admin provisioning (`internal/store/admin`, `internal/store/seed`)

Tenant lifecycle and billing metering endpoints ported from the homelab proxy.
Handlers live in `internal/store/admin`; zero-row Parquet seeds in
`internal/store/seed`.

### Control-plane bind

When `ADMIN_LISTEN_ADDR` is set, a **second** `http.Server` serves admin,
stats, and query routes; the public `LISTEN_ADDR` server keeps ingest plus
health probes only. When unset, all routes share the single mux (dev/back-compat).
Both planes serve `/healthz` and `/readyz`. Graceful shutdown stops both servers.

When `ADMIN_TOKEN` is set, admin-plane routes (`/admin/*`, `/stats`, and query
when on the admin plane) require `Authorization: Bearer <token>` (constant-time
compare). When unset, no auth — rely on network isolation (NetworkPolicy/gateway).

### `POST /admin/tenants/{ns}/ensure`

Idempotently seeds zero-row Parquet placeholders so DuckDB `read_parquet` globs
never error on empty tenants. On a **read replica** (`RUN_JOBS=false`), ensure
is a **no-op `204`** after tenant validation: it does not open `engine.duckdb`
or write seeds (writers own the tenant layout; shared RO mounts would fail a
writable open).

| Condition | Status |
|---|---|
| unknown/malformed tenant | `404 unknown tenant` |
| `RUN_JOBS=false` (valid tenant) | `204 No Content` (no engine/seed writes) |
| seed or engine failure (`RUN_JOBS=true`) | `500 ensure failed` |
| success (including repeat calls) | `204 No Content` |

Seeds written (all idempotent, atomic `.tmp` + rename):

- `<tenant>/metrics-raw/_seed.parquet` — embedded contract-v1 zero-row fixture
- `<tenant>/tiers/_seed.parquet`, `hot/current.parquet`
- `<tenant>/rollups/{1m,5m,1h}/_seed.parquet` — zero-row rollup schema
- `<tenant>/logs/{logs-raw,logs-template,logs-summary}/_seed.parquet` — zero-row log schema so empty globs still bind

Reserved name: `_seed.parquet` (`seed.SeedName`).

### `GET /stats?ns=` — billing contract

**Frozen JSON shape** (field names, casing, and `omitempty` must not change —
consumers scrape this for credit metering):

```json
{
  "artifacts": {
    "<artifact>": {
      "windows": 0,
      "latestUnixNanos": 0
    }
  },
  "totalWindows": 0,
  "onDiskBytes": 0,
  "compactionCpuSeconds": 0.0
}
```

`onDiskBytes` and `compactionCpuSeconds` appear **only when `ns` is provided**
(`omitempty` omits zero values). Without `ns`, the response aggregates across
all tenant directories under `DATA_DIR`.

Per-tenant `windows` = hot row count + L0 segment count. `latestUnixNanos` =
max L0 file mtime. `onDiskBytes` from `stats.TenantOnDiskBytes` (every regular file
under both tenant roots, including landing logs and temps). `compactionCpuSeconds` from `.metering.json`.

| Condition | Status |
|---|---|
| non-empty unknown `ns` | `404` |
| success | `200 application/json` |

### `GET /admin/queue` — live read-queue snapshot

Reports the read limiter's caps and current occupancy so an operator (or the
homelab `/admin` UI) can see whether reads are queueing or being shed before
reaching for logs. Same plane and same auth as `/stats`: `ADMIN_TOKEN` bearer
when RBAC is off, RBAC action `stats` when `AUTHZ_POLICY_FILE` is set. Not a
frozen contract — unlike `/stats`, this shape may grow.

```json
{
  "enabled": true,
  "maxInFlight": 2,
  "maxQueue": 128,
  "timeoutMs": 120000,
  "inFlight": 1,
  "waiting": 7,
  "rejectedTotal": 42
}
```

`enabled`, `maxInFlight`, `maxQueue`, and `timeoutMs` echo the configured caps.
`inFlight` (occupied slots) and `waiting` (queued requests) are instantaneous
gauges read with atomic loads; `rejectedTotal` is cumulative since process start
and counts every shed — full queue and expired wait (`429`) plus client
cancellation (`499`) alike. There is no scrape registry: reading this route
allocates one small JSON response and touches no query path.

A **cluster coordinator** (`MODE=cluster`) runs no limiter of its own — it
proxies reads to data nodes — so it does **not** register this route and answers
`404`. That is deliberate: zeros from a coordinator would read as "no queries
queued" while the data nodes behind it are saturated. Poll each data node
(standalone or `MODE=client`) instead.

| Condition | Status |
|---|---|
| data node, queue on or off | `200 application/json` |
| cluster coordinator | `404` |

---

## Health endpoints

| Route | Success | Failure |
|---|---|---|
| `GET /healthz` | `200` body `ok\n` | — |
| `GET /readyz` | `200` body `ready\n` after `MkdirAll(DATA_DIR)` | `503` when the data dir is not writable |

Graceful shutdown: `SIGINT` / `SIGTERM` → `Shutdown` with a 10s timeout.

---

## Sizing

Measured on prod node `sunset` (`metrics-raw`, zstd Parquet). Use these ratios — not
a flat “10 MB per 5k/s” rule (that understates DuckDB hot-window memory by ~100×).

For DuckDB instance caps, `/sql` queue sizing, and the reader/writer split see
[`MEMORY.md`](MEMORY.md).

| Signal | Measurement |
|--------|-------------|
| Idle | ~0.0004 cores, ~8 MiB RSS |
| Ingest @ 2,000 samples/s (1-min hot window) | ~0.026 cores, ~341 MiB RSS |
| Compaction (per L-merge) | ~3.5 CPU-seconds burst |
| Compacted size | ~95 bytes/sample |

**CPU (ingest):** ≈ **0.013 cores per 1,000 samples/s** sustained. Merges are bursty
(≤ ~1 core for a few seconds) — size the *limit*, not the request, for merge headroom.

**Memory:** dominated by the hot window + DuckDB arena:

`mem ≈ 128 MiB + (ingest_rate × HOT_WINDOW_seconds × ~0.4 KiB/row) × ~1.5`

Example: 5,000 samples/s @ 5-min hot window ≈ 128 MiB + 5000×300×0.4 KiB×1.5 ≈ **~1 GiB**.

**Storage:** ≈ `95 bytes/sample × rate × retention_days × 86,400 × ~1.3` (rollups +
overhead). Example: 1,000 samples/s × 15 d ≈ **~160 GiB**.

**Levers:** shrink `HOT_WINDOW` at high ingest rates; cap `MAX_SEGMENT_BYTES` (512 MiB–1 GiB
recommended at scale, down from the 2 GiB code default) to bound transient merge RAM.

**Recommended Helm defaults** (central pod aggregate rate; chart default = ≤1k/s row):

| Aggregate ingest | cpu req | cpu limit | mem req | mem limit | HOT_WINDOW | MAX_SEGMENT_BYTES | PVC (15d) |
|------------------|---------|-----------|---------|-----------|------------|-------------------|-----------|
| ≤ 1k samples/s | 250m | 2 | 512Mi | 2Gi | 10m | 1Gi | 32Gi |
| 1–5k/s | 500m | 3 | 1Gi | 3Gi | 5m | 1Gi | 128Gi |
| 5–15k/s | 1 | 4 | 2Gi | 6Gi | 3m | 512Mi | 512Gi |
| 15–40k/s | 2 | 6 | 4Gi | 10Gi | 2m | 512Mi | 1Ti+ |

Chart: `deploy/charts/prism-store/` (`values.yaml` comments mirror this table). Consumer
gateway/secret/Grafana overlays live under `deploy/charts/prism-store/examples/` — not
installed by the base chart.

---

## Related docs

- [`MEMORY.md`](MEMORY.md) — memory model, DuckDB caps, `/sql` queue sizing.
- [`OUTPUT_CONTRACT.md`](OUTPUT_CONTRACT.md) — artifact taxonomy and Parquet schemas.
- [`CONFIG.md`](CONFIG.md) §14 — complete env reference.
- [`DESIGN.md`](DESIGN.md) §15 — ADR (naming, monorepo layout, CGO decision).
