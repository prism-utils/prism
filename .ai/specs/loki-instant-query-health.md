# Spec: Loki instant `/query` for Grafana health

Status: IN_REVIEW

- **Slug / branch:** `feat/loki-instant-query-health`
- **Owner phase:** orchestrator
- **PLAN phase(s):** Loki HTTP API
- **Companion:** `homelab-apps/.ai/specs/grafana-loki-health.md` (canary + Lane B)

## 1. Task

Grafana 13's Loki datasource `CheckHealth` instant-queries `vector(1)+vector(1)`
at `/{ns}/loki/api/v1/query`. This store only mounts `query_range`, `labels`, and
`label/{name}/values`, so health 404s and Grafana shows "Unable to connect with
Loki" even when log `query_range` returns 200 (including empty). Serve instant
`/query` for Grafana's health subset so an empty tenant is connected, not down.

## 2. Scope

- **In scope:** `internal/store/query/loki.go` (`LokiRoutePatterns`),
  `loki_handler.go` dispatcher, vector response, tests, `docs/STORE.md` HTTP table.
  Cluster coordinator must forward the new patterns (same `LokiRoutePatterns` list).
- **Out of scope:** Full metric LogQL; `/ready`; `/status/buildinfo`; homelab
  canary/gitops (sibling spec); ingest-dead sensors; changing log `query_range`.

## 3. Open questions  (must be empty/answered before `Status: READY`)

- [x] Q: Full instant LogQL vs Grafana health subset? — A: subset only:
      `vector(<number>)` and `vector(<number>)+vector(<number>)` (optional
      whitespace). Anything else → 400 Loki error envelope, never mux 404.
- [x] Q: Does health need log parquet? — A: No. `vector()` is synthetic; empty
      tenant / zero windows must 200 with value 2.

## 4. Decision log  (Decision Protocol — .ai/workflows/feature-loop.md)

- Serve `/loki/api/v1/query` for Grafana 13 health instead of `/ready` or `buildinfo`:
  - ref: Grafana v13.0.3 `pkg/tsdb/loki/healthcheck.go` — `CheckHealth` runs
    instant `vector(1)+vector(1)` via QueryData (path `/loki/api/v1/query`). On
    error, UI message is exactly "Unable to connect with Loki. Please check the
    server logs for more details."
  - ref: live prod `prism-proxy` Grafana 13.0.3-ubuntu log
    `Loki health check failed error="error from loki: 404 page not found"` while
    `query_range` on the same org returned 200.
  - perf: no DuckDB, no parquet scan; constant-time JSON. Cheaper than a dummy
    log query and independent of retention.
  - product: empty logs stay "No data"; Connections stops lying about Loki being
    unreachable. We do not claim metric LogQL.

- Return Loki **vector** envelope (not streams):
  - ref: [Loki HTTP API — query](https://grafana.com/docs/loki/latest/reference/loki-http-api/#query-logs-at-a-single-point-in-time)
    `resultType: vector`, `result[].value: [<unix>, "<number>"]`.
  - Grafana health requires one frame, two fields, one row, float value **2**.
  - perf: tiny JSON.
  - product: match Grafana's parser, not a streams fake that fails `fieldLen != 2`.

## 5. Acceptance checklist  (developer checks these off)

- [x] `LokiRoutePatterns` includes `GET`/`POST` `/{ns}/loki/api/v1/query` (and
      prefixed `/prism-proxy/...`) — `TestLokiRoutePatterns` updated first
- [x] `GET`/`POST /{ns}/loki/api/v1/query?query=vector(1)+vector(1)` → 200
      `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[<ts>,"2"]}]}}`
      with **no** log files on disk
- [x] `vector(1)` alone → value `"1"`; whitespace around `+` accepted
- [x] Unknown instant expr → 400 `{"status":"error","error":"..."}`, not 404
- [x] Existing `query_range` / `labels` tests still pass
- [x] `docs/STORE.md` HTTP table lists `/query` and states the vector subset
- [x] Tests written first (a `test:` commit precedes implementation)
- [x] `make test` green locally (`golangci-lint` not installed here; CI `lint` job)

## 6. Mandatory review gates  (reviewer owns — unchecks with a reason on failure)

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
