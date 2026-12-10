# Spec: Writer PromQL reads live hot (no request-path COPY)

Status: IN_REVIEW

- **Slug / branch:** `cursor/unified-query-billing-mat-a2e2`
- **Owner phase:** developer
- **PLAN phase(s):** store query path

## 1. Task

Writer PromQL (and `GET /{ns}/query`) must `SELECT` live `hot_current`/`hot_prev`
union overlapping `tiers/L*` — the same relation structured query already uses.
Request-path `ExportHotSnapshot` / `ExportHotSnapshotIfStale` is forbidden on
the writer. Replica (`RUN_JOBS=false`) stays on ticker `hot/current.*` and must
not open `engine.duckdb`. Goal: 24h billing PromQL finishes in seconds on 768Mi
without copying the hot buffer first.

## 2. Scope

- **In scope:** `internal/store/engine` (query `sql.DB`, short flush DDL lock,
  `WithQuery`), `internal/store/query` PromQL writer path, `GET /query` on
  `WithQuery`, writer `/sql` isolation (sandbox in-process ATTACH READ_ONLY of
  engine **or** SELECT-only on query conn if ATTACH fails tests), docs
  STORE.md / CONFIG.md / MEMORY.md.
- **Out of scope:** HOT_WINDOW helm change, materializations, dual retention,
  site-main billing SQL, Grafana, raising RAM/inflight, PromQL reading
  `ROLLUP_STEPS` / `mat_*`, replica opening `engine.duckdb`.

## 3. Open questions

- [x] Q: Live `/sql` vs sandbox — A: Replica sandbox unchanged. Writer: prefer
  `:memory:` sandbox that ATTACHes `engine.duckdb` READ_ONLY in-process (no
  parquet dump). Fallback: query conn + existing SELECT-only parser.
- [x] Q: Flush RENAME vs extra conns — A: Exclusive lock only around DDL;
  L0 COPY unlocked; query retries catalog/transaction conflict. Fallback
  INSERT/DELETE ping-pong only if `-race` tests fail.
- [x] Q: Unify `/sql` onto live tables for replicas — A: No. Replica cannot
  attach `engine.duckdb`.

## 4. Decision log

- Writer PromQL uses in-process MVCC read conn, not parquet snapshot:
  - ref: https://duckdb.org/docs/stable/connect/concurrency.html — multiple
    connections in one process; not a second process.
  - perf: drops per-request COPY of hot (was tens of seconds / OOM on 24h).
  - product: matches Prometheus (query Head in-process, no snapshot-per-request).
- Separate `sql.DB` handles (`ingest`/`query`/`snap`) each MaxOpenConns=1:
  - ref: https://github.com/marcboeker/go-duckdb#connector — two sql.DB on one Connector.
  - perf: ingest unblocked by long PromQL; no catalog-stale pool on ingest.
  - product: existing `snap` handle already uses this pattern.
- Replica stays file-only:
  - ref: STORE.md SQL replica comments; DuckDB multi-process attach.
  - perf: proxy 10Gi can scan parquet; writer 768Mi stays ingest+query.
  - product: Grafana unchanged this PR.

## 5. Acceptance checklist

- [x] Test-only commit first: writer PromQL returns ingest when `hot/current.*` is absent; ExportHotSnapshot not called from PromQL when RunJobs; replica corrupt engine still 200; `/sql` INSERT into hot_current is 400; concurrent FlushDue vs PromQL under `-race`.
- [x] Writer PromQL does not call `ExportHotSnapshot` / `ExportHotSnapshotIfStale`.
- [x] Writer PromQL `SELECT`s live `hot_current`/`hot_prev` ∪ overlapping L*.
- [x] `GET /query` uses `WithQuery`, not ingest `WithRead` for the scan.
- [x] Flush exclusive lock is DDL-only; COPY L0 does not hold query lock.
- [x] Replica PromQL/`/sql` still pin ticker snapshot; never open `engine.duckdb`.
- [x] `/sql` cannot mutate `hot_current` / `hot_prev`.
- [x] Docs: STORE.md, CONFIG.md, MEMORY.md (no extra DuckDB instance on writer PromQL).
- [x] `make lint test` green locally (`make full-tests` if I/O/wiring).
- [x] Tests written first (a `test:` commit precedes implementation)

## 6. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
  CONTRIBUTING §5 forbids landing code that leaves DESIGN.md untrue: PromQL/SQL/`hot_only` ADRs still describe request-path snapshot export / sandbox-only reads.
- [x] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
  DESIGN.md (export-fresh-snapshot, same sandbox view, hot_only=snapshot); STORE.md Auto-hot; `sql_test.go` “flushes a fresh hot snapshot”; `ExportHotSnapshotIfStale` still called “the query-path export”.
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
  `engine.go` `flushing` field comment names `flushTenant`; describe the lock/COPY window without a function name.
- [ ] Full docs/REVIEW.md checklist passes
  REVIEW.md red flag: behavior change leaves DESIGN.md describing something untrue. Fix Gate 1/3/4 plus STORE.md Auto-hot.

## 7. Reviewer notes

Reviewer re-ran `make lint` (0 issues), `make test` (cached green), then `go test -count=1 -race -tags duckdb_arrow ./internal/store/engine ./internal/store/query ./cmd/prism-store` (PASS) and `make store-integration` (PASS). `make e2e` timed out in `TestPromQLEndToEnd` `composeUp` (10m, docker busy with concurrent buildx) — not attributed to this diff; `promql-e2e` is Docker-gated and standalone per TESTING.md.

Passed: `test:` (`abe1e0b`) before `feat:` (`0c89043`); writer PromQL/`GET /query` use `WithQuery` + live `hot_current`/`hot_prev` ∪ L* (skip `/hot/`); no request-path `ExportHotSnapshot`/`IfStale`; replica corrupt `engine.duckdb` still 200; flush COPY unlocked on snap; `/sql` INSERT into hot is 400.

Failed: DESIGN.md + STORE.md Auto-hot/`QUERY_HOT_ONLY` + stale comments (Gate 1/3); `flushing` comment names `flushTenant` (Gate 4).

Developer follow-up: STORE.md `QUERY_HOT_ONLY`/Auto-hot, CONFIG.md, MEMORY.md, DESIGN.md PromQL/SQL/`hot_only` ADRs, `sql_test.go` writer `/sql` comment, snapshot freshness comment, and `flushing` lock/COPY window comment (no function name). Status `IN_REVIEW`; gates left for the reviewer.
