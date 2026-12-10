# Spec: ns_billing_5m materialize + 365d retention

Status: ALL_OK

- **Slug / branch:** `cursor/billing-mat-1y-a2e2`
- **Owner phase:** orchestrator
- **Depends on:** `unified-query-live-hot` (#204, on main)

## 1. Task

Keep 1 year of **namespace-labeled billing gauges** via merge-time (and
flush-time L0) materializations. Raw `RETENTION_DAYS` stays 7. New
`MATERIALIZATION_RETENTION_DAYS` default 365. Do not use `ROLLUP_STEPS`
(labels dropped; PromQL unused).

## 2. Scope

- **In scope:** `internal/store/materialize`, `lifecycle` flush→`materialize.Run`
  DestTier=0, retention walker on `materializations/` by `MAX(bucket)`,
  `MATERIALIZATION_RETENTION_DAYS` in cmd/config/docs, write-new-then-compact,
  tests, STORE.md/CONFIG.md. Fixture YAML `ns_billing_5m` in tests.
- **Out of scope:** helm/site-main (homelab-apps follow-up), PromQL reading
  `mat_*`, raising RAM/inflight, changing ROLLUP_STEPS semantics.

## 3. Open questions

- [x] Q: 10m eligibility — A: flush L0 + `minTier: 0` after HOT_WINDOW=10.
- [x] Q: Schema — A: 5m gauges with `namespace`; never PromQL `rate()` on mats.
- [x] Q: compact order — A: writeItem then compactMatching.

## 4. Decision log

- Materializations not ROLLUP_STEPS:
  - ref: docs/STORE.md rollup vs materialize; PromQL does not read rollups.
  - perf: one row per (bucket, namespace) vs raw samples.
  - product: billing filters `namespace=`.
- Dual retention clocks:
  - ref: STORE.md TickRetention does not age-delete mat parquet today.
  - perf: SSD 1y of gauges, not 1y raw.
  - product: 30d/1y windows need data after raw 7d delete.

## 5. Acceptance checklist

- [x] Test-first commit.
- [x] Flush L0 writes `materializations/ns_billing_5m/*.parquet` (11-col schema).
- [x] Re-merge: live dest mat exists; sources compacted after write.
- [x] 7d raw L0 deleted; mat with bucket 30d ago kept; 400d bucket deleted.
- [x] `/sql` `mat_ns_billing_5m` does not open `tiers/` or `engine.duckdb` on replica.
- [x] Docs CONFIG.md + STORE.md.
- [x] `make lint test` green.

## 6. Mandatory review gates

- [x] **Gate 1 — Follows the guidelines**
- [x] **Gate 2 — Tests cover edge cases**
- [x] **Gate 3 — Docs & comments match**
- [x] **Gate 4 — Comments are atomic**
- [x] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

**Verdict: ALL_OK** (2026-12-10, re-review). APPROVE.

Previous CHANGES_REQUESTED: DESIGN.md ADR was merge-dest-only. `e748a06 docs(store): flush L0 and 365d mat retention in DESIGN ADR` updates Decision (flush L0 + `MATERIALIZATION_RETENTION_DAYS` / `MAX(bucket)`) and Consequences (COPY per merge dest and per flush L0; write-then-compact; skip missing/unreadable/NULL max). STORE.md / CONFIG.md already matched. Gate 3 and the REVIEW.md DESIGN.md item now hold.

Independent Phase 2 review of `5fca88e` → `e748a06` vs `origin/main` (HEAD current; no commits behind).

**TDD:** `5fca88e test(store): …` precedes `84c7a74 feat(store): …`. Test commit adds the `serverConfig` field so loadConfig tests compile (default-365 case is red until feat wires `envInt`); not a missing test-first history.

**Checked vs spec:** flush L0 writes `ns_billing_5m` (`TestTickFlushWritesNsBilling5m` + 11-col `TestNsBilling5mFixtureSchema`); write-then-compact (`TestRunWriteFailureLeavesSourceLive` + existing `TestRunCompactsSourceBasename`); dual retention (`TestTickRetentionKeeps30dMatDeletes400dAnd7dRaw`, no-bucket / compacted-held / unreadable skips); replica `/sql` with corrupt `engine.duckdb` + poison L0 (`TestSQLMatNsBillingReplicaDoesNotOpenEngine`). New comments are atomic (`see docs/STORE.md` is a durable doc pointer).

**Gate 1:** existing `internal/store/materialize` + lifecycle/engine hook; no new component, cycles, panics, or globals. Extra DuckDB takes `duckdbmem.Acquire`. Matches CONTRIBUTING patterns.

**Gate 2:** failure/skip paths above; ephemeral busy (`TestRunBusyWhenEphemeralSlotHeld`); config default 365 + env 180. No `time.Sleep`. `<= 0` clamp is implemented in `NewRunner`/`envInt` and documented; not a blocking gap.

**Gate 3 / checklist:** CONFIG.md, STORE.md, and DESIGN.md ADR now agree (flush L0 + `MATERIALIZATION_RETENTION_DAYS`).

**Gate 4:** new comments describe local intent (flush hook, MAX(bucket) clock, skip-on-stat-error). No file/package/symbol pointers.

**Checks (this worktree, not trusted from developer):**
- `make lint`: golangci-lint v2.15.0, 0 issues (`--build-tags duckdb_arrow`).
- `make test`: `go test -race -tags duckdb_arrow ./...` ok.
- Uncached `-count=1`: `cmd/prism-store`, `internal/store/{lifecycle,materialize,query,engine}` all ok.
- `make full-tests` not run (acceptance is `make lint test`; I/O is `t.TempDir` unit coverage).
- Re-review: docs-only ADR fix; no product-code change since the green lint/test run.
