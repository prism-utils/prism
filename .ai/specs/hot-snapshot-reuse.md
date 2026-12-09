# Spec: Reuse a fresh hot snapshot on PromQL / SQL (24h billing)

Status: IN_REVIEW

- **Slug / branch:** `cursor/hot-snapshot-reuse-a2e2`
- **Owner phase:** developer
- **PLAN phase(s):** Store query / engine — hot snapshot on the read path

## 1. Task

A 24h Cost trend `sum(rate(...))` against one tenant namespace is a tiny DuckDB
filter. On the admin writer it still takes ~17–26s per `query_range` and used
to OOM. That is a bad signal, not a capacity problem: every PromQL/`/sql` on a
writer copies all of `hot_current` into `hot/current.*` before the sandbox
opens. With `SQL_API_MAX_INFLIGHT=1`, nine billing range queries do **nine**
full copies (singleflight only helps overlapping callers). The 15s snapshot
ticker already published a file. Skip the per-request COPY when the last
successful export for that tenant is younger than `HOT_SNAPSHOT_SECONDS`.

## 2. Scope

- **In scope:**
  - `Engine.ExportHotSnapshotIfStale` — no-op when last export age `< HotSnapshotReuse`
  - PromQL and `/sql` writer paths call IfStale instead of always exporting
  - `engine.Config.HotSnapshotReuse` wired from `HOT_SNAPSHOT_SECONDS` (default 15s)
  - ticker / `ExportHotSnapshot` still always rewrite (force)
  - tests: sequential IfStale coalesces to one COPY; clock past reuse re-exports; force ignores freshness
  - `docs/STORE.md` + `docs/CONFIG.md` — per-request export is reuse-gated
- **Out of scope:**
  - raising writer RAM / inflight / AbortSignal
  - serializing site-main's nine range queries
  - changing snapshot pin hardlink/copy
  - changing PromQL matcher pushdown (already in 1.0.35)

## 3. Open questions

- [x] Q: Skip in `ExportHotSnapshot` itself (also the ticker)? — A: No. Ticker
      and retention must rewrite. New `IfStale` for the read path only.
- [x] Q: File mtime vs in-memory last-export? — A: In-memory `clock()` timestamp
      so tests do not depend on filesystem mtime vs fake clocks. First query
      after process start still exports once if the ticker has not run in-process.
- [x] Q: New env var? — A: No. Reuse window is `HOT_SNAPSHOT_SECONDS` (the
      documented freshness bound). Zero `HotSnapshotReuse` keeps always-export
      (unit tests that construct Engine without the field).

## 4. Decision log

- Per-request COPY only when the last export is older than the ticker interval:
  - ref: https://github.com/prometheus/prometheus/blob/main/tsdb/docs/usage.md —
    Prometheus `query_range` obtains a Querier over already-committed Head/WAL;
    it does not `Snapshot()` the TSDB on every API request. `DB.Snapshot` is an
    explicit admin operation.
  - perf: admin `hot_current` is tens of MiB and ~125k series; COPY+ATTACH is
    the dominant per-PromQL cost (logged in hot-snapshot-export-singleflight).
    Nine serial billing queries drop from ~9 copies to 1, so the DuckDB scan of
    a namespace-filtered 24h `sum(rate)` can finish in seconds on 768Mi.
  - product: freshness stays the documented 15s ticker bound. Billing 24h step
    is ~864s; Grafana already accepted ticker staleness on replicas
    (`RUN_JOBS=false`). OOM/20s on this query is a bug, not a RAM raise.

## 5. Acceptance checklist

- [x] `ExportHotSnapshotIfStale` skips COPY when last export age `< HotSnapshotReuse`
- [x] Second IfStale after advancing the clock past reuse performs a new COPY
- [x] `ExportHotSnapshot` (ticker/force) still COPY even when the snapshot is fresh
- [x] PromQL and `/sql` writer handlers call IfStale
- [x] `cmd/prism-store` sets `HotSnapshotReuse` from `HOT_SNAPSHOT_SECONDS`
- [x] STORE.md / CONFIG.md describe reuse on the read path
- [x] Tests written first (a `test:` commit precedes implementation)
- [x] `make lint test` green locally

## 6. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
