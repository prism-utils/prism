# Spec: Bound ingest-limit memory at ~125k hot series

Status: IN_REVIEW

- **Slug / branch:** `cursor/oom-hot-series-519c`
- **Owner phase:** developer
- **PLAN phase(s):** store ingest limits (follow-up to v1.0.31 / #198)

## 1. Task

v1.0.31 OOM-killed the admin `prism-cache` writer (768Mi cgroup, GOMEMLIMIT 268MiB, DuckDB 307MB) while `MAX_SERIES_PER_TENANT=250000` was set. Prod evidence: two exit-137s on 1.0.31 after 37m of 1.0.30 at rst=0 on the same budget. Root-cause (do not guess): `CachedHotSeries` / `hotSeriesKeysUncached` materializes every distinct (`__name__`, labels) key as a Go `map[string]struct{}` (admin hot ≈ 125k series) on top of DuckDB's DISTINCT scan and `io.ReadAll` of the ingest body. Fix so memory stays bounded: cache a **count**, never the key set; stream/spill the body with a size cap instead of `ReadAll`; skip all limit work when both limits are 0. Regression test/benchmark at ~125k series. Stop for review; no merge.

## 2. Scope

- **In scope:** `internal/store/engine/series.go` (+ tests), `internal/store/ingest/{quota,handler,flight}.go` (+ quota tests), STORE.md / CONFIG.md wording for the count-based cap.
- **Out of scope:** raising pod memory; gitops limit values; pprof HTTP endpoint; changing DuckDB's own `memory_limit`.

## 3. Open questions

- [x] Q: Is the cost in the enabled path or in 1.0.31 even with limits unset? — A: Empirically the enabled path. Admin snapshot `hot/current.duckdb` has **125319** distinct series and **31.7 MiB** of key string payload. `git diff v1.0.30..v1.0.31` is only the quota feature. Same 125k seed + one small ingest: **limits on** `+19.3 MiB` Go heap (CachedHotSeries map); **limits unset** `+16 KiB`. After the count-based fix, limits-on is `+24 KiB`. 1.0.31 with both limits 0 does not take the key-set path.
- [x] Q: Keep mixed-window behavior (known series land, only overflowing **new** series drop)? — A: Yes. Implement with DuckDB `EXCEPT` / `LIMIT remaining` against `hot_current`, not a Go key set.

## 4. Decision log

- Cache `COUNT(DISTINCT __name__, labels)` with the existing 30s TTL, not `map[string]struct{}`.
  - ref: https://duckdb.org/docs/stable/sql/query_syntax/select — `COUNT(*) FROM (SELECT DISTINCT …)` is a hash aggregate; it does not export 125k Go strings.
  - perf: 125k Go keys (name + `\x1f` + labels JSON) plus map overhead is tens of MiB on the Go heap **on top of** DuckDB 307MB and GOMEMLIMIT 268MiB. A single int64 is bounded.
  - product: flood brake still drops only new series over the cap; same 429 / mixed-window semantics.
- Spill the HTTP body to a temp file (already capped by `MaxBytesReader`) instead of `io.ReadAll` when any limit is > 0.
  - ref: Go `io.ReadAll` holds the whole window in heap for the request lifetime; file-backed `read_parquet` is how the engine already peeks windows.
  - perf: o11y windows are small vs 125k keys, but ReadAll + key set + DuckDB is what broke 768Mi.
  - product: `0` limits still stream; no quota work at all.
- Filter overflowing windows in SQL (`existing ∪ first remaining new`) instead of `WHERE key IN (…125k literals…)`.
  - ref: DuckDB `EXCEPT` + `LIMIT` over parquet + `hot_current`.
  - perf: SQL IN-list of keep keys is another unbounded string explosion.
  - product: same mixed-window contract as handler_quota_test.go.
- Skip `EXCEPT` against `hot_current` when `remaining >= WindowDistinctCount` (parquet-only). Under the admin cap (~125k of 250k) every o11y window fits even if every series is new.
  - ref: DuckDB `EXCEPT` still scans the full hot table; that is the RSS gap beyond the Go heap.
  - perf: COUNT DISTINCT of the parquet window is small; EXCEPT against 4.1G `hot_current` is not.
  - product: mixed-window 429 path still EXCEPT+filter when remaining < windowN.
- Singleflight the COUNT DISTINCT refresh (TTL 30s). Log `hot series count refresh` with duration. Never per ingest, never overlapping itself.
  - ref: `golang.org/x/sync/singleflight` already used for snapshot export.
  - perf: concurrent ingest+snapshot must not run two full-hot COUNT scans inside the 307MB DuckDB budget.
  - product: cache may overestimate for up to TTL via `NoteSeriesCount`; that is conservative.

## 5. Acceptance checklist  (developer checks these off)

- [x] `HotSeriesCount` is `COUNT DISTINCT` (does not materialize keys)
- [x] Ingest series filter does not retain a Go set of hot keys
- [x] HTTP ingest does not `io.ReadAll` the body when limits are 0, and spills rather than buffering when limits are set
- [x] Mixed-window / 429 / bytes-bucket tests still pass
- [x] Regression test or benchmark asserts bounded Go heap at ~125k hot series
- [x] Tests written first (a `test:` commit precedes implementation) — CONTRIBUTING.md §1
- [x] `make lint test` green locally (+ `make full-tests` if I/O/encoding/wiring touched)
- [x] Under-cap ingest does not log `hot series except`; COUNT DISTINCT refresh is once per TTL (singleflight)
- [ ] 768Mi cgroup soak vs admin hot copy: 1.0.30 / 1.0.31+limits / #199+limits; #199 peak RSS within ~10% of 1.0.30, no upward trend

## 6. Mandatory review gates  (reviewer owns — unchecks with a reason on failure)

Definitions live in docs/REVIEW.md ("Mandatory gates"); do not restate them here.

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
