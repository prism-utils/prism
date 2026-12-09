# Spec: PromQL label matcher pushdown

Status: IN_REVIEW

- **Slug / branch:** `cursor/promql-label-pushdown-a2e2`
- **Owner phase:** developer
- **PLAN phase(s):** store query plane

## 1. Task

Billing Cost trend (`sum(rate(container_cpu_usage_seconds_total{id!="/",namespace="…"}[5m]))` over 24h) is a small aggregation. After 1.0.34 it still OOMs the PromQL sandbox at ~146Mi because DuckDB `ORDER BY`s **every** sample of that metric name, then Go applies `namespace=` / `id!=`. Raising writer RAM is the wrong fix. Push equality (and not-equal) label matchers into SQL so DuckDB only sorts the matching series. Allow the PromQL sandbox a bounded spill (up to its `memory_limit`); keep ad-hoc `/sql` at `max_temp_directory_size='0B'`.

## 2. Scope

- **In scope:** `internal/store/query` PromQL adapter (`buildSelectSQL` + distinct-series SELECT), PromQL sandbox spill flag, tests, MEMORY.md / STORE.md sandbox spill wording.
- **Out of scope:** Raising `PRISM_CACHE_BASELINE_LIMIT_MIB` / writer cgroup; raising SQL queue inflight; `workingDir`; changing `/sql` 0B fail-fast.

## 3. Open questions

- [x] Q: Raise writer RAM for 24h OOM? — A: No. OOM on this query is a bug in the query path.
- [x] Q: Allow PromQL spill? — A: Yes, capped at the sandbox `memory_limit`. `/sql` stays 0B.
- [x] Q: Push regex matchers? — A: No. Equal and not-equal only; regex stays in Go.

## 4. Decision log

- Push `MatchEqual` / `MatchNotEqual` (except `__name__` equal, already a column) via DuckDB `contains(',' || labels || ',', ',' || ? || ',')` with the stored `key="value"` pair as a bound param.
  - ref: Prometheus exposition label block (`k="v",k2="v2"`) — comma-wrap so `namespace=` does not match `pod_namespace=`.
  - perf: DuckDB filters before `ORDER BY`; 24h cadvisor for one namespace is tiny vs cluster-wide.
  - product: Cost trend is a few-second SQLite/DuckDB job, not a 1.5Gi writer.
- PromQL sandbox `AllowTempSpill`: `max_temp_directory_size` = sandbox `memory_limit` (default `256MB` if unset). `/sql` unchanged.
  - ref: docs/MEMORY.md already claimed `/query` can spill; PromQL actually used the 0B SQL sandbox.
  - perf: ORDER BY of a pruned selector can spill instead of fail-fast OOM.
  - product: fail-fast remains for untrusted SQL.

## 5. Acceptance checklist

- [x] `buildSelectSQL` pushes non-name `MatchEqual` and `MatchNotEqual` as bound `contains` predicates
- [x] Regex / name-regex matchers are not pushed
- [x] Distinct-series SELECT uses the same matcher pushdown
- [x] PromQL sandbox may spill up to `memory_limit`; `/sql` stays `0B`
- [x] Tests written first (a `test:` commit precedes implementation) — CONTRIBUTING.md §1
- [x] `make lint test` green locally

## 6. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
