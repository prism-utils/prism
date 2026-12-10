# Spec: ns_billing_5m materialize + 365d retention

Status: IN_REVIEW

- **Slug / branch:** `cursor/billing-mat-1y-a2e2`
- **Owner phase:** reviewer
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

- [ ] **Gate 1 — Follows the guidelines**
- [ ] **Gate 2 — Tests cover edge cases**
- [ ] **Gate 3 — Docs & comments match**
- [ ] **Gate 4 — Comments are atomic**
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
