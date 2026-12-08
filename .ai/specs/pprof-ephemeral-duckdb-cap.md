# Spec: gated pprof listener + ephemeral DuckDB memory cap

Status: READY

- **Slug / branch:** `cursor/pprof-duckdb-mem-519c`
- **Owner phase:** developer
- **PLAN phase(s):** store HTTP + engine DuckDB init

## 1. Task

After the prism-cache writer OOM (1.0.31, ~125k hot series), two store-side gaps
remain: `/debug/pprof` must be available for the next incident but never on the
public ingest/query mux, and `openEphemeralSQL()` currently opens an in-memory
DuckDB with no `memory_limit` / `threads` (DuckDB default ≈ 80% of host RAM) on
top of the already-capped tenant engine.

## 2. Scope

- **In scope:** `cmd/prism-store` pprof env/CLI + dedicated listener;
  `internal/store/pprofhttp`; `internal/store/engine` ephemeral DuckDB SET;
  DESIGN/CONFIG/MEMORY/STORE docs; soak script stress mode; unit tests.
- **Out of scope:** tagging `v1.0.33` (after human merge); public Service
  exposure of pprof (homelab-apps chart); deleting live store data.

## 3. Open questions

- [x] Q: CLI vs env for pprof? — A: both. Env `PRISM_PPROF_ENABLED` /
  `PRISM_PPROF_ADDR` is the k8s path; `-pprof` / `-pprof-addr` override on serve.
- [x] Q: Same DuckDB limit as the engine, or a fraction? — A: **shared budget**.
  `DUCKDB_MEMORY_LIMIT` is engine+one extra instance. Extra gets 1/3 (or
  `PRISM_EPHEMERAL_DUCKDB_MEMORY`, clamped to half). Unset extra still SETs
  `128MB`. A process gate admits one extra instance; extra `/sql` is 429.
- [x] Q: Admin mux? — A: pprof is a third listener, not mixed into public or
  admin planes.

## 4. Decision log

- Dedicated mux + `Listen` on `127.0.0.1:6060` by default, never
  `http.DefaultServeMux` and never the public ServeMux.
  - ref: https://pkg.go.dev/net/http/pprof — pprof handlers are safe on a
    private mux; DefaultServeMux is how they leak onto unexpected ports.
  - perf: idle listener cost is negligible; heap/profile endpoints allocate
    only when hit.
  - product: operators can `kubectl port-forward` to the loopback-bound port
    via the pod network namespace without exposing ingest.

- Shared DuckDB budget: engine 2/3 + extra 1/3 of `DUCKDB_MEMORY_LIMIT`, one
  extra instance at a time.
  - ref: 768Mi × 90% = 691Mi; 205MB+102MB+268MiB ≈ 561Mi.
  - perf: `/sql` COUNT DISTINCT no longer opens a second 307MB DuckDB.
  - product: STRESS soak must finish 15m with no OOMKill. Process RSS stays
    under ~500Mi; cgroup.current may hug the 768Mi limit from reclaimable
    file cache of the admin hostPath copy.

- Soak `STRESS=1` hits snapshot tick + `/sql` COUNT DISTINCT under ingest in
  the existing 768Mi soak pod (copy of admin hot under `/tmp/soak-runs`, never
  live hostPath).
  - ref: `scripts/soak-admin-k8s.sh` on main after #199.
  - perf: reproduces the 1.0.31 overlap without mutating prod data.
  - product: peak RSS is the ship gate for v1.0.33.

## 5. Acceptance checklist

- [x] Public mux has no `/debug/pprof` whether pprof is on or off
- [x] Internal listener is absent when off and serves `/debug/pprof/` when on
- [x] `openEphemeralSQL` applies `memory_limit` + `threads`; test reads
      `SELECT current_setting('memory_limit')`
- [x] Concurrent snapshot + COUNT DISTINCT + ingest stays within RSS/heap caps
- [x] Soak `STRESS=1` 15m in 768Mi; no OOMKill; report served vs rejected `/sql`
      (949s, phase Running, oom_kill=0, RSS peak 498Mi, cgroup.current peak
      767.7Mi from reclaimable hostPath file cache; sql_ok=26 sql_reject=20
      sql_other=14)
- [x] Tests written first (a `test:` commit precedes implementation)
- [x] `make lint test` green locally

## 6. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases**
- [ ] **Gate 3 — Docs & comments match the task and the delivered code**
- [ ] **Gate 4 — Comments are atomic**
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
