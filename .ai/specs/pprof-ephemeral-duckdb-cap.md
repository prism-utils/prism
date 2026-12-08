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
- [x] Q: Same DuckDB limit as the engine, or a fraction? — A: same configured
  `MemoryLimit` and `Threads`. If `MemoryLimit` is unset, ephemeral still SETs
  `128MB` (never inherit 80% host RAM). Engine `openTenant` unset behavior is
  unchanged.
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

- Ephemeral SQL DuckDB honors engine `Config.MemoryLimit` / `Threads`.
  - ref: DuckDB `SET memory_limit` / `current_setting('memory_limit')`;
    `docs/MEMORY.md` already claims every instance honors `DUCKDB_MEMORY_LIMIT`.
  - perf: COUNT DISTINCT / parquet DISTINCT no longer open a second 80%-RAM
    database beside the 307MB engine.
  - product: matches the writer cgroup model (768Mi / 307MB DuckDB).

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
- [x] Soak script `STRESS=1` mode; 768Mi run on sunset-prod, peak reported
      (cgroup peak 767.7Mi / RSS 460Mi / OOMKilled 202s — `/sql` COUNT DISTINCT
      is a second 307MB DuckDB on top of the engine in a 768Mi cgroup)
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
