# Council vote: P0 live writer PromQL + P1a HOT_WINDOW=10

Voter: council. Reviewed 8d36789 (`v1.0.36` / `origin/main`): PromQL
`ExportHotSnapshotIfStale`, `openTenant` / `flushTenant`, structured
`GET /query` live union, replica `/sql` file-only, helm `hotWindowMinutes: 1440`.
No product code changed.

## Vote A — P0 live writer PromQL, no request-path COPY, replica file-only

**YES** — `1.0.36` still COPYs hot on the writer request path; in-process query-conn `SELECT` of live `hot_current`/`hot_prev` ∪ overlapping L* is DuckDB-legal and already the structured `/query` shape.

## Vote B — P1a helm HOT_WINDOW 1440→10 on prism-cache AND prism-proxy

**YES** — independent of P0: store default is already 10m; homelab 1440 is the 768Mi COPY/hot-RAM problem on current `1.0.36`, and proxy must match for prune fallback.

## Blockers if NO

None. Both ship-now.

## Implementer traps

### Flush RENAME

`flushTenant` today holds `te.mu` exclusive for the **whole** function, including L0 `COPY` (`engine.go`). P0 must shrink that to DDL only:

1. `DROP hot_prev` + `ALTER TABLE hot_current RENAME TO hot_prev` + recreate `hot_current` — exclusive.
2. `COPY` L0 from `hot_prev` — **unlocked** (ingest + query conns may run).
3. `DROP hot_prev` + `SyncAfterChangeRoots` — exclusive around the DROP; catalog sync after the file exists.

`ALTER … RENAME` vs an open query conn is a DuckDB catalog/transaction conflict, not MVCC-safe DDL. Query must retry that class of error. Do not switch to INSERT/DELETE ping-pong unless `-race` FlushDue×PromQL fails.

Do not hold the ingest `te.db` conn across the unlocked COPY (that is still `MaxOpenConns=1` and would block ingest). Snapshot already uses `te.snap` for this reason.

### Double-count hot + snapshot

Writer live union is `hot_current` ∪ `hot_prev` ∪ overlapping **tier** files. Structured `Builder` already `continue`s any source whose path contains `/hot/` (`query.go`). PromQL must do the same.

- **Do not** `UNION` live hot tables with `hot/current.parquet` / `hot/current.duckdb` on the writer. That is the same rows twice. Homelab writers use `HOT_SEGMENT_FORMAT=duckdb`.
- **Do not** glob `tiers/L0` during the unlocked COPY window. Catalog listing before `SyncAfterChangeRoots` omits the new L0 while `hot_prev` still holds those rows (correct). A disk rebuild/glob of the new L0 **before** `DROP hot_prev` double-counts. Fallback `scanMetricsFiles` is the footgun.
- Replica stays on ticker `hot/current.*` only (plus overlapping L*). It will lag live ingest by up to `HOT_SNAPSHOT_SECONDS`; that is intended, not a bug to “fix” by opening the engine.

### MaxOpenConns

`openTenant` opens **two** `sql.DB` handles on **one** `duckdb.Connector`: `db` (ingest) and `snap`, each `SetMaxOpenConns(1)`. Comment: pooling across conns lets a reader observe a catalog snapshot from before a committed write.

P0 adds a third handle (`query`) on the **same** Connector, also `MaxOpenConns=1`. In-process multi-conn is OK (DuckDB concurrency). 

- Do **not** raise `MaxOpenConns` on any handle.
- Do **not** scan PromQL/`GET /query` on `te.db` (`WithRead` today occupies the ingest conn for the whole query).
- Do **not** open a **second process** or a second `NewConnector` on `engine.duckdb`.
- Writer PromQL must not open an extra `:memory:` DuckDB instance (MEMORY.md: no extra instance on writer PromQL). `/sql` ATTACH-from-`:memory:` is the existing extra instance and stays behind the ephemeral semaphore; that is `/sql` only.

### Replica `engine.duckdb`

DuckDB: many connections in **one process**, not a second process. `prism-proxy` is `RUN_JOBS=false` on a shared data dir; the writer holds the file lock. `TestSQLReadReplicaServesHotParquetWithoutEngine` corrupts `engine.duckdb` to prove the replica never opens it.

- Gate live tables on `RunJobs`. `!RunJobs` → ticker snapshot file sandbox only (today’s PromQL/`/sql` path minus `ExportHotSnapshotIfStale`).
- Never `openTenant` / `WithQuery` / `ATTACH engine.duckdb` when `RunJobs=false`.
- `GET /{ns}/query` today calls `WithRead` → `open()` → `engine.duckdb`. That is already unsafe on a replica. P0 `WithQuery` is **writer-only**; replica `/query` must stay file-only or not open the engine. Do not “unify” replica onto live tables (spec Q already closed: No).

### P1a extras (helm, not image)

- `prism-cache` gitops does **not** pin `hotWindowMinutes`; chart default 10 takes effect on writers once the chart rolls.
- `prism-proxy` gitops **dev and prod overlay `hotWindowMinutes: 1440`** (“MUST match writer”). Chart-only P1a does **not** move the proxy in cluster until that overlay is 10. Leave it 1440 and stats-missing prune can treat 24h as in-hot and skip L0.
- Update `prism-cache-chart.test.ts` and `prism-proxy-chart.test.ts` (they assert `"1440"`). `live-demo` is out of P1a scope and still 1440.
- First flush after 1440→10: `min(hot_current.ts)+10m` is already due; one L0 COPY of the existing (up to 24h) buffer, then 10m windows. Same size as today’s snapshot COPY; after that, COPY/live hot is ~10m even on `1.0.36`.
- Do not set `MATERIALIZATIONS_FILE` in this slice (P1b; store 1.0.36 lacks dual retention / flush-time mat).
