# Council vote: P1b flush-time ns_billing_5m + MATERIALIZATION_RETENTION_DAYS=365

Voter: council. Reviewed `billing-mat-retention.md` (READY), STORE.md
materialize/retention/lifecycle, `internal/store/materialize`,
`lifecycle.runMaterialize` / `TickRetention`, `engine.flushTenant` /
`maybeFlushDue`, MEMORY.md extra-instance budget, and vote-p0-p1a.md
(P1b explicitly deferred until dual retention + flush-time mat exist).
No product code changed.

## Vote — ship flush-time ns_billing_5m + MATERIALIZATION_RETENTION_DAYS=365 now

**YES** — merge-time-only cannot keep 1y namespace gauges after raw 7d
delete, and TickRetention does not age-delete `materializations/` today.

STORE.md: unmerged L0 older than `RETENTION_DAYS` is deleted even if it
never compacted. `runMaterialize` is merge-only; a quiet tenant’s single
L0 never becomes a merge dest. Flush L0 + `minTier: 0` is the only hook
that writes `ns_billing_5m` before that delete. `ROLLUP_STEPS` drops
labels and PromQL/`/sql` do not read those files — wrong artifact for
`namespace=` billing. Dual clock (raw 7d overlay, mat default 365) keeps
one row per (bucket, namespace) on SSD instead of 1y raw. Empty
`MATERIALIZATIONS_FILE` stays a no-op; 365d is inert until YAML is set.
Helm/site-main stay a follow-up (same deferral as vote-p0-p1a).

## Blockers if NO

None. Ship-now in prism (tests + walker + flush hook + docs). Do not
enable `MATERIALIZATIONS_FILE` in helm in this slice.

## Implementer traps

### Flush hook is `flushTenant`, not only `TickFlush`

`Engine.FlushDue` and ingest `maybeFlushDue` both call `flushTenant`.
Lifecycle `TickFlush` only sees the ticker path. If materialize runs
only after `FlushDue()` in the ticker, ingest-path L0s skip the mat
until a later L0→L1 merge — and STORE.md still deletes unmerged L0 at
raw retention. Call `materialize.Run` DestTier=0 for **every** successful
L0 rename (empty `SourcePaths`; no compact on flush). `RUN_JOBS=false`
must still no-op.

Homelab writers use `MERGE_SEGMENT_FORMAT=duckdb`. Bind dest by payload
magic (ATTACH READ_ONLY + `metrics` table), same as merge-time DuckDB
dests. Do not `read_parquet` the L0 `.duckdb`.

Do not hold `te.mu` or the ingest conn across the materialize COPY.
Flush already unlocked L0 COPY; mat is a second pass on the durable dest
path after `SyncAfterChangeRoots`.

### Write dest, then compact sources

`materialize.Run` today calls `compactMatching` **before** `writeItem`.
A failed dest COPY after source mats are marked `.compacted` is a billing
hole. Spec order: `writeItem` then `compactMatching`. Never compact the
dest basename. Re-merge: live dest mat exists; source mats compacted
after the dest file is renamed into place. Update
`TestRunCompactsSourceBasename` so a forced dest-SQL failure leaves
source mats live.

### `MAX(bucket)` walker must not impersonate rollup corrupt-delete

`deleteExpiredRollups` deletes empty/unreadable files (`MAX(bucket)`
NULL / error). Materializations are **arbitrary schema** (`last_events`
has no `bucket`). Applying the rollup rule to `materializations/*`
wipes non-billing mats every hour.

- Delete only when `MAX(bucket)` is a real timestamp **strictly before**
  `now − MATERIALIZATION_RETENTION_DAYS`.
- Missing column / unreadable / NULL → log + **skip** (do not unlink).
- Skip `.compacted` held files (same grace as
  `TestTickRetentionLeavesCompactedHeldSegment`).
- `MATERIALIZATION_RETENTION_DAYS <= 0` → default 365, not cutoff=now
  (mirror `RetentionDays <= 0` → 15).
- Do not change store `RETENTION_DAYS` default (15). Homelab raw 7 is
  overlay. Spec “stays 7” is not a prism default bump.

365d is the first cap on today’s unbounded mat leak. That default
applies to every name once YAML is on; billing gauges are tiny.
`last_events`-shaped rows for 1y are an operator cost, not a reason to
block the knob.

### 11-col gauges — no `rate()` in SQL or at query

Pin the fixture YAML columns in tests (11 cols). Product shape matches
site-main `TenantResourcePoint` + `namespace` + `bucket`:

`bucket`, `namespace`, `pod_count`, `cpu_request_millis`,
`cpu_usage_millis`, `memory_request_bytes`, `memory_usage_bytes`,
`pvc_capacity_bytes`, `pvc_used_bytes`, `network_rx_bytes_per_sec`,
`network_tx_bytes_per_sec`.

SQL reads `merge_output` (flush L0 / merge dest). Emit **gauges** via
`time_bucket(INTERVAL '5 minutes', ts)` + `GROUP BY namespace`. Do not
call PromQL `rate()` inside the YAML. Consumers must not `rate()` mats
(counters already reduced). `cpu_usage_millis` is a 5m usage gauge, not
`container_cpu_usage_seconds_total`.

`minTier: 0` so flush L0 and later L0→L1 re-merge both run. Do not
raise `ROLLUP_STEPS` semantics; do not teach PromQL to read `mat_*`.

### 768Mi extra DuckDB

MEMORY.md: at most **one** extra instance (1/3 of `DUCKDB_MEMORY_LIMIT`,
768Mi → ~102MB). `materialize.Run` opens a `:memory:` connector today
and is **not** on the ephemeral gate. Flush-time must take that gate
(same slot as merge/rollup/`/sql`) so flush cannot stack with `/sql`.
Release before return. 10m L0 `GROUP BY namespace` is small; do not
raise RAM/inflight. Runtime SQL errors log + skip the name; flush still
succeeds.

### Replica `/sql` and disk

`mat_ns_billing_5m` is the existing `mat_<name>` bind: live files under
`materializations/ns_billing_5m/` only. Replica test must prove no
`tiers/` glob and no `engine.duckdb` open (corrupt-engine pattern).
`QUERY_HOT_ONLY` does not hide `mat_*`. Materializations stay on
`DATA_DIR` (not `COLD_DATA_DIR` byte-copy). `TenantOnDiskBytes` already
walks the tenant root; STORE.md metering text still lists only
tiers/rollups/hot/engine — fix the sentence so 1y mats are visible in
`/stats`.

### Out of this slice

No helm `MATERIALIZATIONS_FILE` (test fixture YAML only). No site-main
billing SQL. No PromQL-over-mats. No `RETENTION_DAYS` default change.
No flush-time rollups.
