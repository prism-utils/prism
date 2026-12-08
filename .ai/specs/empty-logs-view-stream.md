# Spec: empty logs view includes stream (and metric keep)

Status: IN_REVIEW

- **Slug / branch:** `cursor/grafana-canary-parquet-519c`
- **Owner phase:** developer
- **PLAN phase(s):** store query + prometheus parser

## 1. Task

Grafana canary #1019 (prism-sql HTTP 400 on "Log volume over time") and #1020
(empty Loki raw logs) share one chain: unbounded kubelet/cAdvisor scrape into
the admin tenant wedged ingest so last-hour `logs_raw` is empty; the empty
relation omits `stream`, so dashboard SQL Binder-Errors (400) instead of
returning zero rows. This is not #933 (0-byte parquet / SkipOpen): live files
are valid DuckDB. Fix the empty relation schema and add a prometheus parser
keep-list so kubelet scrapes can be bounded when re-enabled.

## 2. Scope

- **In scope:** `emptyLogsViewSQL`, `emptyLokiLogsViewSQL`; prometheus parser
  `keep`; tests for Grafana volume SQL on empty tenant/window.
- **Out of scope:** deleting tenant hostPath data; monitor-agent image pin in
  homelab; kubelet scrape wiring (homelab-apps).

## 3. Open questions

- [x] Q: SkipOpen / unusable parquet? — A: No. Prod files are valid DuckDB;
  SkipOpen only drops size&lt;8 or unknown magic.
- [x] Q: Federate from kube-prometheus Prometheus? — A: No. Prometheus STS is
  gone; endpoints empty. Drop kubelet scrape in apps; keep-list is the
  re-enable path.

## 4. Decision log

- Empty view columns include `stream` and `job`.
  - ref: https://duckdb.org/docs/sql/query_syntax/from.html — Binder-Error on
    missing column vs empty result.
  - perf: one extra NULL column on the empty relation only.
  - product: last-hour Grafana SQL is 200 empty, not 400, matching Loki.
- Parser `keep` is exact metric names, empty = keep all.
  - ref: https://prometheus.io/docs/instrumenting/exposition_formats/
  - perf: drops cadvisor cardinality before parquet encode.
  - product: kubelet scrape can be re-enabled without flooding the writer.

## 5. Acceptance checklist

- [x] Empty-tenant Grafana volume SQL (`coalesce(stream,'') ~ …`) returns HTTP 200 and zero rows
- [x] Last-hour window with no files in range returns HTTP 200 (not 400)
- [x] Loki empty tenant `{job="prism", stream=~".*"}` stays HTTP 200 empty
- [x] Loki last-hour Grafana raw-logs matcher with stalled ingest is HTTP 200 empty (`result:[]`)
- [x] Prometheus parser `keep` retains only listed `__name__` values
- [x] Empty `keep` still parses every sample
- [x] Tests written first (a `test:` commit precedes implementation)
- [x] `make lint test` green locally

## 6. Mandatory review gates

- [ ] **Gate 1 — Follows the guidelines**
- [ ] **Gate 2 — Tests cover edge cases**
- [ ] **Gate 3 — Docs & comments match**
- [ ] **Gate 4 — Comments are atomic**
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
