# Spec: Wave 1 supply-chain and store hardening

<!--
  This file IS the loop state (see .ai/workflows/feature-loop.md).
-->

Status: IN_REVIEW
<!-- one of: DRAFT | READY | IN_REVIEW | CHANGES_REQUESTED | ALL_OK -->

- **Slug / branch:** `cursor/wave1-prism-hardening-f9b1`
- **Owner phase:** developer
- **PLAN phase(s):** Wave 1 hardening (U13–U16, S22, S23, S55, P33). Wave 2 (P34, P35, P36, S53) is out of scope.

## 1. Task

Close the Wave 1 hardening items: pin vulnerable Go modules and CI tooling, SHA-pin
GitHub Actions, align leftover Debian runtime images with the release trixie
base, fail-close open ingest auth unless a documented dev profile is in use
(and emit `AUTH_MODE=bearer` from the chart when a credential Secret is wired),
turn NetworkPolicy on by default, stop documenting ungated/unimplemented pprof,
and default `METRICS_PER_TENANT` off so cardinality is opt-in.

## 2. Scope

- **In scope:**
  - U13: `go.mod` / `go.sum` pins `google.golang.org/grpc` ≥ v1.83.2 and
    `github.com/apache/thrift` ≥ v0.24.0; `go mod tidy`.
  - U14: CI `golangci-lint` pin in `.github/workflows/ci.yml` v2.12.0 → v2.15.0.
  - U15: SHA-pin every `uses:` in `.github/workflows/ci.yml` and
    `release.yml` (no floating major tags). `actions/checkout` uses
    `34e114876b0b11c390a56381ad16ebd13914f8d5` (# v4.3.1). `actions/setup-go@v5`
    uses its v5 SHA.
  - U16: `Dockerfile.agent.cgo` and `Dockerfile.store.build` runtime `FROM`
    `debian:bookworm-slim` → `debian:trixie-slim` to match release Dockerfiles.
  - S22: process entry fails when `AUTH_MODE` resolves to `none` unless a
    documented dev profile allows it (`AUTH_MODE=none` set explicitly, or
    `PRISM_DEV_PROFILE` in `{dev,test,local,true,1}`). Chart helper emits
    `AUTH_MODE=bearer` when `secrets.existingSecret` is set and `env.authMode`
    is `none`. Explicit `AUTH_MODE=none` keeps working for tests, compose, and
    secret-less helm.
  - S23: `networkPolicy.enabled` default `true` in `prism-store` and
    `prism-alert` values; update golden fixtures.
  - S55: `docs/DESIGN.md` — mark the pprof-behind-flag claim as not
    implemented. Do not add ungated pprof.
  - P33: default `METRICS_PER_TENANT` to `false` in `cmd/prism-store/main.go`
    and chart values; document how to enable; update tests.
- **Out of scope:**
  - P34, P35, P36, S53 (Wave 2).
  - Ungated `/debug/pprof` or any pprof listener.
  - Bumping golang builder images (`golang:1.25-bookworm`) or major GitHub
    Action versions (stay on checkout@v4 / setup-go@v5 / helm@v4 / …).
  - `cla.yml` (not named in U15).

## 3. Open questions  (must be empty/answered before `Status: READY`)

- [x] Q: U13 already on main? — A: Yes (`grpc v1.83.2` in #180, thrift v0.24.0
      via the CVE-2026-43871 pin). Re-assert with existing module tests +
      `go mod tidy`; do not downgrade.
- [x] Q: S22 fail-startup vs chart bearer? — A: Both. Process entry
      (`main`) rejects *unset* `AUTH_MODE` that resolved to `none`. Explicit
      `AUTH_MODE=none` and `PRISM_DEV_PROFILE=dev|test|local` remain the
      documented tests/dev profiles. Helm emits `bearer` when
      `secrets.existingSecret` is set so a credentialed install is not left
      open. `runServe` / unit fixtures keep constructing `authMode: "none"`
      without going through `main`.
- [x] Q: Which setup-go SHA? — A: `actions/setup-go@v5` / `v5.6.0` is
      `40f1582b2485089dde7abd97c1529aa768e1baff`. Other `uses:` in the two
      workflows pin to the current major’s latest patch SHA (no floating
      `@vN`).
- [x] Q: Wave 2 items? — A: Skip P34, P35, P36, S53.

## 4. Decision log  (Decision Protocol — .ai/workflows/feature-loop.md)

- Keep grpc 1.83.2 and thrift 0.24.0 rather than re-pinning older lines:
  - ref: https://github.com/grpc/grpc-go/releases (CVE-2026-84445 floor
    1.83.2 / 1.82.2) and https://issues.apache.org/jira/browse/THRIFT-6084
    (CVE-2026-43871, thrift 0.24.0)
  - perf: no runtime cost; shared Arrow/parquet/gRPC path
  - product: Trivy HIGH gate stays honest (`ignore-unfixed: true`)
- SHA-pin Actions instead of floating majors:
  - ref: https://docs.github.com/en/actions/security-guides/security-hardening-for-github-actions#using-third-party-actions
  - perf: n/a (CI only)
  - product: a moved `@v4` tag cannot silently change the runner
- Trixie runtime for leftover Dockerfiles:
  - ref: existing `Dockerfile.release` / `Dockerfile.store.release` already
    `debian:trixie-slim` (libblkid trixie-security pin)
  - perf: builder stays `golang:1.25-bookworm` (glibc 2.36 binary runs on
    trixie 2.41; reverse skew is the failure mode)
  - product: one Debian family for every image we ship or run in e2e
- Fail unset `AUTH_MODE=none` at process entry; chart bearer when Secret set:
  - ref: OWASP ASVS V3.1 (fail closed on missing auth configuration);
    Kubernetes secretKeyRef pattern already used for `INGEST_TOKEN`
  - perf: one env lookup at start
  - product: compose/e2e already set `AUTH_MODE=none`; a helm install with
    credentials no longer leaves ingest open
- NetworkPolicy default on:
  - ref: Kubernetes NetworkPolicy is deny-unless-allowed once a policy
    selects the pod; empty selectors match all (operators tighten later)
  - perf: n/a
  - product: scrape/ingest still work until selectors are narrowed; the
    resource exists in the default render
- `METRICS_PER_TENANT` default false:
  - ref: Prometheus cardinality guidance — unbounded tenant labels on a
    multi-tenant writer
  - perf: fewer series on the default scrape
  - product: enable with `METRICS_PER_TENANT=true` / `metrics.perTenant: "true"`
- pprof claim is documentation-only:
  - ref: `.ai/specs/memory-observe.md` already marked public pprof out of
    scope; no `net/http/pprof` import on store/agent listeners
  - perf: n/a
  - product: do not add ungated pprof in this wave

## 5. Acceptance checklist  (developer checks these off)

- [x] U13: `go.mod` pins `google.golang.org/grpc` v1.83.2 and
      `github.com/apache/thrift` v0.24.0; `go mod tidy` clean
- [x] U14: `.github/workflows/ci.yml` installs golangci-lint **v2.15.0**
- [x] U15: every `uses:` in `ci.yml` and `release.yml` is SHA-pinned;
      `actions/checkout@34e114876b0b11c390a56381ad16ebd13914f8d5`;
      `actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff`
- [x] U16: `Dockerfile.agent.cgo` and `Dockerfile.store.build` runtime FROM
      `debian:trixie-slim`
- [x] S22: unset `AUTH_MODE` (resolved none) fails process validation;
      explicit `AUTH_MODE=none` and `PRISM_DEV_PROFILE` allow none;
      chart emits bearer when `secrets.existingSecret` is set
- [x] S23: `prism-store` and `prism-alert` `networkPolicy.enabled` default
      true; golden fixtures updated
- [x] S55: `docs/DESIGN.md` no longer claims pprof-behind-flag as
      implemented; no ungated pprof added
- [x] P33: `METRICS_PER_TENANT` defaults false in `main.go` and chart
      values; docs say how to enable; tests updated
- [x] Tests written first (a `test:` commit precedes implementation) — CONTRIBUTING.md §1
- [x] `make lint test` green locally (full-tests N/A: pins, docs, chart
      defaults, process-entry validation; no I/O/encoding/wiring change)

## 6. Mandatory review gates  (reviewer owns — unchecks with a reason on failure)

Definitions live in docs/REVIEW.md ("Mandatory gates"); do not restate them here.

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
