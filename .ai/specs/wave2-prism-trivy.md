# Spec: Bump gobinary HIGH CVEs (compress, x/net, Go 1.26.11)

Status: IN_REVIEW

- **Slug / branch:** `cursor/wave2-prism-trivy-f9b1`
- **Owner phase:** developer
- **PLAN phase(s):** supply-chain / Trivy HIGH gate (Wave 2)

## 1. Task

homelab-apps monitor-agent copies `ghcr.io/prism-utils/prism:1.0.26`. Trivy
gobinary scan of `/usr/local/bin/prism` fails HIGH on klauspost/compress
v1.18.6 (CVE-2026-63209), golang.org/x/net v0.58.0 (HTTP/2 SETTINGS DoS
CVE-2026-78669), and stdlib crypto/tls ECH DoS CVE-2026-97031 (fixed in
Go 1.26.9+). origin/main `go.mod` still has compress v1.18.6 after PR #191.
Bump the modules and the Go builder/toolchain to the current 1.26.x patch.
Do **not** tag a GitHub release.

## 2. Scope

- **In scope:**
  - `go.mod` / `go.sum`: `github.com/klauspost/compress` ≥ v1.18.7,
    `golang.org/x/net` ≥ v0.60.0 (`go get` at latest, then tidy).
  - Dockerfiles that compile Go: pin builder images to Go 1.26.11
    (`golang:1.26.11`, `golang:1.26.11-bookworm`).
  - `go.mod` `toolchain` and CI/release `go-version` to 1.26.11 so the
    Trivy-scanned gobinary is built with the patched stdlib.
  - Unit tests that pin those floors (test-first).
  - `make lint test` green.
- **Out of scope:**
  - GitHub release / `v*` tag.
  - Homelab image pin (gitops after a later published tag).
  - Wave 1 items already on main (#191).

## 3. Open questions  (must be empty/answered before `Status: READY`)

- [x] Q: compress floor vs latest? — A: Floor is v1.18.7 (CVE-2026-63209).
      `go get` at latest (v1.20.5 as of 2026-11-19). Test asserts ≥ 1.18.7.
- [x] Q: x/net floor vs latest? — A: Floor is v0.60.0 (CVE-2026-78669,
      golang-announce 2026-10-08). `go get` at latest (v0.63.0). Test
      asserts ≥ 0.60.0.
- [x] Q: Which Go patch? — A: Current 1.26.x is **1.26.11** (2026-11-10).
      ECH DoS is fixed in 1.26.9; 1.26.10/1.26.11 add later stdlib CVEs.
      Pin Dockerfiles, `toolchain`, and Actions `go-version` to 1.26.11.
      `golang.org/x/net` v0.63.0 requires `go >= 1.26.0`, so the language
      version becomes `go 1.26.0` (cannot stay on 1.25.0).
- [x] Q: Tag a release? — A: No. PR only.

## 4. Decision log  (Decision Protocol — .ai/workflows/feature-loop.md)

- Bump compress to latest (≥ 1.18.7) rather than ignore CVE in Trivy:
  - ref: https://github.com/advisories/GHSA-259r-337f-4rfw — s2.NewDict
    signed overflow, patched in v1.18.7.
  - perf: compression path unchanged; security-only 1.18.7 plus later
    1.20.x maintenance.
  - product: agent gobinary Trivy HIGH gate stays honest.
- Bump x/net to latest (≥ 0.60.0) rather than ignore CVE in Trivy:
  - ref: https://groups.google.com/g/golang-announce/c/ZPwCyRUuGBs —
    HTTP/2 SETTINGS_INITIAL_WINDOW_SIZE CPU exhaustion, x/net v0.60.0.
  - perf: window-size updates become O(1) instead of O(streams).
  - product: HTTP/2 ingest/query servers are not DoSable this way.
- Pin Go 1.26.11 (not floating `1.26`, not language bump to 1.27):
  - ref: https://groups.google.com/g/golang-announce/c/U2fTuyDJznI
    (1.26.9, CVE-2026-97031) and
    https://go.dev/doc/devel/release (1.26.11 current 1.26 patch).
  - perf: n/a (builder/toolchain only). Keep bookworm builders so CGO
    binaries still link glibc 2.36 and load on trixie.
  - product: the scanned `/usr/local/bin/prism` stdlib is the patched
    1.26.11 set. Release.yml `go-version` must match because Trivy
    scans the GoReleaser/setup-go binary, not the Dockerfile builder
    for `Dockerfile.release`. `go 1.26.0` is required by x/net v0.63.0.

## 5. Acceptance checklist  (developer checks these off)

- [x] go.mod pins klauspost/compress ≥ v1.18.7
- [x] go.mod pins golang.org/x/net ≥ v0.60.0
- [x] Dockerfiles, toolchain, and CI/release go-version pin Go 1.26.11
- [x] Tests assert those pins (test-first commit)
- [x] Tests written first (a `test:` commit precedes implementation) — CONTRIBUTING.md §1
- [x] `make lint test` green locally (full-tests N/A: module/toolchain pin only)

## 6. Mandatory review gates  (reviewer owns — unchecks with a reason on failure)

Definitions live in docs/REVIEW.md ("Mandatory gates"); do not restate them here.

- [ ] **Gate 1 — Follows the guidelines** (CONTRIBUTING.md + DESIGN.md)
- [ ] **Gate 2 — Tests cover edge cases** (TESTING.md: failure paths, boundaries, empty/oversized, cancellation, Validate rejection)
- [ ] **Gate 3 — Docs & comments match the task and the delivered code** (no drift)
- [ ] **Gate 4 — Comments are atomic** — none reference another code location (CONTRIBUTING.md §3.8)
- [ ] Full docs/REVIEW.md checklist passes

## 7. Reviewer notes

_(empty until first review)_
