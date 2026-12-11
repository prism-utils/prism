# prism Makefile — the single interface for build/test/lint tasks.
# Every repetitive task lives here so nobody memorizes go incantations.
# See docs/TESTING.md for what each target covers.

BINARY      := prism
BIN_DIR     := bin
PKG         := github.com/prism-utils/prism
CMD         := ./cmd/prism
VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS     := -s -w -X $(PKG)/internal/version.Version=$(VERSION)
GOFLAGS     :=
FUZZTIME    ?= 30s
COMPOSE     := docker compose -f deploy/docker-compose.integration.yml
# Store integration tests link DuckDB (CGO); override the global CGO_ENABLED=0 export.
STORE_TAGS := duckdb_arrow
INTEGRATION_GO_TEST := CGO_ENABLED=1 go test $(GOFLAGS) -tags integration,$(STORE_TAGS) ./test/integration/...

# Static, CGO-free build so the artifact runs on bare metal and in scratch/distroless.
export CGO_ENABLED := 0

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the static binary into ./bin/prism
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD)

.PHONY: test
test: ## Fast tests: unit + golden + fuzz seeds, with the race detector
	CGO_ENABLED=1 go test $(GOFLAGS) -race -tags $(STORE_TAGS) ./...

.PHONY: lint
lint: ## Run golangci-lint (config in .golangci.yml)
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found — https://golangci-lint.run/welcome/install/"; exit 1; }
	CGO_ENABLED=1 golangci-lint run --build-tags $(STORE_TAGS) ./...

.PHONY: tidy
tidy: ## go mod tidy and fail if it produced a diff (CI-safe)
	go mod tidy
	@git diff --exit-code go.mod go.sum || { echo "go.mod/go.sum not tidy — commit the changes"; exit 1; }

.PHONY: cover
cover: ## Coverage report (coverage.txt + coverage.html)
	go test $(GOFLAGS) -coverprofile=coverage.txt -covermode=atomic ./...
	go tool cover -html=coverage.txt -o coverage.html
	@go tool cover -func=coverage.txt | tail -n 1

.PHONY: microbench
microbench: ## Hot-path benchmarks (prints allocs/op and bytes/op)
	go test $(GOFLAGS) -run '^$$' -bench . -benchmem ./...

BENCH_COMPOSE := docker compose -f bench/docker-compose.bench.yml
BENCH_SCALE ?= 1

.PHONY: bench
bench: ## Reproducible prism-store vs ClickHouse benchmark (see bench/README.md)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make bench"; exit 1; }
	CGO_ENABLED=1 go run -tags $(STORE_TAGS) ./bench/cmd/prism-bench --scale $(BENCH_SCALE)

.PHONY: bench-api
bench-api: ## RBAC + HTTP SQL API benchmark profile (see bench/README.md)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make bench-api"; exit 1; }
	CGO_ENABLED=1 go run -tags $(STORE_TAGS) ./bench/cmd/prism-bench --api --scale $(BENCH_SCALE)

.PHONY: bench-api-arrow
bench-api-arrow: ## Arrow transport + RBAC benchmark profile (see bench/README.md)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make bench-api-arrow"; exit 1; }
	CGO_ENABLED=1 go run -tags $(STORE_TAGS) ./bench/cmd/prism-bench --api --arrow --scale $(BENCH_SCALE)

.PHONY: bench-api-arrow-hot
bench-api-arrow-hot: ## Arrow transport + hot-only sandbox benchmark (see bench/README.md)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make bench-api-arrow-hot"; exit 1; }
	CGO_ENABLED=1 go run -tags $(STORE_TAGS) ./bench/cmd/prism-bench --api --arrow --hot-only --scale $(BENCH_SCALE)

.PHONY: fuzz
fuzz: ## Longer fuzz soak (override with FUZZTIME=2m). Runs each Fuzz target it finds.
	@for pkg in $$(go list ./... ); do \
		for fn in $$(go test -list '^Fuzz' $$pkg 2>/dev/null | grep '^Fuzz' || true); do \
			echo ">> $$pkg $$fn"; \
			go test $$pkg -run '^$$' -fuzz "^$$fn$$" -fuzztime=$(FUZZTIME) || exit 1; \
		done; \
	done

.PHONY: store-integration
store-integration: ## Integration tests without compose (store DuckDB smoke; same packages as integration)
	$(INTEGRATION_GO_TEST)

.PHONY: integration
integration: ## Integration layer: compose up -> tagged tests -> down
	@if [ -z "$$(find test/integration -name '*.go' 2>/dev/null)" ]; then \
		echo "integration: no tests under test/integration yet — skipping"; \
	else \
		command -v docker >/dev/null 2>&1 || { echo "docker required for integration tests"; exit 1; }; \
		$(COMPOSE) up -d --wait; \
		trap '$(COMPOSE) down -v' EXIT; \
		$(INTEGRATION_GO_TEST); \
	fi

.PHONY: e2e
e2e: ## End-to-end pipeline tests (build tag: e2e)
	@if [ -z "$$(find test/e2e -name '*.go' 2>/dev/null)" ]; then \
		echo "e2e: no tests under test/e2e yet — skipping"; \
	else \
		CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) ./test/e2e/...; \
	fi

.PHONY: promql-e2e
promql-e2e: ## PromQL end-to-end: real node-exporter -> agent -> store -> PromQL (docker)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make promql-e2e"; exit 1; }
	CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) -run TestPromQLEndToEnd -timeout 20m -v ./test/e2e/...

.PHONY: loki-e2e
loki-e2e: ## Logs end-to-end: agent -> writer store -> read-only reader -> Loki API (docker)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make loki-e2e"; exit 1; }
	CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) -run TestLokiReaderEndToEnd -timeout 20m -v ./test/e2e/...

.PHONY: format-matrix-e2e
format-matrix-e2e: ## Hot×merge format matrix (parquet|duckdb) metrics+logs via /sql (docker)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make format-matrix-e2e"; exit 1; }
	CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) -run TestFormatMatrixHotMergeCombos -timeout 45m -v ./test/e2e/...

.PHONY: agent-duckdb-e2e
agent-duckdb-e2e: ## Agent duckdb encode → store ingest (+ mixed hot) via docker
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make agent-duckdb-e2e"; exit 1; }
	CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) -run TestAgentDuckDBTransferIngest -timeout 45m -v ./test/e2e/...

.PHONY: merge-catalog-e2e
merge-catalog-e2e: ## Merge planner catalog hits, pack dest, corrupt rebuild (docker)
	@command -v docker >/dev/null 2>&1 || { echo "docker required for make merge-catalog-e2e"; exit 1; }
	CGO_ENABLED=1 go test $(GOFLAGS) -tags e2e,$(STORE_TAGS) -run TestMergeCatalogIdleHitsPackAndCorruptRebuild -timeout 20m -v ./test/e2e/...

.PHONY: full-tests
full-tests: lint test integration e2e ## The phase-completion gate: everything
	@echo "full-tests: OK"

.PHONY: golden-update
golden-update: ## Regenerate golden fixtures (REVIEW the diff before committing)
	go test $(GOFLAGS) ./... -update

.PHONY: docker
docker: ## Build the container image (tag: prism:$(VERSION))
	docker build -t prism:$(VERSION) --build-arg VERSION=$(VERSION) .

STORE_DOCKER_CTX := .docker-store-ctx

.PHONY: docker-store
docker-store: ## Build the store release image (tag: prism-store:$(VERSION))
	@rm -rf $(STORE_DOCKER_CTX)
	@mkdir -p $(STORE_DOCKER_CTX)
	CGO_ENABLED=1 go build $(GOFLAGS) -tags $(STORE_TAGS) -trimpath -ldflags "$(LDFLAGS)" -o $(STORE_DOCKER_CTX)/prism-store ./cmd/prism-store
	docker build -f Dockerfile.store.release -t prism-store:$(VERSION) $(STORE_DOCKER_CTX)
	@rm -rf $(STORE_DOCKER_CTX)

ALERT_DOCKER_CTX := .docker-alert-ctx

.PHONY: docker-alert
docker-alert: ## Build the alert release image (tag: prism-alert:$(VERSION))
	@rm -rf $(ALERT_DOCKER_CTX)
	@mkdir -p $(ALERT_DOCKER_CTX)
	CGO_ENABLED=0 go build $(GOFLAGS) -trimpath -ldflags "$(LDFLAGS)" -o $(ALERT_DOCKER_CTX)/prism-alert ./cmd/prism-alert
	docker build -f Dockerfile.alert.release -t prism-alert:$(VERSION) $(ALERT_DOCKER_CTX)
	@rm -rf $(ALERT_DOCKER_CTX)

.PHONY: release-check
release-check: ## Validate .goreleaser.yaml
	goreleaser check

.PHONY: snapshot
snapshot: ## Local dry-run release (builds binaries+images, pushes nothing)
	goreleaser release --snapshot --clean --skip=sign,sbom

.PHONY: release
release: ## Tag-driven release (CI runs this via goreleaser-action; needs a v* tag)
	goreleaser release --clean

DATA_DIR ?= /var/lib/homelab/prism-store
COLD_DIR ?= /data/k8s/prism-store
LIST_FLAG := $(if $(filter 1,$(LIST)),--list,)

.PHONY: diagnostic-segments
diagnostic-segments: ## JSON histogram of tenant store segments (TENANT=ns; LIST=1 for per-file rows)
	@test -n "$(TENANT)" || { echo "TENANT is required (store ns, e.g. user-fqsejat4-apps)"; exit 1; }
	@./diagnostic/segment-histogram.sh --data-dir "$(DATA_DIR)" --cold-dir "$(COLD_DIR)" --tenant "$(TENANT)" $(LIST_FLAG)

.PHONY: clean
clean: ## Remove build + coverage artifacts
	rm -rf $(BIN_DIR) coverage.txt coverage.html
