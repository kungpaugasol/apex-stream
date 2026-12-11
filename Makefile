.PHONY: check test-e2e proto up down reset observe bench bench-smoke chaos bench-compare test-chaos test-failure chaos-vet chaos-lint bench3 benchcmp bench-vs-baseline

# Pin the protobuf Go generator so regenerated code is reproducible.
PROTOC ?= protoc
PROTOC_GEN_GO_VERSION ?= v1.36.12
PROTO_MODULE ?= github.com/kungpaugasol/apex-stream
PROTO_FILES := $(shell find proto -name '*.proto')

# Phase 2 stack lives in deploy/. The project name is pinned in the compose file
# so scripts can address services by name regardless of the working directory.
COMPOSE ?= docker compose
COMPOSE_FILE ?= deploy/compose.yaml
COMPOSE_CMD = $(COMPOSE) -f $(COMPOSE_FILE)
BENCH = deploy/bench/run.sh

check:
	go mod tidy
	go fmt ./...
	go vet ./...
	go vet -tags chaos ./tests/...
	go test ./...

test-e2e:
	go test ./tests/... -count=1 -v -timeout 15m

# Regenerate the protobuf bindings with a pinned protoc-gen-go.
proto:
	GOBIN="$$(go env GOPATH)/bin" go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	PATH="$$(go env GOPATH)/bin:$$PATH" $(PROTOC) \
		--proto_path=. \
		--go_out=. \
		--go_opt=module=$(PROTO_MODULE) \
		$(PROTO_FILES)

# --- Phase 2: one-command reproducible stack ------------------------------

# Bring up the always-on stack and observability. Ingest + loadgen are in the
# `bench` profile and start with the bench targets, because they need a feed.
up:
	$(COMPOSE_CMD) up -d --build

# Stop everything, keep volumes (fast restart).
down:
	$(COMPOSE_CMD) --profile bench down --remove-orphans

# Stop everything and drop volumes. Required after ClickHouse schema changes and
# before a comparison run that must start from an empty Kafka topic.
reset:
	$(COMPOSE_CMD) --profile bench down --volumes --remove-orphans

# Print the endpoints a reviewer needs. Nothing is opened automatically.
observe:
	@printf '%s\n' \
		'Grafana:    http://localhost:3000  (admin / admin)' \
		'Prometheus: http://localhost:9090' \
		'Toxiproxy:  http://localhost:8474' \
		'' \
		'Grafana auto-provisions the "Apex Stream" dashboard.' \
		'Run `make bench-smoke` or `make bench` to drive load.'

# Full bench: 2000 records/s for 120s (240k events), clean volumes, summary in
# deploy/bench/results/. Override with APEX_BENCH_RATE/DURATION/COUNT.
bench:
	APEX_BENCH_MODE=full $(BENCH)

# 20s smoke bench for quick iteration and CI-like checks.
bench-smoke:
	APEX_BENCH_MODE=smoke $(BENCH)

# Run a bench under a named Toxiproxy scenario. Examples:
#   make chaos SCENARIO=kafka-latency
#   make chaos SCENARIO=redis-down APEX_BENCH_MODE=smoke
# Scenarios are listed in deploy/chaos/scenarios/.
chaos:
	@test -n "$(SCENARIO)" || { \
		echo "usage: make chaos SCENARIO=<name>"; \
		echo "scenarios: $$(ls deploy/chaos/scenarios | sed 's/\.sh$$//' | tr '\n' ' ')"; \
		exit 2; \
	}
	SCENARIO="$(SCENARIO)" APEX_BENCH_MODE="$${APEX_BENCH_MODE:-full}" $(BENCH)

# Compare the two most recent summaries (or pass two result paths as ARGS).
bench-compare:
	deploy/bench/compare.sh $(ARGS)

# Run every recoverable chaos scenario in smoke mode and assert recovery plus
# zero reconciliation loss. Destructive Kafka-link scenarios stay manual.
test-chaos:
	deploy/chaos/test.sh

# --- Phase 4: YAML-driven failure injection ------------------------------

# Compile the chaos-tagged suite without running it. Part of `make check`, so
# the excluded suite cannot rot.
chaos-vet:
	go vet -tags chaos ./tests/...

# Lint the chaos-tagged suite separately; the default golangci-lint run ignores
# build-tagged files.
chaos-lint:
	golangci-lint run --build-tags chaos ./tests/...

# Drive the full failure suite: YAML timelines, invariant assertions with the
# scenario deadlines, and reconciliation. Needs Docker and is deliberately not
# part of PR CI. Narrow it with APEX_CHAOS_SCENARIOS=redis-down,poison.
test-failure:
	APEX_CHAOS=1 go test -tags chaos ./tests -run TestFailureInjection -count=1 -v -timeout 45m

# --- Phase 3: deterministic loadgen + manifests --------------------------

# Run one deterministic scenario (default bench/scenarios/baseline.yaml). The
# run writes bench/results/<ts>-<scenario>/manifest.json and summary.md.
# Pass a scenario name or explicit path: make bench3 ARGS=burst
bench3:
	scripts/bench.sh $(ARGS)

# Compare two manifest.json files (or run directories).
benchcmp:
	go run ./cmd/benchcmp $(ARGS)

# Compare one run against the committed reference manifest in docs/benchmarks.
# Pass a manifest path or a run directory: make bench-vs-baseline ARGS=bench/results/<run>
bench-vs-baseline:
	@test -n "$(ARGS)" || { \
		echo "usage: make bench-vs-baseline ARGS=bench/results/<timestamp>-<scenario>"; \
		exit 2; \
	}
	go run ./cmd/benchcmp docs/benchmarks/baseline/manifest.json $(ARGS)
