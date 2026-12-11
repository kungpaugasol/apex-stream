.PHONY: check test-e2e proto reset

# Pin the protobuf Go generator so regenerated code is reproducible.
PROTOC ?= protoc
PROTOC_GEN_GO_VERSION ?= v1.36.12
PROTO_MODULE ?= github.com/kungpaugasol/apex-stream
PROTO_FILES := $(shell find proto -name '*.proto')

# Compose stack used for local development. The first matching file wins so
# `make reset` works with either the v2 `compose.yaml` or the legacy name.
COMPOSE ?= docker compose
COMPOSE_FILE ?= $(firstword $(wildcard docker-compose.yml docker-compose.yaml compose.yml compose.yaml))

check:
	go mod tidy
	go fmt ./...
	go vet ./...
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

# Drop the backing store volumes so a changed ClickHouse schema starts clean.
# EnsureSchema uses CREATE TABLE IF NOT EXISTS and cannot migrate an existing
# table, so schema changes require this (or an explicit DROP TABLE).
reset:
	@test -n "$(COMPOSE_FILE)" || { \
		echo "reset: no compose file found; drop the ClickHouse table manually"; \
		exit 1; \
	}
	$(COMPOSE) -f $(COMPOSE_FILE) down --volumes --remove-orphans
