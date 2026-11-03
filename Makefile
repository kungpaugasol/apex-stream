.PHONY: check test-e2e

check:
	go mod tidy
	go fmt ./...
	go vet ./...
	go test ./...

test-e2e:
	go test ./tests/... -count=1 -v -timeout 15m
