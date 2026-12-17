# make test                            unit tests of the library (the default)
# make test RUN="-run Shuffle"         only the tests matching a pattern
# make integration                     the tests that run the example as separate processes
# make check                           everything CI runs: fmt-check, vet, lint, test, integration
RACE=-race
GOLANGCI_LINT_VERSION=v2.16.0

# -short skips the tests that build programs and start processes.
test:
	go test $(RACE) -short $(RUN) ./...

integration:
	go test $(RACE) $(RUN) ./examples/...

check: fmt-check vet lint test integration

fmt-check:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "not gofmt-ed (run gofmt -w):"; echo "$$unformatted"; exit 1; fi

vet:
	go vet ./...

# go run builds the pinned linter with this project's Go, so nothing needs installing.
lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

.PHONY: test integration check fmt-check vet lint
