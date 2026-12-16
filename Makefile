# make test                            unit tests of the library (the default)
# make test RUN="-run Shuffle"         only the tests matching a pattern
# make check                           everything CI runs: fmt-check, vet, lint, test
RACE=-race
GOLANGCI_LINT_VERSION=v2.16.0

# The library's packages.
DIRS=. memory plugtest internal local
PKGS=. ./memory/... ./plugtest/... ./internal/... ./local/...

test:
	go test $(RACE) $(RUN) $(PKGS)

check: fmt-check vet lint test

fmt-check:
	@unformatted=$$(gofmt -l *.go $(filter-out .,$(DIRS))); \
	if [ -n "$$unformatted" ]; then echo "not gofmt-ed (run gofmt -w):"; echo "$$unformatted"; exit 1; fi

vet:
	go vet $(PKGS)

# go run builds the pinned linter with this project's Go, so nothing needs installing.
lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run $(PKGS)

.PHONY: test check fmt-check vet lint
