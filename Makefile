# make test                            unit tests of the library (the default)
# make test RUN="-run Shuffle"         only the tests matching a pattern
# make integration                     the tests that run the example as separate processes
# make chaos ROUNDS=1000               more chaos rounds than make test runs (50)
# make fuzz FUZZTIME=60s               fuzz the shuffle file decoder (make test runs only the seed inputs)
# make check                           everything CI runs: fmt-check, vet, lint, test, integration
RACE=-race
ROUNDS=1000
FUZZTIME=60s
GOLANGCI_LINT_VERSION=v2.16.0

# -short skips the tests that build programs and start processes.
test:
	go test $(RACE) -short $(RUN) ./...

integration:
	go test $(RACE) $(RUN) ./examples/...

# -count=1: each run draws new seeds, so a cached pass says nothing.
chaos:
	go test $(RACE) -count=1 ./internal/chaos -rounds=$(ROUNDS)

# go test fuzzes one target at a time. A failing input is saved under
# file/testdata/fuzz/; commit it, and every make test runs it from then on.
fuzz:
	go test -run '^$$' -fuzz '^FuzzDecodeRecords$$' -fuzztime $(FUZZTIME) ./file
	go test -run '^$$' -fuzz '^FuzzRecordRoundTrip$$' -fuzztime $(FUZZTIME) ./file

check: fmt-check vet lint test integration

fmt-check:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "not gofmt-ed (run gofmt -w):"; echo "$$unformatted"; exit 1; fi

vet:
	go vet ./...

# go run builds the pinned linter, so nothing needs installing. The linter
# needs a newer Go than the library does: GOTOOLCHAIN=auto lets go fetch one
# for building it, even where the environment says local (as setup-go may).
lint:
	GOTOOLCHAIN=auto go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

.PHONY: test integration chaos fuzz check fmt-check vet lint
