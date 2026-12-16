# make test                            unit tests of the library (the default)
# make test RUN="-run Shuffle"         only the tests matching a pattern
# make check                           everything CI runs: fmt-check, vet, lint, test
# make mr                              the old lab tests (removed in MR-11)
RACE=-race
GOLANGCI_LINT_VERSION=v2.16.0

# The library's packages. ./... would also pick up the old prototype's main/ and
# mrapps/, which don't build that way. Switch to ./... once they're gone.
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

# Lab 1 targets, adapted from the 6.5840 skeleton.
APPS=wc indexer mtiming rtiming jobcount early_exit crash nocrash

mr: mr-build
	cd mr && go test -v $(RACE) $(RUN)

mr-build:
	go build $(RACE) -o main/mrsequential main/mrsequential.go
	go build $(RACE) -o main/mrcoordinator main/mrcoordinator.go
	go build $(RACE) -o main/mrworker main/mrworker.go
	cd mrapps && for a in $(APPS); do go build $(RACE) -buildmode=plugin $$a.go || exit 1; done

.PHONY: test check fmt-check vet lint mr mr-build
