# make test                            unit tests of the library (the default)
# make test RUN="-run MemoryShuffle"   only the tests matching a pattern
# make mr                              the old lab tests (removed in MR-11)
RACE=-race

# Root package only for now: go test ./... also tries the lab's main/ and
# mrapps/, which don't build that way. Switch to ./... once they're gone.
test:
	go test $(RACE) $(RUN) .

# Lab 1 targets, adapted from the 6.5840 skeleton.
APPS=wc indexer mtiming rtiming jobcount early_exit crash nocrash

mr: mr-build
	cd mr && go test -v $(RACE) $(RUN)

mr-build:
	go build $(RACE) -o main/mrsequential main/mrsequential.go
	go build $(RACE) -o main/mrcoordinator main/mrcoordinator.go
	go build $(RACE) -o main/mrworker main/mrworker.go
	cd mrapps && for a in $(APPS); do go build $(RACE) -buildmode=plugin $$a.go || exit 1; done

.PHONY: test mr mr-build
