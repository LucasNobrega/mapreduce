# Lab 1 targets, adapted from the 6.5840 skeleton.
# make mr                 build everything and run all tests
# make mr RUN="-run Wc"   run a single test
RACE=-race
APPS=wc indexer mtiming rtiming jobcount early_exit crash nocrash

mr: mr-build
	cd mr && go test -v $(RACE) $(RUN)

mr-build:
	go build $(RACE) -o main/mrsequential main/mrsequential.go
	go build $(RACE) -o main/mrcoordinator main/mrcoordinator.go
	go build $(RACE) -o main/mrworker main/mrworker.go
	cd mrapps && for a in $(APPS); do go build $(RACE) -buildmode=plugin $$a.go || exit 1; done

.PHONY: mr mr-build
