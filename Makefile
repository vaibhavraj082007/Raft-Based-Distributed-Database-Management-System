GO ?= go
SEEDS ?= 10000

.PHONY: test test-race vet fmt sim sim-raft sim-storage stress-raft stress-storage golden-stage2 golden-stage3

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

sim:
	$(GO) run ./cmd/simctl -seed 1 -scenario ping -trace

sim-raft:
	$(GO) run ./cmd/simctl -seed 1 -scenario raft -ticks 400 -trace

sim-storage:
	$(GO) run ./cmd/simctl -seed 1 -scenario storage -ticks 400 -trace

stress-raft:
	$(GO) test ./internal/scenarios -run TestRaftMultiSeed -count=1 \
		-timeout 60m -args -raft-seeds=$(SEEDS)

stress-storage:
	$(GO) test ./internal/scenarios -run TestStorageMultiSeed -count=1 \
		-timeout 60m -args -storage-seeds=$(SEEDS)

golden-stage2:
	$(GO) test ./internal/scenarios -run TestRaftGoldenTraceSeed42 -update

golden-stage3:
	$(GO) test ./internal/scenarios -run TestStorageGoldenTraceSeed42 -update
