GO ?= go
SEEDS ?= 10000
SHARDS ?= 8

.PHONY: test test-race vet fmt sim sim-raft sim-storage sim-kv sim-bank stress-raft stress-storage stress-kv stress-bank golden-stage2 golden-stage3 golden-stage4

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

sim-kv:
	$(GO) run ./cmd/simctl -seed 1 -scenario kv -ticks 500 -trace

sim-bank:
	$(GO) run ./cmd/simctl -seed 1 -scenario bank -ticks 650 -trace

stress-raft:
	$(GO) test ./internal/scenarios -run TestRaftMultiSeed -count=1 \
		-timeout 60m -args -raft-seeds=$(SEEDS)

stress-storage:
	$(GO) test ./internal/scenarios -run TestStorageMultiSeed -count=1 \
		-timeout 60m -args -storage-seeds=$(SEEDS)

stress-kv:
	@pids=""; \
	for i in $$(seq 0 $$(($(SHARDS)-1))); do \
		start=$$((i*$(SEEDS)/$(SHARDS)+1)); \
		end=$$(((i+1)*$(SEEDS)/$(SHARDS))); \
		count=$$((end-start+1)); \
		[ $$count -le 0 ] && continue; \
		$(GO) test ./internal/scenarios -run TestKVMultiSeed -count=1 \
			-timeout 120m -args -kv-seeds=$$count -kv-seed-start=$$start & \
		pids="$$pids $$!"; \
	done; \
	fail=0; \
	for p in $$pids; do wait $$p || fail=1; done; \
	exit $$fail

stress-bank:
	@pids=""; \
	for i in $$(seq 0 $$(($(SHARDS)-1))); do \
		start=$$((i*$(SEEDS)/$(SHARDS)+1)); \
		end=$$(((i+1)*$(SEEDS)/$(SHARDS))); \
		count=$$((end-start+1)); \
		[ $$count -le 0 ] && continue; \
		$(GO) test ./internal/scenarios -run TestBankMultiSeed -count=1 \
			-timeout 120m -args -bank-seeds=$$count -bank-seed-start=$$start & \
		pids="$$pids $$!"; \
	done; \
	fail=0; \
	for p in $$pids; do wait $$p || fail=1; done; \
	exit $$fail

golden-stage2:
	$(GO) test ./internal/scenarios -run TestRaftGoldenTraceSeed42 -update

golden-stage3:
	$(GO) test ./internal/scenarios -run TestStorageGoldenTraceSeed42 -update

golden-stage4:
	$(GO) test ./internal/scenarios -run 'Test(KV|Bank)GoldenTraceSeed42' -update
