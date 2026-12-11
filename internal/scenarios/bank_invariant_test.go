package scenarios

import (
	"strings"
	"testing"

	"raftkv/internal/sim"
)

func setBankBalance(t *testing.T, state map[string][]byte, index int, balance uint64) {
	t.Helper()
	state[bankAccountKey(index)] = encodeBalance(balance)
}

func TestBankConservationCatchesLostCent(t *testing.T) {
	state := bankInitialState()
	setBankBalance(t, state, 0, BankInitialBalance-1)
	err := checkBankConservationState(state)
	if err == nil || !strings.Contains(err.Error(), "conservation failed") {
		t.Fatalf("err = %v, want a lost cent", err)
	}
}

func TestBankConservationCatchesNegativeBalance(t *testing.T) {
	state := bankInitialState()
	// An underflowed u64 balance wraps to a huge integer, which is exactly how
	// a corrupted negative balance appears on the wire.
	setBankBalance(t, state, 0, ^uint64(0))
	err := checkBankConservationState(state)
	if err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("err = %v, want an out-of-range balance", err)
	}
}

func TestBankLedgerCatchesDoubleTransfer(t *testing.T) {
	state := bankInitialState()
	state[ledgerKey(6, 1)] = encodeTransferRecord(0, 1, 10, 6, 1)
	// The balances show the same transfer applied twice: 20 moved, but the
	// ledger contains one 10-unit record.
	setBankBalance(t, state, 0, BankInitialBalance-20)
	setBankBalance(t, state, 1, BankInitialBalance+20)
	err := checkBankLedgerState(state)
	if err == nil || !strings.Contains(err.Error(), "ledger replay account 000") {
		t.Fatalf("err = %v, want a double transfer", err)
	}
}

func TestBankLedgerCatchesBalanceMismatch(t *testing.T) {
	state := bankInitialState()
	// Conservation still holds, but the balances moved without a ledger entry.
	setBankBalance(t, state, 0, BankInitialBalance-1)
	setBankBalance(t, state, 1, BankInitialBalance+1)
	err := checkBankLedgerState(state)
	if err == nil || !strings.Contains(err.Error(), "ledger replay account 000") {
		t.Fatalf("err = %v, want a balance mismatch", err)
	}
}

func TestBankConvergenceCatchesDivergentReplica(t *testing.T) {
	views := make([]BankConvergenceView, BankNodeCount)
	for i := range views {
		views[i] = BankConvergenceView{
			ID:             sim.NodeID(i + 1),
			Up:             true,
			Ready:          true,
			CaughtUp:       true,
			Commit:         10,
			Applied:        10,
			Durable:        10,
			StorageApplied: 10,
			StorageIdle:    true,
			LogicalHash:    0x1234567890abcdef,
			DurableHash:    0xfedcba0987654321,
		}
	}
	views[0].Leader = true
	views[2].LogicalHash ^= 1
	err := CheckBankConvergence(views)
	if err == nil || !strings.Contains(err.Error(), "logical hash") {
		t.Fatalf("err = %v, want divergent logical hashes", err)
	}
}
