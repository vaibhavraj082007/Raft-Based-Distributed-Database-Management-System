package scenarios

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

const (
	bankAccountPrefix = "acct/"
	bankLedgerPrefix  = "ledger/"
	bankRecordVersion = 1

	// BankMaxTransfer bounds a decoded ledger amount. It matches the largest
	// amount the scenario client chooses.
	BankMaxTransfer = 1500
)

// TransferKey identifies one logical transfer submission. The sequence is the
// KV request sequence of the successful Batch.
type TransferKey struct {
	ClientID sim.NodeID
	Seq      uint64
}

// TransferSuccess is one completed logical transfer whose Batch returned OK.
type TransferSuccess struct {
	ClientID  sim.NodeID
	Seq       uint64
	From      uint16
	To        uint16
	Amount    uint64
	LedgerKey string
}

// TransferRecorder stores successful transfers once per (client, seq). It is
// owned by one simulation and never shared between runs.
type TransferRecorder struct {
	byKey map[TransferKey]TransferSuccess
	order []TransferKey
}

// NewTransferRecorder returns an empty recorder.
func NewTransferRecorder() *TransferRecorder {
	return &TransferRecorder{byKey: make(map[TransferKey]TransferSuccess)}
}

// Record stores a successful transfer. An identical duplicate is ignored; a
// conflicting duplicate is a scenario bug and panics.
func (r *TransferRecorder) Record(t TransferSuccess) {
	key := TransferKey{ClientID: t.ClientID, Seq: t.Seq}
	if prev, ok := r.byKey[key]; ok {
		if prev != t {
			panic(fmt.Sprintf("scenarios: conflicting transfer record for %d/%d: %+v vs %+v",
				t.ClientID, t.Seq, prev, t))
		}
		return
	}
	r.byKey[key] = t
	r.order = append(r.order, key)
}

// Entries returns the recorded transfers in completion order. The slice is a
// copy; the records are immutable.
func (r *TransferRecorder) Entries() []TransferSuccess {
	out := make([]TransferSuccess, 0, len(r.order))
	for _, key := range r.order {
		out = append(out, r.byKey[key])
	}
	return out
}

// Len returns the number of distinct successful transfers.
func (r *TransferRecorder) Len() int { return len(r.order) }

func bankAccountKey(index int) string {
	return fmt.Sprintf("%s%03d", bankAccountPrefix, index)
}

// bankInitialState returns the deterministic genesis map: 100 accounts with
// exactly 1000 each.
func bankInitialState() map[string][]byte {
	state := make(map[string][]byte, BankAccountCount)
	for i := 0; i < BankAccountCount; i++ {
		state[bankAccountKey(i)] = encodeBalance(BankInitialBalance)
	}
	return state
}

func encodeBalance(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

func decodeBalance(b []byte) (uint64, bool) {
	if len(b) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(b), true
}

// encodeTransferRecord returns the 23-byte ledger value.
func encodeTransferRecord(from, to uint16, amount uint64, client sim.NodeID, seq uint64) []byte {
	b := make([]byte, 23)
	b[0] = bankRecordVersion
	binary.BigEndian.PutUint16(b[1:3], from)
	binary.BigEndian.PutUint16(b[3:5], to)
	binary.BigEndian.PutUint64(b[5:13], amount)
	binary.BigEndian.PutUint16(b[13:15], uint16(client))
	binary.BigEndian.PutUint64(b[15:23], seq)
	return b
}

type transferRecord struct {
	From    uint16
	To      uint16
	Amount  uint64
	Client  sim.NodeID
	Seq     uint64
	Version uint8
}

func decodeTransferRecord(b []byte) (transferRecord, error) {
	if len(b) != 23 {
		return transferRecord{}, fmt.Errorf("transfer record is %d bytes, want 23", len(b))
	}
	rec := transferRecord{
		Version: b[0],
		From:    binary.BigEndian.Uint16(b[1:3]),
		To:      binary.BigEndian.Uint16(b[3:5]),
		Amount:  binary.BigEndian.Uint64(b[5:13]),
		Client:  sim.NodeID(binary.BigEndian.Uint16(b[13:15])),
		Seq:     binary.BigEndian.Uint64(b[15:23]),
	}
	if rec.Version != bankRecordVersion {
		return rec, fmt.Errorf("transfer record version %d, want %d", rec.Version, bankRecordVersion)
	}
	if rec.From >= BankAccountCount || rec.To >= BankAccountCount {
		return rec, fmt.Errorf("transfer record account %d -> %d out of range", rec.From, rec.To)
	}
	if rec.From == rec.To {
		return rec, fmt.Errorf("transfer record moves funds from %d to itself", rec.From)
	}
	if rec.Amount == 0 || rec.Amount > BankMaxTransfer {
		return rec, fmt.Errorf("transfer record amount %d outside 1..%d", rec.Amount, BankMaxTransfer)
	}
	if rec.Client == 0 || rec.Seq == 0 {
		return rec, fmt.Errorf("transfer record has zero client or sequence")
	}
	return rec, nil
}

func ledgerKey(client sim.NodeID, seq uint64) string {
	return fmt.Sprintf("%s%04d/%020d", bankLedgerPrefix, client, seq)
}

func parseLedgerKey(key string) (sim.NodeID, uint64, bool) {
	if len(key) != len(bankLedgerPrefix)+4+1+20 || !strings.HasPrefix(key, bankLedgerPrefix) {
		return 0, 0, false
	}
	if key[len(bankLedgerPrefix)+4] != '/' {
		return 0, 0, false
	}
	clientPart := key[len(bankLedgerPrefix) : len(bankLedgerPrefix)+4]
	seqPart := key[len(bankLedgerPrefix)+5:]
	for i := 0; i < len(clientPart); i++ {
		if clientPart[i] < '0' || clientPart[i] > '9' {
			return 0, 0, false
		}
	}
	for i := 0; i < len(seqPart); i++ {
		if seqPart[i] < '0' || seqPart[i] > '9' {
			return 0, 0, false
		}
	}
	client, err := strconv.ParseUint(clientPart, 10, 16)
	if err != nil || client == 0 {
		return 0, 0, false
	}
	seq, err := strconv.ParseUint(seqPart, 10, 64)
	if err != nil || seq == 0 {
		return 0, 0, false
	}
	return sim.NodeID(client), seq, true
}

// checkBankConservationState validates one node's user state: all 100 accounts
// present, each balance in range 0..BankTotal, and the exact sum BankTotal.
func checkBankConservationState(user map[string][]byte) error {
	var sum uint64
	for i := 0; i < BankAccountCount; i++ {
		key := bankAccountKey(i)
		value, ok := user[key]
		if !ok {
			return fmt.Errorf("bank account %s is missing", key)
		}
		balance, ok := decodeBalance(value)
		if !ok {
			return fmt.Errorf("bank account %s has a %d-byte value, want 8", key, len(value))
		}
		if balance > BankTotal {
			return fmt.Errorf("bank account %s balance %d is out of range (total %d)", key, balance, BankTotal)
		}
		sum += balance
	}
	if sum != BankTotal {
		diff := int64(BankTotal) - int64(sum)
		return fmt.Errorf("bank conservation failed: sum %d, want %d (difference %d)", sum, BankTotal, diff)
	}
	return nil
}

// checkBankLedgerState validates every ledger record and requires a net replay
// from the 1000-per-account genesis to reproduce the account balances exactly.
// The net replay is order-independent, so it is valid for concurrent transfers.
func checkBankLedgerState(user map[string][]byte) error {
	if err := checkBankConservationState(user); err != nil {
		return err
	}
	balances := make([]int64, BankAccountCount)
	for i := range balances {
		balances[i] = BankInitialBalance
	}
	ledgers := 0
	for key, value := range user {
		switch {
		case strings.HasPrefix(key, bankAccountPrefix):
			index, ok := parseAccountKey(key)
			if !ok {
				return fmt.Errorf("malformed bank account key %q", key)
			}
			_ = index
		case strings.HasPrefix(key, bankLedgerPrefix):
			ledgers++
			client, seq, ok := parseLedgerKey(key)
			if !ok {
				return fmt.Errorf("malformed ledger key %q", key)
			}
			rec, err := decodeTransferRecord(value)
			if err != nil {
				return fmt.Errorf("ledger %s: %w", key, err)
			}
			if rec.Client != client || rec.Seq != seq {
				return fmt.Errorf("ledger %s records client/seq %d/%d", key, rec.Client, rec.Seq)
			}
			balances[rec.From] -= int64(rec.Amount)
			balances[rec.To] += int64(rec.Amount)
		default:
			if len(key) == 0 || key[0] == 0 {
				continue
			}
			return fmt.Errorf("unexpected bank user key %q", key)
		}
	}
	for i := 0; i < BankAccountCount; i++ {
		actual, _ := decodeBalance(user[bankAccountKey(i)])
		if balances[i] < 0 {
			return fmt.Errorf("ledger replay underflows account %03d to %d", i, balances[i])
		}
		if balances[i] > BankTotal {
			return fmt.Errorf("ledger replay overflows account %03d to %d", i, balances[i])
		}
		if uint64(balances[i]) != actual {
			return fmt.Errorf("ledger replay account %03d is %d, state has %d",
				i, balances[i], actual)
		}
	}
	return nil
}

func parseAccountKey(key string) (int, bool) {
	if len(key) != len(bankAccountPrefix)+3 || !strings.HasPrefix(key, bankAccountPrefix) {
		return 0, false
	}
	part := key[len(bankAccountPrefix):]
	for i := 0; i < 3; i++ {
		if part[i] < '0' || part[i] > '9' {
			return 0, false
		}
	}
	index, err := strconv.Atoi(part)
	if err != nil || index >= BankAccountCount {
		return 0, false
	}
	return index, true
}

// bankUserState extracts user keys from a storage view, ignoring KV-internal
// keys. The returned map is a copy.
func bankUserState(view storage.View) map[string][]byte {
	user := make(map[string][]byte, len(view.KV))
	for key, entry := range view.KV {
		if len(key) == 0 || key[0] == 0 {
			continue
		}
		user[key] = append([]byte(nil), entry.Value...)
	}
	return user
}

// bankUserHash returns a canonical hash over sorted user key/value bytes. It is
// the durable convergence contract; storage sequence numbers and layout are
// deliberately excluded.
func bankUserHash(user map[string][]byte) uint64 {
	keys := make([]string, 0, len(user))
	for key := range user {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	const offset = uint64(14695981039346656037)
	const prime = uint64(1099511628211)
	h := offset
	write := func(b []byte) {
		for _, x := range b {
			h ^= uint64(x)
			h *= prime
		}
	}
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], uint64(len(keys)))
	write(count[:])
	for _, key := range keys {
		write([]byte(key))
		write(user[key])
	}
	return h
}

// compareBankState reports the first differing key between two user maps.
func compareBankState(want, got map[string][]byte) error {
	if len(want) != len(got) {
		return fmt.Errorf("user state has %d keys, want %d", len(got), len(want))
	}
	keys := make([]string, 0, len(want))
	for key := range want {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		gv, ok := got[key]
		if !ok {
			return fmt.Errorf("user key %q is missing", key)
		}
		if !bytes.Equal(gv, want[key]) {
			return fmt.Errorf("user key %q has %x, want %x", key, gv, want[key])
		}
	}
	return nil
}
