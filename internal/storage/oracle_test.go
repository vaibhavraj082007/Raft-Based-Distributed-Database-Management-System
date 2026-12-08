package storage

import (
	"strings"
	"testing"
)

func putKey(key, value string) Op {
	return Op{Kind: OpPut, Key: []byte(key), Value: []byte(value)}
}

func deleteKey(key string) Op {
	return Op{Kind: OpDelete, Key: []byte(key)}
}

func worldView(entries map[string]string) View {
	kv := make(map[string]Entry, len(entries))
	for key, value := range entries {
		kv[key] = Entry{Value: []byte(value)}
	}
	return View{KV: kv}
}

func TestOraclePossibleWorlds(t *testing.T) {
	o := NewOracle()
	if err := o.Ack(Batch{Ops: []Op{putKey("a", "old")}}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := o.BeginUncertain(Batch{Ops: []Op{
		putKey("a", "new"),
		putKey("b", "fresh"),
	}}); err != nil {
		t.Fatalf("BeginUncertain: %v", err)
	}

	if got := o.PossibleValue("a", false); !got.Found || string(got.Value) != "old" {
		t.Fatalf("pre-batch a = %+v", got)
	}
	if got := o.PossibleValue("a", true); !got.Found || string(got.Value) != "new" {
		t.Fatalf("post-batch a = %+v", got)
	}
	if got := o.PossibleValue("b", false); got.Found {
		t.Fatalf("pre-batch b = %+v, want absent", got)
	}
	if got := o.PossibleValue("b", true); !got.Found || string(got.Value) != "fresh" {
		t.Fatalf("post-batch b = %+v", got)
	}

	if err := o.Check(worldView(map[string]string{"a": "old"})); err != nil {
		t.Fatalf("pre-batch world rejected: %v", err)
	}
	if err := o.Check(worldView(map[string]string{"a": "new", "b": "fresh"})); err != nil {
		t.Fatalf("post-batch world rejected: %v", err)
	}
	err := o.Check(worldView(map[string]string{"a": "new"}))
	if err == nil || !strings.Contains(err.Error(), "atomicity") {
		t.Fatalf("partial world error = %v, want atomicity violation", err)
	}

	if err := o.Resolve(true); err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !o.Exact() {
		t.Fatal("oracle still has uncertainty after Resolve")
	}
	if err := o.Check(worldView(map[string]string{"a": "new", "b": "fresh"})); err != nil {
		t.Fatalf("resolved world rejected: %v", err)
	}
}

func TestOracleAtomicBatch(t *testing.T) {
	o := NewOracle()
	if err := o.Ack(Batch{Ops: []Op{putKey("a", "1"), putKey("b", "2")}}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	batch := Batch{Ops: []Op{
		deleteKey("a"),
		putKey("a", "3"),
		putKey("b", ""),
	}}
	if err := o.BeginUncertain(batch); err != nil {
		t.Fatalf("BeginUncertain: %v", err)
	}
	if err := o.Check(worldView(map[string]string{"a": "1", "b": "2"})); err != nil {
		t.Fatalf("base world rejected: %v", err)
	}
	if err := o.Check(worldView(map[string]string{"a": "3", "b": ""})); err != nil {
		t.Fatalf("applied world rejected: %v", err)
	}
	if err := o.Check(worldView(map[string]string{"a": "3", "b": "2"})); err == nil {
		t.Fatal("mixed world accepted")
	}
	if err := o.Resolve(true); err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := o.Check(worldView(map[string]string{"a": "3", "b": ""})); err != nil {
		t.Fatalf("resolved empty value rejected: %v", err)
	}
	if len(o.DeletedKeys()) != 0 {
		t.Fatalf("deleted keys = %v, want none", o.DeletedKeys())
	}
}

func TestOracleTombstone(t *testing.T) {
	o := NewOracle()
	if err := o.Ack(Batch{Ops: []Op{putKey("a", "1"), putKey("b", "")}}); err != nil {
		t.Fatalf("Ack put: %v", err)
	}
	if err := o.Ack(Batch{Ops: []Op{deleteKey("a")}}); err != nil {
		t.Fatalf("Ack delete: %v", err)
	}
	if got := o.DeletedKeys(); len(got) != 1 || got[0] != "a" {
		t.Fatalf("DeletedKeys = %v, want [a]", got)
	}
	if err := o.Check(worldView(map[string]string{"b": ""})); err != nil {
		t.Fatalf("tombstoned world rejected: %v", err)
	}
	err := o.Check(worldView(map[string]string{"a": "1", "b": ""}))
	if err == nil || !strings.Contains(err.Error(), "never acknowledged") {
		t.Fatalf("resurrected tombstone error = %v", err)
	}
}

func TestOracleSnapshotDeterministic(t *testing.T) {
	build := func() *Oracle {
		o := NewOracle()
		if err := o.Ack(Batch{Ops: []Op{
			putKey("b", "2"),
			putKey("a", ""),
			deleteKey("c"),
		}}); err != nil {
			panic(err)
		}
		return o
	}
	a, b := build(), build()
	if string(a.Snapshot()) != string(b.Snapshot()) {
		t.Fatal("oracle snapshot is not deterministic")
	}
	if string(a.Snapshot()) == string(NewOracle().Snapshot()) {
		t.Fatal("non-empty oracle snapshot equals empty oracle snapshot")
	}
}
