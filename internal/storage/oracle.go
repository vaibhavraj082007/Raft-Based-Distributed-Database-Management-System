package storage

import (
	"bytes"
	"fmt"
	"sort"
)

// Oracle is the Stage 3C reference state. It records every acknowledged
// Put/Delete and, at most, one in-flight batch whose outcome is not yet known.
// It is deterministic: it never reads wall-clock time, never consumes
// randomness, and iterates maps only through sorted keys.
type Oracle struct {
	acked     map[string]Entry
	deleted   map[string]bool
	uncertain *Batch
}

// WorldValue is the expected presence and value of one key in a possible
// world. Found distinguishes a live empty value from a deleted or missing key.
type WorldValue struct {
	Found bool
	Value []byte
}

// NewOracle returns an empty oracle.
func NewOracle() *Oracle {
	return &Oracle{
		acked:   make(map[string]Entry),
		deleted: make(map[string]bool),
	}
}

// Ack applies an acknowledged batch in op order. If the batch is the current
// uncertain batch, the acknowledgement proves it was applied and clears the
// uncertainty. Acknowledging a different batch while one is uncertain is a
// client protocol error.
func (o *Oracle) Ack(batch Batch) error {
	if o.uncertain != nil {
		if !sameBatch(*o.uncertain, batch) {
			return fmt.Errorf("oracle: acknowledged a batch while a different batch is uncertain")
		}
	} else if len(batch.Ops) == 0 {
		return fmt.Errorf("oracle: acknowledged an empty batch")
	}
	o.apply(batch.Ops)
	if o.uncertain != nil {
		o.uncertain = nil
	}
	return nil
}

// BeginUncertain records the single in-flight write batch. At most one batch
// may be uncertain at a time.
func (o *Oracle) BeginUncertain(batch Batch) error {
	if o.uncertain != nil {
		return fmt.Errorf("oracle: a batch is already uncertain")
	}
	if len(batch.Ops) == 0 {
		return fmt.Errorf("oracle: uncertain batch is empty")
	}
	cp := cloneBatch(batch)
	o.uncertain = &cp
	return nil
}

// Resolve clears the uncertain batch. When applied is true the batch is added
// to the acknowledged state; otherwise the pre-batch state is kept.
func (o *Oracle) Resolve(applied bool) error {
	if o.uncertain == nil {
		return fmt.Errorf("oracle: no uncertain batch to resolve")
	}
	if applied {
		o.apply(o.uncertain.Ops)
	}
	o.uncertain = nil
	return nil
}

// HasUncertainty reports whether an in-flight batch still has an unknown
// outcome.
func (o *Oracle) HasUncertainty() bool { return o.uncertain != nil }

// Exact reports whether the oracle represents a single known world.
func (o *Oracle) Exact() bool { return o.uncertain == nil }

// Value returns the acknowledged world's value for key.
func (o *Oracle) Value(key string) WorldValue {
	e, ok := o.acked[key]
	if !ok {
		return WorldValue{}
	}
	return WorldValue{Found: true, Value: cloneValue(e.Value)}
}

// PossibleValue returns the value for key in the pre-batch (applied=false) or
// post-batch (applied=true) world. With no uncertain batch both are equal to
// the acknowledged state.
func (o *Oracle) PossibleValue(key string, applied bool) WorldValue {
	base, ok := o.acked[key]
	value := WorldValue{}
	if ok {
		value = WorldValue{Found: true, Value: cloneValue(base.Value)}
	}
	if !applied || o.uncertain == nil {
		return value
	}
	for _, op := range o.uncertain.Ops {
		if string(op.Key) != key {
			continue
		}
		switch op.Kind {
		case OpPut:
			v := cloneValue(op.Value)
			if v == nil {
				v = make([]byte, 0)
			}
			value = WorldValue{Found: true, Value: v}
		case OpDelete:
			value = WorldValue{}
		}
	}
	return value
}

// Check compares the engine's logical live map against the oracle. With no
// uncertain batch every key must match exactly. With an uncertain batch the
// entire map must equal either the pre-batch or the post-batch world; a mixture
// is a crash-atomicity violation.
func (o *Oracle) Check(v View) error {
	if o.uncertain == nil {
		return o.checkExact(v.KV)
	}
	if equalWorld(o.acked, v.KV) {
		return nil
	}
	post := make(map[string]Entry, len(o.acked)+len(o.uncertain.Ops))
	for k, e := range o.acked {
		post[k] = cloneEntry(e)
	}
	applyOps(post, o.uncertain.Ops)
	if equalWorld(post, v.KV) {
		return nil
	}

	// Neither possible world matched. Build a deterministic diagnosis:
	// count how many keys support each world and report the first key that
	// matches neither.
	keys := worldKeys(o.acked, post, v.KV)
	baseVotes, postVotes := 0, 0
	for _, key := range keys {
		inView := worldHas(v.KV, key)
		matchesBase := worldKeyMatches(o.acked, v.KV, key)
		matchesPost := worldKeyMatches(post, v.KV, key)
		if !worldKeyMatches(o.acked, post, key) {
			switch {
			case matchesBase:
				baseVotes++
			case matchesPost:
				postVotes++
			}
		}
		if !matchesBase && !matchesPost {
			return fmt.Errorf("oracle: atomicity violation: key %q is in neither possible world (view found=%t value=%q)",
				key, inView, viewValue(v.KV, key))
		}
	}
	return fmt.Errorf("oracle: atomicity violation: view mixes the pre-batch (%d keys) and post-batch (%d keys) worlds",
		baseVotes, postVotes)
}

func (o *Oracle) checkExact(view map[string]Entry) error {
	keys := worldKeys(o.acked, view)
	for _, key := range keys {
		want, wantOK := o.acked[key]
		got, gotOK := view[key]
		switch {
		case wantOK && !gotOK:
			return fmt.Errorf("oracle: acknowledged key %q is missing from view", key)
		case !wantOK && gotOK:
			return fmt.Errorf("oracle: view has key %q which the oracle never acknowledged", key)
		case wantOK && gotOK && !bytes.Equal(want.Value, got.Value):
			return fmt.Errorf("oracle: key %q has value %q, want %q", key, got.Value, want.Value)
		}
	}
	return nil
}

// DeletedKeys returns every key whose latest acknowledged state is a delete,
// sorted.
func (o *Oracle) DeletedKeys() []string {
	out := make([]string, 0, len(o.deleted))
	for key := range o.deleted {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// Snapshot returns a canonical encoding of the oracle state. Map iteration is
// always through sorted keys.
func (o *Oracle) Snapshot() []byte {
	b := make([]byte, 0, 64+len(o.acked)*16)
	b = append(b, "S3OR"...)
	b = appendU16(b, FormatVersion)

	keys := make([]string, 0, len(o.acked))
	for key := range o.acked {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	b = appendU32(b, uint32(len(keys)))
	for _, key := range keys {
		e := o.acked[key]
		b = appendBytes(b, []byte(key))
		b = appendBytes(b, e.Value)
		b = appendU64(b, e.Seq)
	}

	deleted := o.DeletedKeys()
	b = appendU32(b, uint32(len(deleted)))
	for _, key := range deleted {
		b = appendBytes(b, []byte(key))
	}

	if o.uncertain == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = appendU64(b, o.uncertain.AppliedIndex)
		b = appendU32(b, uint32(len(o.uncertain.Ops)))
		for _, op := range o.uncertain.Ops {
			b = appendWireOp(b, op)
		}
	}

	return b
}

func (o *Oracle) apply(ops []Op) {
	applyOps(o.acked, ops)
	for _, op := range ops {
		key := string(op.Key)
		switch op.Kind {
		case OpPut:
			delete(o.deleted, key)
		case OpDelete:
			o.deleted[key] = true
		}
	}
}

func applyOps(world map[string]Entry, ops []Op) {
	for _, op := range ops {
		key := string(op.Key)
		switch op.Kind {
		case OpPut:
			value := cloneValue(op.Value)
			if value == nil {
				value = make([]byte, 0)
			}
			world[key] = Entry{Value: value}
		case OpDelete:
			delete(world, key)
		}
	}
}

func sameBatch(a, b Batch) bool {
	if a.AppliedIndex != b.AppliedIndex || len(a.Ops) != len(b.Ops) {
		return false
	}
	for i := range a.Ops {
		if a.Ops[i].Kind != b.Ops[i].Kind ||
			!bytes.Equal(a.Ops[i].Key, b.Ops[i].Key) ||
			!bytes.Equal(a.Ops[i].Value, b.Ops[i].Value) {
			return false
		}
	}
	return true
}

func equalWorld(a, b map[string]Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for key := range a {
		if !worldKeyMatches(a, b, key) {
			return false
		}
	}
	return true
}

func worldKeys(maps ...map[string]Entry) []string {
	seen := make(map[string]bool)
	for _, m := range maps {
		for key := range m {
			seen[key] = true
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func worldHas(world map[string]Entry, key string) bool {
	_, ok := world[key]
	return ok
}

func worldKeyMatches(a, b map[string]Entry, key string) bool {
	ae, aok := a[key]
	be, bok := b[key]
	if aok != bok {
		return false
	}
	if !aok {
		return true
	}
	return bytes.Equal(ae.Value, be.Value)
}

func viewValue(world map[string]Entry, key string) []byte {
	e, ok := world[key]
	if !ok {
		return nil
	}
	return e.Value
}
