package scenarios

import (
	"fmt"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

func kvPorcupineModel() porcupine.Model {
	return kvPorcupineModelWithInitial(nil)
}

func kvPorcupineModelWithInitial(initial map[string]string) porcupine.Model {
	return porcupine.Model{
		Init: func() interface{} { return cloneStringMap(initial) },
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(map[string]string)
			req := input.(kv.Request)
			resp := output.(kv.Response)
			next := cloneStringMap(st)
			switch req.Kind {
			case kv.RequestGet:
				value, found := st[string(req.Key)]
				if resp.Status != kv.StatusOK || resp.Found != found {
					return false, nil
				}
				if found && string(resp.Value) != value {
					return false, nil
				}
				return true, next
			case kv.RequestBatch:
				ok := true
				for _, cond := range req.Conditions {
					value, found := st[string(cond.Key)]
					if found != cond.Found || (cond.Found && value != string(cond.Value)) {
						ok = false
						break
					}
				}
				if ok {
					if resp.Status != kv.StatusOK {
						return false, nil
					}
					for _, op := range req.Ops {
						switch op.Kind {
						case kv.OpPut:
							next[string(op.Key)] = string(op.Value)
						case kv.OpDelete:
							delete(next, string(op.Key))
						}
					}
				} else if resp.Status != kv.StatusAborted {
					return false, nil
				}
				return true, next
			}
			return false, nil
		},
		Equal: func(a, b interface{}) bool {
			left := a.(map[string]string)
			right := b.(map[string]string)
			if len(left) != len(right) {
				return false
			}
			for key, value := range left {
				if right[key] != value {
					return false
				}
			}
			return true
		},
		Hash: func(state interface{}) uint64 {
			st := state.(map[string]string)
			keys := make([]string, 0, len(st))
			for key := range st {
				keys = append(keys, key)
			}
			sortStrings(keys)
			h := uint64(14695981039346656037)
			for _, key := range keys {
				h = hashString(h, key)
				h = hashString(h, st[key])
			}
			return h
		},
		DescribeOperation: func(input, output interface{}) string {
			return fmt.Sprintf("%+v -> %+v", input, output)
		},
		DescribeState: func(state interface{}) string {
			return fmt.Sprintf("%v", state)
		},
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func hashString(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// kvHistoryToOperations converts scenario records to Porcupine operations. It
// copies request and response bytes and indexes clients densely from zero.
func kvHistoryToOperations(t *testing.T, records []HistoryRecord) []porcupine.Operation {
	t.Helper()
	clientIDs := make(map[sim.NodeID]int)
	ops := make([]porcupine.Operation, 0, len(records))
	for _, rec := range records {
		index, ok := clientIDs[rec.ClientID]
		if !ok {
			index = len(clientIDs)
			clientIDs[rec.ClientID] = index
		}
		req := cloneKVRequest(rec.Request)
		resp := rec.Response
		resp.Value = append([]byte(nil), rec.Response.Value...)
		if rec.Call > rec.Return {
			t.Fatalf("operation with call %d > return %d", rec.Call, rec.Return)
		}
		ops = append(ops, porcupine.Operation{
			ClientId: index,
			Input:    req,
			Call:     int64(rec.Call),
			Output:   resp,
			Return:   int64(rec.Return),
		})
	}
	return ops
}

func cloneKVRequest(req kv.Request) kv.Request {
	out := kv.Request{Kind: req.Kind, ClientID: req.ClientID, Seq: req.Seq, Key: append([]byte(nil), req.Key...)}
	for _, cond := range req.Conditions {
		out.Conditions = append(out.Conditions, kv.Condition{
			Key: append([]byte(nil), cond.Key...), Found: cond.Found, Value: append([]byte(nil), cond.Value...),
		})
	}
	for _, op := range req.Ops {
		out.Ops = append(out.Ops, kv.Op{
			Kind: op.Kind, Key: append([]byte(nil), op.Key...), Value: append([]byte(nil), op.Value...),
		})
	}
	return out
}

func checkKVHistory(t *testing.T, records []HistoryRecord) {
	t.Helper()
	checkKVHistoryWithModel(t, records, kvPorcupineModel())
}

func checkKVHistoryWithModel(t *testing.T, records []HistoryRecord, model porcupine.Model) {
	t.Helper()
	ops := kvHistoryToOperations(t, records)
	result := porcupine.CheckOperationsTimeout(model, ops, 30*time.Second)
	if result != porcupine.Ok {
		t.Fatalf("history not linearizable: %s (%d operations)", result, len(ops))
	}
}

func runKVForHistory(t *testing.T, seed uint64, end sim.Tick, drop int) []HistoryRecord {
	t.Helper()
	run, _ := newKVWithTrace(t, seed, end)
	if drop > 0 {
		if err := run.Sim.SetDropPermille(drop); err != nil {
			t.Fatalf("set drop: %v", err)
		}
	}
	if err := run.Sim.RunUntil(end); err != nil {
		t.Fatalf("run: %v", err)
	}
	return run.History.Records()
}

func TestKVLinearizable(t *testing.T) {
	records := runKVForHistory(t, 42, DefaultKVEnd, 0)
	if len(records) == 0 {
		t.Fatal("no completed operations")
	}
	checkKVHistory(t, records)
}

func TestKVLinearizableWithRetries(t *testing.T) {
	records := runKVForHistory(t, 7, DefaultKVEnd, 300)
	if len(records) == 0 {
		t.Fatal("no completed operations")
	}
	checkKVHistory(t, records)
}

func TestPorcupineAcceptsRealHistory(t *testing.T) {
	records := runKVForHistory(t, 42, DefaultKVEnd, 0)
	checkKVHistory(t, records)
}

func TestPorcupineCatchesStaleRead(t *testing.T) {
	records := runKVForHistory(t, 42, DefaultKVEnd, 0)
	found := false
	for i := range records {
		if records[i].Request.Kind == kv.RequestGet && records[i].Response.Found {
			records[i].Response.Value = []byte("\xffstale-value")
			found = true
			break
		}
	}
	if !found {
		t.Skip("history has no successful get")
	}
	if result := porcupine.CheckOperationsTimeout(kvPorcupineModel(),
		kvHistoryToOperations(t, records), 30*time.Second); result != porcupine.Illegal {
		t.Fatalf("stale read result = %s, want Illegal", result)
	}
}

func TestPorcupineCatchesLostWrite(t *testing.T) {
	records := runKVForHistory(t, 42, DefaultKVEnd, 0)
	// Find a successful put whose value is later observed by a completed get,
	// and remove that put from the history.
	removed := -1
	var value []byte
	for i, rec := range records {
		if rec.Request.Kind != kv.RequestBatch || rec.Response.Status != kv.StatusOK {
			continue
		}
		for _, op := range rec.Request.Ops {
			if op.Kind != kv.OpPut {
				continue
			}
			for j := i + 1; j < len(records); j++ {
				if records[j].Request.Kind != kv.RequestGet || !records[j].Response.Found {
					continue
				}
				if string(records[j].Request.Key) == string(op.Key) &&
					string(records[j].Response.Value) == string(op.Value) {
					removed = i
					value = append([]byte(nil), op.Value...)
					break
				}
			}
			if removed >= 0 {
				break
			}
		}
		if removed >= 0 {
			break
		}
	}
	if removed < 0 {
		t.Skip("no observed put in history")
	}
	_ = value
	reduced := append([]HistoryRecord(nil), records[:removed]...)
	reduced = append(reduced, records[removed+1:]...)
	if result := porcupine.CheckOperationsTimeout(kvPorcupineModel(),
		kvHistoryToOperations(t, reduced), 30*time.Second); result != porcupine.Illegal {
		t.Fatalf("lost write result = %s, want Illegal", result)
	}
}
