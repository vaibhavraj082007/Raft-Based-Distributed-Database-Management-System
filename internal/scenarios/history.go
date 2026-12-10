package scenarios

import (
	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

// HistoryRecord is one completed logical client operation. It spans every
// retry and duplicate apply from the first send to the definitive response.
type HistoryRecord struct {
	ClientID sim.NodeID
	Call     sim.Tick
	Return   sim.Tick
	Request  kv.Request
	Response kv.Response
}

// HistoryRecorder collects completed operations in completion order. It is
// owned by one simulation and is never shared between runs.
type HistoryRecorder struct {
	records []HistoryRecord
}

// Record appends one completed operation. Callers must only record definitive
// OK/Aborted results with a matching client and sequence.
func (h *HistoryRecorder) Record(rec HistoryRecord) {
	h.records = append(h.records, rec)
}

// Records returns a shallow copy of the recorded slice. The embedded request
// and response values are immutable once recorded.
func (h *HistoryRecorder) Records() []HistoryRecord {
	out := make([]HistoryRecord, len(h.records))
	copy(out, h.records)
	return out
}
