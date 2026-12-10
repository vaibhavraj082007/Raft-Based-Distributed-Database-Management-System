package kv

import (
	"fmt"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
)

const (
	tagDomainRaft    uint64 = 1
	tagDomainStorage uint64 = 2
	tagDomainShift          = 62
	tagPayloadMask          = (uint64(1) << tagDomainShift) - 1
)

func encodeTag(domain, tag uint64) uint64 {
	if tag > tagPayloadMask {
		panic("kv: sub-actor tag exceeds the namespace payload")
	}
	return (domain << tagDomainShift) | tag
}

func decodeTag(encoded uint64) (domain, tag uint64) {
	return encoded >> tagDomainShift, encoded & tagPayloadMask
}

// subEnv gives one embedded actor a namespaced view of the shared disk and
// network. All callbacks run on the simulator goroutine.
type subEnv struct {
	parent           sim.Env
	domain           uint64
	prefix           string
	deliver          func(sim.Message)
	forbidClientResp bool
}

func (e *subEnv) ID() sim.NodeID { return e.parent.ID() }

func (e *subEnv) Now() sim.Tick { return e.parent.Now() }

func (e *subEnv) Send(to sim.NodeID, kind string, payload []byte) {
	if e.forbidClientResp && kind == raft.KindClientResponse {
		panic("kv: Raft attempted to send a client response while suppression is enabled")
	}
	if to == e.parent.ID() {
		e.deliver(sim.Message{From: e.parent.ID(), To: to, Kind: kind, Payload: cloneBytes(payload)})
		return
	}
	if e.domain == tagDomainStorage {
		panic(fmt.Sprintf("kv: storage actor attempted to send %q off-node to %d", kind, to))
	}
	e.parent.Send(to, kind, payload)
}

func (e *subEnv) After(delay sim.Tick, tag uint64) sim.TimerID {
	return e.parent.After(delay, encodeTag(e.domain, tag))
}

func (e *subEnv) CancelTimer(id sim.TimerID) { e.parent.CancelTimer(id) }

func (e *subEnv) Uint64() uint64 { return e.parent.Uint64() }

func (e *subEnv) Intn(n int) int { return e.parent.Intn(n) }

func (e *subEnv) IntRange(min, max int) int { return e.parent.IntRange(min, max) }

func (e *subEnv) Int64Range(min, max int64) int64 { return e.parent.Int64Range(min, max) }

func (e *subEnv) Chance(permille int) bool { return e.parent.Chance(permille) }

func (e *subEnv) Read(tag uint64, name string, off, n int64) {
	e.parent.Read(encodeTag(e.domain, tag), e.prefix+name, off, n)
}

func (e *subEnv) Append(tag uint64, name string, data []byte) {
	e.parent.Append(encodeTag(e.domain, tag), e.prefix+name, data)
}

func (e *subEnv) Replace(tag uint64, name string, data []byte) {
	e.parent.Replace(encodeTag(e.domain, tag), e.prefix+name, data)
}

func (e *subEnv) SyncFile(tag uint64, name string) {
	e.parent.SyncFile(encodeTag(e.domain, tag), e.prefix+name)
}

func (e *subEnv) Sync(uint64) {
	panic("kv: sub-actors must use SyncFile, not the all-file Sync")
}

func (e *subEnv) List(tag uint64) {
	e.parent.List(encodeTag(e.domain, tag))
}

// filterIO rewrites a List completion into the sub-actor's local namespace.
// All other operations pass through unchanged.
func (e *subEnv) filterIO(ev sim.IOEvent) sim.IOEvent {
	if ev.Op != sim.IOList || ev.Err != nil || ev.Data == nil {
		return ev
	}
	var out []byte
	start := 0
	for start < len(ev.Data) {
		end := start
		for end < len(ev.Data) && ev.Data[end] != '\n' {
			end++
		}
		line := string(ev.Data[start:end])
		start = end + 1
		if len(line) == 0 {
			continue
		}
		tab := -1
		for i := 0; i < len(line); i++ {
			if line[i] == '\t' {
				tab = i
				break
			}
		}
		if tab < 0 {
			panic(fmt.Sprintf("kv: malformed List completion line %q", line))
		}
		name := line[:tab]
		if len(name) < len(e.prefix) || name[:len(e.prefix)] != e.prefix {
			continue
		}
		local := name[len(e.prefix):]
		out = append(out, local...)
		out = append(out, line[tab:]...)
		out = append(out, '\n')
	}
	ev.Data = out
	return ev
}
