// Package store provides the deterministic state machine MiniRaft replicates:
// an in-memory key/value store driven by JSON-encoded commands.
package store

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Command is the wire format of a state machine command.
type Command struct {
	Op    string `json:"op"` // "set", "get", "delete"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Result is the wire format of an Apply result.
type Result struct {
	Value *string `json:"value,omitempty"`
	Found bool    `json:"found"`
	Error string  `json:"error,omitempty"`
}

// KV is an in-memory key/value store. Apply is called sequentially by the
// raft node, but Get reads for the dashboard go through RLock.
type KV struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *KV { return &KV{data: make(map[string]string)} }

// Apply interprets one command. Reads also travel through the log, which
// makes every operation linearizable: a GET sees all writes committed before
// it, in log order.
func (kv *KV) Apply(command json.RawMessage) (json.RawMessage, error) {
	var cmd Command
	if err := json.Unmarshal(command, &cmd); err != nil {
		res, _ := json.Marshal(Result{Error: "bad command: " + err.Error()})
		return res, nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch cmd.Op {
	case "set":
		kv.data[cmd.Key] = cmd.Value
		res, _ := json.Marshal(Result{Found: true})
		return res, nil
	case "delete":
		_, ok := kv.data[cmd.Key]
		delete(kv.data, cmd.Key)
		res, _ := json.Marshal(Result{Found: ok})
		return res, nil
	case "get":
		v, ok := kv.data[cmd.Key]
		if !ok {
			res, _ := json.Marshal(Result{Found: false})
			return res, nil
		}
		res, _ := json.Marshal(Result{Value: &v, Found: true})
		return res, nil
	default:
		return nil, fmt.Errorf("unknown op %q", cmd.Op)
	}
}

// Len returns the number of live keys (monitoring only).
func (kv *KV) Len() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return len(kv.data)
}
