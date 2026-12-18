package raft

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// walRecord is one JSON line of the write-ahead log.
type walRecord struct {
	Type     string   `json:"type"` // "meta" or "entry"
	Term     int64    `json:"term,omitempty"`
	VotedFor string   `json:"votedFor,omitempty"`
	Entry    LogEntry `json:"entry,omitempty"`
}

// WAL is an append-only, fsync-per-record write-ahead log. It persists the
// node's term/vote and every log entry so a restarted node rejoins the
// cluster without losing voted state. On log truncation (a follower
// overwriting conflicting entries) the file is rewritten from the mirror.
type WAL struct {
	mu          sync.Mutex
	path        string
	f           *os.File
	CurrentTerm int64
	VotedFor    string
	Entries     []LogEntry // 1-based mirror of the raft log; Entries[0] is a dummy
}

// OpenWAL opens (creating if needed) the WAL at path and replays it to
// restore persisted state.
func OpenWAL(path string) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}
	w := &WAL{path: path, f: f, Entries: []LogEntry{{}}}
	if err := w.replay(); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

func (w *WAL) replay() error {
	sc := bufio.NewScanner(w.f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec walRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return fmt.Errorf("corrupt wal record: %w", err)
		}
		switch rec.Type {
		case "meta":
			if rec.Term > w.CurrentTerm {
				w.CurrentTerm = rec.Term
				w.VotedFor = rec.VotedFor
			}
		case "entry":
			last := w.Entries[len(w.Entries)-1].Index
			if rec.Entry.Index <= last {
				w.Entries = w.Entries[:rec.Entry.Index]
			}
			w.Entries = append(w.Entries, rec.Entry)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("read wal: %w", err)
	}
	return w.rewriteLocked()
}

// rewriteLocked rewrites the whole file from the in-memory mirror so the file
// never contains records superseded by a truncation.
func (w *WAL) rewriteLocked() error {
	if err := w.f.Truncate(0); err != nil {
		return err
	}
	if _, err := w.f.Seek(0, 0); err != nil {
		return err
	}
	bw := bufio.NewWriter(w.f)
	enc := json.NewEncoder(bw)
	if w.CurrentTerm > 0 {
		if err := enc.Encode(walRecord{Type: "meta", Term: w.CurrentTerm, VotedFor: w.VotedFor}); err != nil {
			return err
		}
	}
	for _, e := range w.Entries[1:] {
		if err := enc.Encode(walRecord{Type: "entry", Entry: e}); err != nil {
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return w.f.Sync()
}

// SaveMeta persists the current term and vote. Raft requires this before
// responding to any RPC in a new term.
func (w *WAL) SaveMeta(term int64, votedFor string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.CurrentTerm = term
	w.VotedFor = votedFor
	rec, err := json.Marshal(walRecord{Type: "meta", Term: term, VotedFor: votedFor})
	if err != nil {
		return err
	}
	if _, err := w.f.Write(append(rec, '\n')); err != nil {
		return err
	}
	return w.f.Sync()
}

// AppendEntry appends one entry to the log and persists it.
func (w *WAL) AppendEntry(e LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	last := w.Entries[len(w.Entries)-1].Index
	if e.Index != last+1 {
		return fmt.Errorf("wal: out-of-order append: have %d, got %d", last, e.Index)
	}
	rec, err := json.Marshal(walRecord{Type: "entry", Entry: e})
	if err != nil {
		return err
	}
	if _, err := w.f.Write(append(rec, '\n')); err != nil {
		return err
	}
	w.Entries = append(w.Entries, e)
	return w.f.Sync()
}

// TruncateFrom drops entries with Index >= index from the log and rewrites
// the file. Used only by followers discarding conflicting entries.
func (w *WAL) TruncateFrom(index int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if index > int64(len(w.Entries)) {
		return fmt.Errorf("wal: truncate past end: %d > %d", index, len(w.Entries)-1)
	}
	w.Entries = w.Entries[:index]
	return w.rewriteLocked()
}

// LastIndex returns the index of the last persisted entry (0 when empty).
func (w *WAL) LastIndex() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Entries[len(w.Entries)-1].Index
}

// Close flushes and closes the file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}
