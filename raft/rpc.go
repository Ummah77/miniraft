// Package raft implements the Raft consensus algorithm (elections, log
// replication, commit rules) as described in "In Search of an
// Understandable Consensus Algorithm" (Ongaro & Ousterhout, 2014).
package raft

import "encoding/json"

// State is the role a node currently plays in the cluster.
type State int32

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// LogEntry is a single entry of the replicated log. Command is opaque to
// Raft; the state machine interprets it.
type LogEntry struct {
	Term    int64           `json:"term"`
	Index   int64           `json:"index"`
	Command json.RawMessage `json:"command,omitempty"`
}

// RequestVoteArgs is sent by candidates to gather votes.
type RequestVoteArgs struct {
	Term         int64
	CandidateID  string
	LastLogIndex int64
	LastLogTerm  int64
}

// RequestVoteReply is a peer's answer to a RequestVote.
type RequestVoteReply struct {
	Term        int64
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate log entries and as a
// heartbeat when Entries is empty.
type AppendEntriesArgs struct {
	Term         int64
	LeaderID     string
	PrevLogIndex int64
	PrevLogTerm  int64
	Entries      []LogEntry
	LeaderCommit int64
}

// AppendEntriesReply is a peer's answer to an AppendEntries. ConflictIndex /
// ConflictTerm let the leader back up its nextIndex in one round trip instead
// of decrementing blindly.
type AppendEntriesReply struct {
	Term          int64
	Success       bool
	ConflictIndex int64
	ConflictTerm  int64
}

// Transport sends RPCs to peer nodes. The production implementation is
// HTTPTransport; tests may substitute an in-memory fake.
type Transport interface {
	RequestVote(peerID string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(peerID string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}
