package raft

import (
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// ErrNotLeader is returned when a client request arrives at a node that is
// not the leader. Leader is the node's best guess of who is ("" if unknown).
type ErrNotLeader struct{ Leader string }

func (e ErrNotLeader) Error() string {
	if e.Leader == "" {
		return "not the leader"
	}
	return "not the leader (leader is " + e.Leader + ")"
}

// ErrTimeout is returned when a submitted command is not committed in time
// (for example, the leader lost quorum).
var ErrTimeout = errors.New("timed out waiting for commit")

// Tuning constants. Election timeout is randomized per node in
// [electionMin, electionMax) so split votes resolve quickly.
const (
	electionMin     = 400 * time.Millisecond
	electionMax     = 800 * time.Millisecond
	heartbeatPeriod = 60 * time.Millisecond
	rpcTimeout      = 400 * time.Millisecond
	commitTimeout   = 4 * time.Second
)

// StateMachine is the deterministic replicated state machine. Apply is called
// sequentially, under the node lock, once per committed entry, in log order.
// It must apply the same command to the same state on every node.
type StateMachine interface {
	Apply(command json.RawMessage) (result json.RawMessage, err error)
}

// Status is a snapshot of a node's public state for monitoring.
type Status struct {
	ID          string `json:"id"`
	State       string `json:"state"`
	Term        int64  `json:"term"`
	LeaderID    string `json:"leader_id"`
	CommitIndex int64  `json:"commit_index"`
	LastApplied int64  `json:"last_applied"`
	LogLength   int64  `json:"log_length"`
}

type applyWaiter struct {
	ch chan applyResult
}

type applyResult struct {
	result json.RawMessage
	err    error
}

// Node is a single Raft peer. All exported methods are safe for concurrent
// use; internal fields are guarded by mu.
type Node struct {
	id        string
	peerIDs   []string
	transport Transport
	wal       *WAL
	sm        StateMachine

	mu            sync.Mutex
	cond          *sync.Cond
	state         State
	currentTerm   int64
	votedFor      string
	leaderID      string
	log           []LogEntry // log[0] is a dummy so Index == slice position
	commitIndex   int64
	lastApplied   int64
	nextIndex     map[string]int64
	matchIndex    map[string]int64
	waiters       map[int64][]*applyWaiter
	electDeadline time.Time

	kick     chan struct{} // nudges replicators to send without waiting a tick
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewNode creates a node that has not been started yet. The WAL must already
// be open; any persisted state in it is loaded.
func NewNode(id string, peerIDs []string, transport Transport, wal *WAL, sm StateMachine) *Node {
	if peerIDs == nil {
		peerIDs = []string{}
	}
	n := &Node{
		id:         id,
		peerIDs:    peerIDs,
		transport:  transport,
		wal:        wal,
		sm:         sm,
		log:        []LogEntry{{}},
		nextIndex:  make(map[string]int64),
		matchIndex: make(map[string]int64),
		waiters:    make(map[int64][]*applyWaiter),
		kick:       make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
	}
	n.cond = sync.NewCond(&n.mu)
	n.currentTerm = wal.CurrentTerm
	n.votedFor = wal.VotedFor
	n.log = append(n.log, wal.Entries[1:]...)
	n.commitIndex = 0
	n.lastApplied = 0
	return n
}

// Start launches the background goroutines.
func (n *Node) Start() {
	n.wg.Add(2)
	go n.electionLoop()
	go n.applyLoop()
}

// Stop shuts the node down and waits for its goroutines to exit. It is safe
// to call more than once (a crashed node is stopped again during teardown).
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopCh) })
	n.mu.Lock()
	n.cond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

func (n *Node) resetElectionLocked() {
	n.electDeadline = time.Now().Add(electionMin + time.Duration(rand.Int63n(int64(electionMax-electionMin))))
}

func (n *Node) majority() int { return (len(n.peerIDs)+1)/2 + 1 }

// stepDownLocked adopts a newer term and returns to follower status.
func (n *Node) stepDownLocked(term int64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		if err := n.wal.SaveMeta(term, n.votedFor); err != nil {
			panic("raft: persist term failed: " + err.Error())
		}
	}
	n.state = Follower
	n.resetElectionLocked()
}

// becomeLeaderLocked initializes leader bookkeeping and starts replicators.
func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.id
	lastIdx, _ := n.lastLogInfo()
	for _, p := range n.peerIDs {
		n.nextIndex[p] = lastIdx + 1
		n.matchIndex[p] = 0
	}
	for _, p := range n.peerIDs {
		n.wg.Add(1)
		go n.replicateLoop(p)
	}
}

// --- election ---------------------------------------------------------------

func (n *Node) electionLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		if n.state == Leader || time.Now().Before(n.electDeadline) {
			n.mu.Unlock()
			continue
		}
		n.mu.Unlock()
		n.startElection()
	}
}

// startElection transitions to candidate and solicits votes in parallel.
func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	n.resetElectionLocked()
	term := n.currentTerm
	lastIdx, lastTerm := n.lastLogInfo()
	n.wal.SaveMeta(term, n.id)
	n.mu.Unlock()

	var votes sync.WaitGroup
	var granted atomic.Int32
	granted.Store(1) // we vote for ourselves

	for _, pid := range n.peerIDs {
		votes.Add(1)
		go func(pid string) {
			defer votes.Done()
			reply, err := n.transport.RequestVote(pid, &RequestVoteArgs{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term)
				return
			}
			if n.state != Candidate || n.currentTerm != term || !reply.VoteGranted {
				return
			}
			if granted.Add(1) == int32(n.majority()) {
				n.becomeLeaderLocked()
			}
		}(pid)
	}
}

// handleRequestVote implements the receiver side of RequestVote.
func (n *Node) handleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &RequestVoteReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		reply.Term = n.currentTerm
	}
	grant := n.votedFor == "" || n.votedFor == args.CandidateID
	if grant {
		grant = n.isUpToDate(args.LastLogIndex, args.LastLogTerm)
	}
	if grant {
		n.votedFor = args.CandidateID
		n.resetElectionLocked()
		if err := n.wal.SaveMeta(n.currentTerm, n.votedFor); err != nil {
			panic("raft: persist vote failed: " + err.Error())
		}
	}
	reply.VoteGranted = grant
	return reply
}

// --- replication ------------------------------------------------------------

func (n *Node) replicateLoop(peer string) {
	defer n.wg.Done()
	ticker := time.NewTicker(heartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.kick:
		case <-ticker.C:
		}
		if !n.replicateOnce(peer) {
			return
		}
	}
}

// replicateOnce sends one round of AppendEntries to peer. It returns false
// when the node is no longer the leader of its term.
func (n *Node) replicateOnce(peer string) bool {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return false
	}
	term := n.currentTerm
	ni := n.nextIndex[peer]
	prevIdx := ni - 1
	prevTerm := n.log[prevIdx].Term
	var entries []LogEntry
	lastIdx, _ := n.lastLogInfo()
	if ni <= lastIdx {
		entries = make([]LogEntry, lastIdx-ni+1)
		copy(entries, n.log[ni:])
	}
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := n.transport.AppendEntries(peer, args)
	if err != nil {
		return true // unreachable peer; retry on next tick
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader || n.currentTerm != term {
		return false
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return false
	}
	if reply.Success {
		match := prevIdx + int64(len(entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		n.nextIndex[peer] = match + 1
		n.advanceCommitLocked()
	} else {
		switch {
		case reply.ConflictTerm > 0:
			last := int64(0)
			for i := len(n.log) - 1; i >= 1; i-- {
				if n.log[i].Term == reply.ConflictTerm {
					last = n.log[i].Index
					break
				}
			}
			if last > 0 {
				n.nextIndex[peer] = last + 1
			} else {
				n.nextIndex[peer] = reply.ConflictIndex
			}
		case reply.ConflictIndex > 0:
			n.nextIndex[peer] = reply.ConflictIndex
		default:
			if n.nextIndex[peer] > 1 {
				n.nextIndex[peer]--
			}
		}
	}
	return true
}

// advanceCommitLocked applies the leader commit rule (Raft §5.4.2): an entry
// is committed only once a majority stores it, and only entries from the
// current term commit by counting.
func (n *Node) advanceCommitLocked() {
	lastIdx, _ := n.lastLogInfo()
	for i := n.commitIndex + 1; i <= lastIdx; i++ {
		if n.log[i].Term != n.currentTerm {
			continue
		}
		count := 1
		for _, m := range n.matchIndex {
			if m >= i {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = i
		}
	}
	if n.commitIndex > n.lastApplied {
		n.cond.Broadcast()
	}
}

// handleAppendEntries implements the receiver side of AppendEntries, with the
// conflict-index optimization for fast log backtracking.
func (n *Node) handleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &AppendEntriesReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		reply.Term = n.currentTerm
	} else if n.state != Follower {
		n.state = Follower
		n.resetElectionLocked()
	}
	n.leaderID = args.LeaderID
	n.resetElectionLocked()

	lastIdx, _ := n.lastLogInfo()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		return reply
	}
	if pt := n.log[args.PrevLogIndex].Term; pt != args.PrevLogTerm {
		reply.ConflictTerm = pt
		i := args.PrevLogIndex
		for i > 1 && n.log[i-1].Term == pt {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + int64(i)
		if idx <= lastIdx {
			if n.log[idx].Term == e.Term {
				continue
			}
			n.truncateFromLocked(idx)
			lastIdx = idx - 1
		}
		n.log = append(n.log, e)
		if err := n.wal.AppendEntry(e); err != nil {
			panic("raft: wal append failed: " + err.Error())
		}
		lastIdx = e.Index
	}

	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = args.LeaderCommit
		if n.commitIndex > lastIdx {
			n.commitIndex = lastIdx
		}
		n.cond.Broadcast()
	}
	reply.Success = true
	return reply
}

// --- applying ----------------------------------------------------------------

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for n.lastApplied >= n.commitIndex && n.running() {
			n.cond.Wait()
		}
		if !n.running() {
			n.mu.Unlock()
			return
		}
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			e := n.log[n.lastApplied]
			res, err := n.sm.Apply(e.Command)
			for _, w := range n.waiters[n.lastApplied] {
				w.ch <- applyResult{result: res, err: err}
			}
			delete(n.waiters, n.lastApplied)
		}
		n.mu.Unlock()
	}
}

func (n *Node) running() bool {
	select {
	case <-n.stopCh:
		return false
	default:
		return true
	}
}

// --- client API ---------------------------------------------------------------

// Submit appends a command to the log if this node is the leader and returns
// its log index. The caller learns the result via SubmitAndWait.
func (n *Node) Submit(command json.RawMessage) (int64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader {
		return 0, ErrNotLeader{Leader: n.leaderID}
	}
	idx := n.log[len(n.log)-1].Index + 1
	e := LogEntry{Term: n.currentTerm, Index: idx, Command: command}
	n.log = append(n.log, e)
	if err := n.wal.AppendEntry(e); err != nil {
		panic("raft: wal append failed: " + err.Error())
	}
	select {
	case n.kick <- struct{}{}:
	default:
	}
	return idx, nil
}

// SubmitAndWait appends the command and blocks until it is applied to the
// state machine, returning the state machine's result. Registration happens
// under the same lock as Submit so no applied result can be missed.
func (n *Node) SubmitAndWait(command json.RawMessage, timeout time.Duration) (json.RawMessage, error) {
	n.mu.Lock()
	if n.state != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return nil, ErrNotLeader{Leader: leader}
	}
	idx := n.log[len(n.log)-1].Index + 1
	e := LogEntry{Term: n.currentTerm, Index: idx, Command: command}
	n.log = append(n.log, e)
	if err := n.wal.AppendEntry(e); err != nil {
		n.mu.Unlock()
		panic("raft: wal append failed: " + err.Error())
	}
	w := &applyWaiter{ch: make(chan applyResult, 1)}
	n.waiters[idx] = append(n.waiters[idx], w)
	select {
	case n.kick <- struct{}{}:
	default:
	}
	n.mu.Unlock()

	select {
	case r := <-w.ch:
		return r.result, r.err
	case <-time.After(timeout):
		return nil, ErrTimeout
	case <-n.stopCh:
		return nil, errors.New("node stopped")
	}
}

// Status returns a snapshot for monitoring.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.id,
		State:       n.state.String(),
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LogLength:   n.log[len(n.log)-1].Index,
	}
}

// ID returns the node's configured identifier.
func (n *Node) ID() string { return n.id }
