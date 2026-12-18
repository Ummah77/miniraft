package raft

// lastLogInfo returns the index and term of the last log entry.
// The slice always has a dummy entry at position 0, so it is safe to
// index log[prevLogIndex] whenever prevLogIndex <= lastIndex.
func (n *Node) lastLogInfo() (index, term int64) {
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}

// truncateFromLocked drops entries with Index >= index from the in-memory log
// and from the WAL mirror.
func (n *Node) truncateFromLocked(index int64) {
	n.log = n.log[:index]
	if err := n.wal.TruncateFrom(index); err != nil {
		// Truncation failure means persisted and in-memory state diverge;
		// this is unrecoverable without operator intervention.
		panic("raft: wal truncate failed: " + err.Error())
	}
}

// isUpToDate reports whether the candidate's log is at least as up to date as
// ours: compare last term first, then last index (Raft §5.4.1).
func (n *Node) isUpToDate(candLastIndex, candLastTerm int64) bool {
	lastIdx, lastTerm := n.lastLogInfo()
	if candLastTerm != lastTerm {
		return candLastTerm > lastTerm
	}
	return candLastIndex >= lastIdx
}
