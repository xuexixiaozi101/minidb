package raft

import "errors"

var (
	// ErrStopped is returned when an operation is invoked on a stopped Node.
	ErrStopped = errors.New("raft: stopped")
	// ErrProposalDropped is returned when a proposal cannot be accepted (e.g., no leader).
	ErrProposalDropped = errors.New("raft: proposal dropped")
)

// Role represents the state of a node in the Raft consensus protocol.
type Role uint8

const (
	StateFollower Role = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (r Role) String() string {
	switch r {
	case StateFollower:
		return "Follower"
	case StatePreCandidate:
		return "PreCandidate"
	case StateCandidate:
		return "Candidate"
	case StateLeader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// MessageType identifies the kind of Raft RPC or internal message.
type MessageType uint8

const (
	MsgPreVote MessageType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgProp
	MsgReadIndex
	MsgReadIndexResp
)

// Entry represents a single Raft log entry.
type Entry struct {
	Term  uint64 `json:"term"`
	Index uint64 `json:"index"`
	Data  []byte `json:"data,omitempty"`
}

// HardState holds the persistent Raft state that must be saved to stable storage
// before sending outbound messages.
type HardState struct {
	Term   uint64 `json:"term"`
	Vote   uint64 `json:"vote"`
	Commit uint64 `json:"commit"`
}

// IsEmptyHardState reports whether hs is nil or all zero.
func IsEmptyHardState(hs *HardState) bool {
	return hs == nil || (hs.Term == 0 && hs.Vote == 0 && hs.Commit == 0)
}

// SoftState holds volatile Raft state useful for observation (leadership, role).
type SoftState struct {
	Lead      uint64
	RaftState Role
}

// ReadState carries the confirmed linearizable commit index for a ReadIndex request.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// Message is the unified wire message exchanged between Raft peers.
type Message struct {
	Type         MessageType `json:"type"`
	From         uint64      `json:"from"`
	To           uint64      `json:"to"`
	Term         uint64      `json:"term"`
	LogTerm      uint64      `json:"log_term,omitempty"`
	Index        uint64      `json:"index,omitempty"`
	Entries      []Entry     `json:"entries,omitempty"`
	Commit       uint64      `json:"commit,omitempty"`
	Reject       bool        `json:"reject,omitempty"`
	RejectHint   uint64      `json:"reject_hint,omitempty"`
	ConflictTerm uint64      `json:"conflict_term,omitempty"`
	Context      []byte      `json:"context,omitempty"`
}

// Ready encapsulates state updates, unstable entries, committed entries, outbound messages,
// and confirmed read states produced by the Raft state machine.
type Ready struct {
	SoftState        *SoftState
	HardState        *HardState
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
}

// Config configures a Raft state machine instance.
type Config struct {
	ID            uint64
	Peers         []uint64
	ElectionTick  int
	HeartbeatTick int
	CheckQuorum   bool
	PreVote       bool

	// Optional initial persistent state restored from WAL on restart.
	HardState *HardState
	Entries   []Entry
}
