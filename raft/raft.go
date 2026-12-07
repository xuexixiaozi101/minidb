package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"time"
)

type progress struct {
	matchIndex   uint64
	nextIndex    uint64
	recentActive bool
}

type pendingRead struct {
	index uint64
	from  uint64
	ctx   []byte
	acks  map[uint64]bool
}

// Raft is a deterministic, I/O-free Raft consensus state machine implementing:
//   - Leader election with randomized timeouts and PreVote
//   - Log replication with fast conflict backtracking and Figure 8 commit safety
//   - Follower proposal forwarding (MsgProp)
//   - CheckQuorum leader step-down on partition
//   - Linearizable ReadIndex via quorum heartbeat confirmation
type Raft struct {
	id    uint64
	peers []uint64

	term   uint64
	vote   uint64
	commit uint64

	// log[0] is always the dummy sentinel Entry{Term: 0, Index: 0};
	// log[i] has Index == i.
	log       []Entry
	persisted uint64
	applied   uint64

	role Role
	lead uint64

	electionTick              int
	heartbeatTick             int
	electionElapsed           int
	heartbeatElapsed          int
	randomizedElectionTimeout int
	checkQuorum               bool
	preVote                   bool

	rng *rand.Rand

	votes        map[uint64]bool
	prs          map[uint64]*progress
	pendingReads map[string]*pendingRead

	msgs       []Message
	readStates []ReadState

	prevHardState HardState
	prevSoftState SoftState
}

// NewRaft creates and initializes a deterministic Raft state machine.
func NewRaft(cfg Config) (*Raft, error) {
	if cfg.ID == 0 {
		return nil, fmt.Errorf("raft: node ID must be > 0")
	}
	if len(cfg.Peers) == 0 {
		return nil, fmt.Errorf("raft: peers must not be empty")
	}
	if !slices.Contains(cfg.Peers, cfg.ID) {
		return nil, fmt.Errorf("raft: peers %v does not contain self ID %d", cfg.Peers, cfg.ID)
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.HeartbeatTick >= cfg.ElectionTick {
		return nil, fmt.Errorf("raft: heartbeatTick(%d) must be < electionTick(%d)", cfg.HeartbeatTick, cfg.ElectionTick)
	}

	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)

	r := &Raft{
		id:            cfg.ID,
		peers:         peers,
		log:           []Entry{{Term: 0, Index: 0}},
		role:          StateFollower,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		checkQuorum:   cfg.CheckQuorum,
		preVote:       cfg.PreVote,
		rng:           rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)*1000003)),
		pendingReads:  make(map[string]*pendingRead),
	}

	// Restore persisted log entries from WAL (if restarting).
	for _, e := range cfg.Entries {
		if e.Index == 0 {
			continue
		}
		if e.Index <= r.lastIndex() {
			r.log = r.log[:e.Index]
		}
		r.log = append(r.log, e)
	}
	r.persisted = r.lastIndex()

	if !IsEmptyHardState(cfg.HardState) {
		r.term = cfg.HardState.Term
		r.vote = cfg.HardState.Vote
		r.commit = min(cfg.HardState.Commit, r.lastIndex())
		r.prevHardState = HardState{Term: r.term, Vote: r.vote, Commit: r.commit}
	}

	r.prevSoftState = SoftState{Lead: r.lead, RaftState: r.role}
	r.resetRandomizedElectionTimeout()
	return r, nil
}

func (r *Raft) quorum() int {
	return len(r.peers)/2 + 1
}

func (r *Raft) lastIndex() uint64 {
	return uint64(len(r.log) - 1)
}

func (r *Raft) lastTerm() uint64 {
	return r.log[len(r.log)-1].Term
}

func (r *Raft) termAt(idx uint64) uint64 {
	if idx >= uint64(len(r.log)) {
		return 0
	}
	return r.log[idx].Term
}

func (r *Raft) isUpToDate(lastIdx, lastTerm uint64) bool {
	myLastTerm := r.lastTerm()
	if lastTerm != myLastTerm {
		return lastTerm > myLastTerm
	}
	return lastIdx >= r.lastIndex()
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTick + r.rng.Intn(r.electionTick)
}

func (r *Raft) send(m Message) {
	if m.From == 0 {
		m.From = r.id
	}
	if m.To == 0 || m.To == r.id {
		return
	}
	r.msgs = append(r.msgs, m)
}

func (r *Raft) becomeFollower(term, lead uint64) {
	r.role = StateFollower
	r.lead = lead
	if term > r.term {
		r.term = term
		r.vote = 0
	}
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = nil
	r.prs = nil
	r.pendingReads = make(map[string]*pendingRead)
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomePreCandidate() {
	r.role = StatePreCandidate
	r.lead = 0
	r.electionElapsed = 0
	r.votes = map[uint64]bool{r.id: true}
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomeCandidate() {
	r.role = StateCandidate
	r.lead = 0
	r.term++
	r.vote = r.id
	r.electionElapsed = 0
	r.votes = map[uint64]bool{r.id: true}
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomeLeader() {
	r.role = StateLeader
	r.lead = r.id
	r.heartbeatElapsed = 0
	r.electionElapsed = 0
	r.votes = nil
	r.pendingReads = make(map[string]*pendingRead)

	nextIdx := r.lastIndex() + 1
	r.prs = make(map[uint64]*progress, len(r.peers))
	for _, p := range r.peers {
		r.prs[p] = &progress{
			matchIndex:   0,
			nextIndex:    nextIdx,
			recentActive: true,
		}
	}
	r.prs[r.id].matchIndex = r.lastIndex()

	// Append empty no-op entry in the new term (Raft §5.4.2 & §8) so prior-term entries
	// and ReadIndex requests can be committed immediately.
	r.appendEntries([]Entry{{Data: nil}})
	r.bcastAppend()
}

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() {
	switch r.role {
	case StateFollower, StatePreCandidate, StateCandidate:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			r.campaign()
		}
	case StateLeader:
		r.electionElapsed++
		if r.electionElapsed >= r.electionTick {
			r.electionElapsed = 0
			if r.checkQuorum && !r.checkQuorumActive() {
				r.becomeFollower(r.term, 0)
				return
			}
		}
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTick {
			r.heartbeatElapsed = 0
			r.bcastHeartbeat(nil)
		}
	}
}

func (r *Raft) checkQuorumActive() bool {
	active := 0
	for _, p := range r.peers {
		if p == r.id {
			active++
			continue
		}
		if pr := r.prs[p]; pr != nil && pr.recentActive {
			active++
			pr.recentActive = false
		}
	}
	return active >= r.quorum()
}

func (r *Raft) campaign() {
	if len(r.peers) == 1 {
		r.becomeCandidate()
		r.becomeLeader()
		return
	}

	if r.preVote {
		r.becomePreCandidate()
		lastIdx, lastTerm := r.lastIndex(), r.lastTerm()
		for _, p := range r.peers {
			if p == r.id {
				continue
			}
			r.send(Message{
				Type:    MsgPreVote,
				To:      p,
				Term:    r.term + 1,
				Index:   lastIdx,
				LogTerm: lastTerm,
			})
		}
		return
	}

	r.startRealElection()
}

func (r *Raft) startRealElection() {
	r.becomeCandidate()
	if len(r.peers) == 1 {
		r.becomeLeader()
		return
	}
	lastIdx, lastTerm := r.lastIndex(), r.lastTerm()
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgVote,
			To:      p,
			Term:    r.term,
			Index:   lastIdx,
			LogTerm: lastTerm,
		})
	}
}

func (r *Raft) appendEntries(entries []Entry) {
	li := r.lastIndex()
	for i := range entries {
		e := Entry{
			Term:  r.term,
			Index: li + uint64(i) + 1,
			Data:  slices.Clone(entries[i].Data),
		}
		r.log = append(r.log, e)
	}
	if pr := r.prs[r.id]; pr != nil {
		pr.matchIndex = r.lastIndex()
		pr.nextIndex = r.lastIndex() + 1
	}
	r.maybeCommit()
}

func (r *Raft) bcastAppend() {
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		r.sendAppend(p)
	}
}

func (r *Raft) sendAppend(to uint64) {
	pr := r.prs[to]
	if pr == nil {
		return
	}
	prevIdx := pr.nextIndex - 1
	if prevIdx > r.lastIndex() {
		prevIdx = r.lastIndex()
	}
	prevTerm := r.termAt(prevIdx)

	var ents []Entry
	if pr.nextIndex <= r.lastIndex() {
		src := r.log[pr.nextIndex:]
		ents = make([]Entry, len(src))
		for i, e := range src {
			ents[i] = Entry{Term: e.Term, Index: e.Index, Data: slices.Clone(e.Data)}
		}
	}

	r.send(Message{
		Type:    MsgApp,
		To:      to,
		Term:    r.term,
		Index:   prevIdx,
		LogTerm: prevTerm,
		Entries: ents,
		Commit:  r.commit,
	})
}

func (r *Raft) bcastHeartbeat(ctx []byte) {
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgHeartbeat,
			To:      p,
			Term:    r.term,
			Commit:  min(r.commit, r.prs[p].matchIndex),
			Context: slices.Clone(ctx),
		})
	}
}

func (r *Raft) maybeCommit() bool {
	if r.role != StateLeader {
		return false
	}
	matches := make([]uint64, 0, len(r.peers))
	for _, p := range r.peers {
		matches = append(matches, r.prs[p].matchIndex)
	}
	slices.Sort(matches)
	quorumMatch := matches[len(matches)-r.quorum()]

	// Raft paper §5.4.2 (Figure 8): a leader may only commit entries from its own current term.
	if quorumMatch > r.commit && r.termAt(quorumMatch) == r.term {
		r.commit = quorumMatch
		return true
	}
	return false
}

// Step processes an incoming Raft RPC or local request (MsgProp / MsgReadIndex).
func (r *Raft) Step(m Message) error {
	// Term checks (PreVote does not force term bumps on receivers).
	if m.Type == MsgPreVote {
		r.handlePreVote(m)
		return nil
	}
	if m.Type == MsgPreVoteResp {
		if r.role == StatePreCandidate {
			r.handlePreVoteResp(m)
		}
		return nil
	}

	if m.Term > r.term {
		lead := uint64(0)
		if m.Type == MsgApp || m.Type == MsgHeartbeat {
			lead = m.From
		}
		r.becomeFollower(m.Term, lead)
	} else if m.Term > 0 && m.Term < r.term {
		// Reject stale-term RPCs so partitioned old leaders/candidates step down.
		switch m.Type {
		case MsgVote:
			r.send(Message{Type: MsgVoteResp, To: m.From, Term: r.term, Reject: true})
		case MsgApp:
			r.send(Message{Type: MsgAppResp, To: m.From, Term: r.term, Reject: true})
		case MsgHeartbeat:
			r.send(Message{Type: MsgHeartbeatResp, To: m.From, Term: r.term})
		}
		return nil
	}

	switch m.Type {
	case MsgVote:
		r.handleVote(m)
	case MsgVoteResp:
		if r.role == StateCandidate {
			r.handleVoteResp(m)
		}
	case MsgApp:
		r.handleAppendEntries(m)
	case MsgAppResp:
		if r.role == StateLeader {
			r.handleAppendResp(m)
		}
	case MsgHeartbeat:
		r.handleHeartbeat(m)
	case MsgHeartbeatResp:
		if r.role == StateLeader {
			r.handleHeartbeatResp(m)
		}
	case MsgProp:
		return r.handleProposal(m)
	case MsgReadIndex:
		return r.handleReadIndex(m)
	case MsgReadIndexResp:
		if r.role == StateFollower {
			r.readStates = append(r.readStates, ReadState{
				Index:      m.Index,
				RequestCtx: slices.Clone(m.Context),
			})
		}
	}
	return nil
}

func (r *Raft) handlePreVote(m Message) {
	// Reject PreVote if we currently have an active leader (prevents partitioned node disruption).
	inLease := r.checkQuorum && r.lead != 0 && r.lead != m.From && r.electionElapsed < r.electionTick
	canGrant := !inLease && m.Term >= r.term && r.isUpToDate(m.Index, m.LogTerm)
	r.send(Message{
		Type:   MsgPreVoteResp,
		To:     m.From,
		Term:   r.term,
		Reject: !canGrant,
	})
}

func (r *Raft) handlePreVoteResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if _, seen := r.votes[m.From]; seen {
		return
	}
	r.votes[m.From] = !m.Reject

	granted, rejected := 0, 0
	for _, ok := range r.votes {
		if ok {
			granted++
		} else {
			rejected++
		}
	}
	if granted >= r.quorum() {
		r.startRealElection()
	} else if rejected >= r.quorum() {
		r.becomeFollower(r.term, 0)
	}
}

func (r *Raft) handleVote(m Message) {
	// Reject Vote if CheckQuorum sees an active leader and request is not higher term.
	inLease := r.checkQuorum && r.lead != 0 && r.lead != m.From && r.electionElapsed < r.electionTick
	canVote := !inLease && (r.vote == 0 || r.vote == m.From) && r.isUpToDate(m.Index, m.LogTerm)
	if canVote {
		r.vote = m.From
		r.electionElapsed = 0
		r.send(Message{Type: MsgVoteResp, To: m.From, Term: r.term, Reject: false})
		return
	}
	r.send(Message{Type: MsgVoteResp, To: m.From, Term: r.term, Reject: true})
}

func (r *Raft) handleVoteResp(m Message) {
	if _, seen := r.votes[m.From]; seen {
		return
	}
	r.votes[m.From] = !m.Reject

	granted, rejected := 0, 0
	for _, ok := range r.votes {
		if ok {
			granted++
		} else {
			rejected++
		}
	}
	if granted >= r.quorum() {
		r.becomeLeader()
	} else if rejected >= r.quorum() {
		r.becomeFollower(r.term, 0)
	}
}

func (r *Raft) handleAppendEntries(m Message) {
	if r.role != StateFollower {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.lead = m.From
		r.electionElapsed = 0
	}

	// Consistency check on (PrevLogIndex = m.Index, PrevLogTerm = m.LogTerm).
	if m.Index > r.lastIndex() {
		r.send(Message{
			Type:       MsgAppResp,
			To:         m.From,
			Term:       r.term,
			Reject:     true,
			RejectHint: r.lastIndex() + 1,
		})
		return
	}
	if r.termAt(m.Index) != m.LogTerm {
		conflictTerm := r.termAt(m.Index)
		firstIdx := m.Index
		for firstIdx > 1 && r.termAt(firstIdx-1) == conflictTerm {
			firstIdx--
		}
		r.send(Message{
			Type:         MsgAppResp,
			To:           m.From,
			Term:         r.term,
			Reject:       true,
			RejectHint:   firstIdx,
			ConflictTerm: conflictTerm,
		})
		return
	}

	// Append entries, truncating any conflicting suffix.
	for _, ent := range m.Entries {
		if ent.Index <= r.lastIndex() {
			if r.termAt(ent.Index) != ent.Term {
				r.log = r.log[:ent.Index]
				if r.persisted >= ent.Index {
					r.persisted = ent.Index - 1
				}
				r.log = append(r.log, Entry{Term: ent.Term, Index: ent.Index, Data: slices.Clone(ent.Data)})
			}
		} else if ent.Index == r.lastIndex()+1 {
			r.log = append(r.log, Entry{Term: ent.Term, Index: ent.Index, Data: slices.Clone(ent.Data)})
		}
	}

	lastNewIdx := m.Index + uint64(len(m.Entries))
	if m.Commit > r.commit {
		r.commit = min(m.Commit, lastNewIdx)
	}

	r.send(Message{
		Type:   MsgAppResp,
		To:     m.From,
		Term:   r.term,
		Index:  r.lastIndex(),
		Reject: false,
	})
}

func (r *Raft) handleAppendResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true

	if m.Reject {
		// Fast conflict backtrack using ConflictTerm and RejectHint.
		nextIdx := m.RejectHint
		if m.ConflictTerm > 0 {
			for i := r.lastIndex(); i >= 1; i-- {
				if r.termAt(i) == m.ConflictTerm {
					nextIdx = i + 1
					break
				}
			}
		}
		if nextIdx < 1 {
			nextIdx = 1
		}
		if nextIdx > r.lastIndex()+1 {
			nextIdx = r.lastIndex() + 1
		}
		pr.nextIndex = nextIdx
		r.sendAppend(m.From)
		return
	}

	if m.Index > pr.matchIndex {
		pr.matchIndex = m.Index
		pr.nextIndex = m.Index + 1
		if r.maybeCommit() {
			r.bcastAppend()
		}
	}
}

func (r *Raft) handleHeartbeat(m Message) {
	if r.role != StateFollower {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.lead = m.From
		r.electionElapsed = 0
	}
	if m.Commit > r.commit {
		r.commit = min(m.Commit, r.lastIndex())
	}
	r.send(Message{
		Type:    MsgHeartbeatResp,
		To:      m.From,
		Term:    r.term,
		Context: slices.Clone(m.Context),
	})
}

func (r *Raft) handleHeartbeatResp(m Message) {
	if pr := r.prs[m.From]; pr != nil {
		pr.recentActive = true
		if pr.matchIndex < r.lastIndex() {
			r.sendAppend(m.From)
		}
	}

	if len(m.Context) == 0 {
		return
	}
	key := string(m.Context)
	pr, ok := r.pendingReads[key]
	if !ok {
		return
	}
	pr.acks[m.From] = true
	if len(pr.acks) >= r.quorum() {
		delete(r.pendingReads, key)
		if pr.from == r.id {
			r.readStates = append(r.readStates, ReadState{
				Index:      pr.index,
				RequestCtx: slices.Clone(pr.ctx),
			})
		} else {
			r.send(Message{
				Type:    MsgReadIndexResp,
				To:      pr.from,
				Term:    r.term,
				Index:   pr.index,
				Context: slices.Clone(pr.ctx),
			})
		}
	}
}

func (r *Raft) handleProposal(m Message) error {
	switch r.role {
	case StateLeader:
		r.appendEntries(m.Entries)
		r.bcastAppend()
		return nil
	case StateFollower:
		if r.lead == 0 {
			return ErrProposalDropped
		}
		m.From = r.id
		m.To = r.lead
		m.Term = r.term
		r.send(m)
		return nil
	default:
		return ErrProposalDropped
	}
}

func (r *Raft) handleReadIndex(m Message) error {
	switch r.role {
	case StateLeader:
		// Ensure the leader has committed at least one entry in its current term before serving ReadIndex.
		if r.termAt(r.commit) != r.term {
			return nil
		}
		from := m.From
		if from == 0 {
			from = r.id
		}
		if len(r.peers) == 1 {
			r.readStates = append(r.readStates, ReadState{
				Index:      r.commit,
				RequestCtx: slices.Clone(m.Context),
			})
			return nil
		}
		key := string(m.Context)
		r.pendingReads[key] = &pendingRead{
			index: r.commit,
			from:  from,
			ctx:   slices.Clone(m.Context),
			acks:  map[uint64]bool{r.id: true},
		}
		r.bcastHeartbeat(m.Context)
		return nil

	case StateFollower:
		if r.lead == 0 {
			return nil
		}
		r.send(Message{
			Type:    MsgReadIndex,
			From:    r.id,
			To:      r.lead,
			Term:    r.term,
			Context: slices.Clone(m.Context),
		})
		return nil
	default:
		return nil
	}
}

// HasReady reports whether there are pending state changes, entries, messages, or read states.
func (r *Raft) HasReady() bool {
	if r.softStateChanged() || r.hardStateChanged() {
		return true
	}
	if r.lastIndex() > r.persisted || r.commit > r.applied {
		return true
	}
	return len(r.msgs) > 0 || len(r.readStates) > 0
}

// Ready builds a snapshot of all pending actions for the host application to process.
func (r *Raft) Ready() Ready {
	var rd Ready

	if r.softStateChanged() {
		ss := SoftState{Lead: r.lead, RaftState: r.role}
		rd.SoftState = &ss
	}
	if r.hardStateChanged() {
		hs := HardState{Term: r.term, Vote: r.vote, Commit: r.commit}
		rd.HardState = &hs
	}
	if r.lastIndex() > r.persisted {
		src := r.log[r.persisted+1:]
		rd.Entries = make([]Entry, len(src))
		for i, e := range src {
			rd.Entries[i] = Entry{Term: e.Term, Index: e.Index, Data: slices.Clone(e.Data)}
		}
	}
	if r.commit > r.applied {
		src := r.log[r.applied+1 : r.commit+1]
		rd.CommittedEntries = make([]Entry, len(src))
		for i, e := range src {
			rd.CommittedEntries[i] = Entry{Term: e.Term, Index: e.Index, Data: slices.Clone(e.Data)}
		}
	}
	if len(r.msgs) > 0 {
		rd.Messages = r.msgs
		r.msgs = nil
	}
	if len(r.readStates) > 0 {
		rd.ReadStates = r.readStates
		r.readStates = nil
	}
	return rd
}

// Advance marks the previously returned Ready as persisted and applied.
func (r *Raft) Advance(rd Ready) {
	if rd.SoftState != nil {
		r.prevSoftState = *rd.SoftState
	}
	if rd.HardState != nil {
		r.prevHardState = *rd.HardState
	}
	if n := len(rd.Entries); n > 0 {
		last := rd.Entries[n-1].Index
		if last > r.persisted {
			r.persisted = last
		}
	}
	if n := len(rd.CommittedEntries); n > 0 {
		last := rd.CommittedEntries[n-1].Index
		if last > r.applied {
			r.applied = last
		}
	}
}

func (r *Raft) softStateChanged() bool {
	return r.lead != r.prevSoftState.Lead || r.role != r.prevSoftState.RaftState
}

func (r *Raft) hardStateChanged() bool {
	return r.term != r.prevHardState.Term || r.vote != r.prevHardState.Vote || r.commit != r.prevHardState.Commit
}
