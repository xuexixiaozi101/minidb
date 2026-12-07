package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// simCluster is a deterministic in-memory network simulator for testing Raft state machines
// under partitions, packet loss, message reordering, and leader crashes.
type simCluster struct {
	nodes       map[uint64]*Raft
	committed   map[uint64][]Entry
	readStates  map[uint64][]ReadState
	isolated    map[uint64]bool
	dropRate    float64
	reorder     bool
	rng         *rand.Rand
	pendingMsgs []Message
}

func newSimCluster(t *testing.T, n int, preVote, checkQuorum bool) *simCluster {
	t.Helper()
	peers := make([]uint64, n)
	for i := range n {
		peers[i] = uint64(i + 1)
	}
	sc := &simCluster{
		nodes:      make(map[uint64]*Raft, n),
		committed:  make(map[uint64][]Entry, n),
		readStates: make(map[uint64][]ReadState, n),
		isolated:   make(map[uint64]bool),
		rng:        rand.New(rand.NewSource(12345)),
	}
	for _, id := range peers {
		r, err := NewRaft(Config{
			ID:            id,
			Peers:         peers,
			ElectionTick:  10,
			HeartbeatTick: 1,
			CheckQuorum:   checkQuorum,
			PreVote:       preVote,
		})
		if err != nil {
			t.Fatalf("NewRaft(%d): %v", id, err)
		}
		// Deterministic RNG per node for reproducible tests.
		r.rng = rand.New(rand.NewSource(1000 + int64(id)*97))
		sc.nodes[id] = r
	}
	return sc
}

func (sc *simCluster) drainReady() {
	for id, r := range sc.nodes {
		if !r.HasReady() {
			continue
		}
		rd := r.Ready()
		sc.committed[id] = append(sc.committed[id], rd.CommittedEntries...)
		sc.readStates[id] = append(sc.readStates[id], rd.ReadStates...)
		sc.pendingMsgs = append(sc.pendingMsgs, rd.Messages...)
		r.Advance(rd)
	}
}

func (sc *simCluster) deliverAll() {
	for round := 0; round < 32; round++ {
		sc.drainReady()
		if len(sc.pendingMsgs) == 0 {
			return
		}
		msgs := sc.pendingMsgs
		sc.pendingMsgs = nil
		if sc.reorder && len(msgs) > 1 {
			sc.rng.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })
		}
		for _, m := range msgs {
			if sc.isolated[m.From] || sc.isolated[m.To] {
				continue
			}
			if sc.dropRate > 0 && sc.rng.Float64() < sc.dropRate {
				continue
			}
			if target, ok := sc.nodes[m.To]; ok {
				_ = target.Step(m)
			}
		}
	}
}

func (sc *simCluster) tickAll(ticks int) {
	for range ticks {
		for _, r := range sc.nodes {
			r.Tick()
		}
		sc.deliverAll()
	}
}

func (sc *simCluster) findLeader(exclude map[uint64]bool) *Raft {
	var leader *Raft
	for id, r := range sc.nodes {
		if exclude[id] {
			continue
		}
		if r.role == StateLeader {
			if leader == nil || r.term > leader.term {
				leader = r
			}
		}
	}
	return leader
}

func (sc *simCluster) committedData(id uint64) []string {
	var out []string
	for _, e := range sc.committed[id] {
		if len(e.Data) > 0 {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func TestRaftElectionAndReElection(t *testing.T) {
	sc := newSimCluster(t, 3, true, true)
	sc.tickAll(40)

	leader := sc.findLeader(nil)
	if leader == nil {
		t.Fatal("expected a leader to be elected")
	}
	oldID, oldTerm := leader.id, leader.term

	// Isolate old leader -> remaining 2 nodes must elect a new leader in a higher term.
	sc.isolated[oldID] = true
	sc.tickAll(50)

	newLeader := sc.findLeader(map[uint64]bool{oldID: true})
	if newLeader == nil || newLeader.id == oldID || newLeader.term <= oldTerm {
		t.Fatalf("expected new leader with term > %d, got %+v", oldTerm, newLeader)
	}
	// Old leader with CheckQuorum must step down (no longer Leader).
	if leader.role == StateLeader {
		t.Fatalf("isolated old leader should step down, still StateLeader")
	}
}

func TestRaftLogReplicationAndConflictBacktrack(t *testing.T) {
	sc := newSimCluster(t, 3, true, true)
	sc.tickAll(40)

	leader := sc.findLeader(nil)
	if leader == nil {
		t.Fatal("no leader elected")
	}

	var followerID uint64
	for id := range sc.nodes {
		if id != leader.id {
			followerID = id
			break
		}
	}

	// Isolate follower and inject divergent uncommitted entries from a DIFFERENT (older) term.
	sc.isolated[followerID] = true
	f := sc.nodes[followerID]
	staleTerm := leader.term
	for i := 0; i < 5; i++ {
		f.log = append(f.log, Entry{Term: staleTerm, Index: f.lastIndex() + 1, Data: []byte("stale")})
	}
	f.persisted = f.lastIndex()

	// Bump cluster to a new term (simulating a new leader elected after the old term's divergence).
	leader.term++
	for id, r := range sc.nodes {
		if id != followerID {
			r.term = leader.term
		}
	}

	// Commit 5 real entries on the leader+quorum in the new term.
	for i := range 5 {
		if err := leader.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte(fmt.Sprintf("cmd-%d", i))}}}); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		sc.deliverAll()
	}
	sc.tickAll(5)

	// Heal partition -> fast conflict backtrack must overwrite divergent entries and converge.
	delete(sc.isolated, followerID)
	sc.tickAll(15)

	want := []string{"cmd-0", "cmd-1", "cmd-2", "cmd-3", "cmd-4"}
	for id := range sc.nodes {
		got := sc.committedData(id)
		if !slices.Equal(got, want) {
			t.Fatalf("node %d committed = %v, want %v", id, got, want)
		}
	}
}

func TestRaftNetworkPartitionAndPreVote(t *testing.T) {
	sc := newSimCluster(t, 3, true, true)
	sc.tickAll(40)

	leader := sc.findLeader(nil)
	if leader == nil {
		t.Fatal("no leader elected")
	}
	var isolatedID uint64
	for id := range sc.nodes {
		if id != leader.id {
			isolatedID = id
			break
		}
	}

	termBefore := leader.term
	sc.isolated[isolatedID] = true
	// Tick many election timeouts while isolatedID is cut off.
	sc.tickAll(80)

	// Because PreVote is enabled, isolated node must NOT inflate its term.
	if sc.nodes[isolatedID].term != termBefore {
		t.Fatalf("PreVote failed: isolated node inflated term %d -> %d", termBefore, sc.nodes[isolatedID].term)
	}

	// Reconnect isolated node: leader must stay leader in the exact same term (zero disruption!).
	delete(sc.isolated, isolatedID)
	sc.tickAll(10)
	if leader.role != StateLeader || leader.term != termBefore {
		t.Fatalf("rejoining node disrupted healthy leader: role=%s term=%d (want Leader term=%d)", leader.role, leader.term, termBefore)
	}
}

func TestRaftFigure8CommitSafety(t *testing.T) {
	// Directly verify Raft paper §5.4.2: leader must NOT commit an entry from an older term
	// merely because it is replicated on a majority, until a current-term entry is committed.
	peers := []uint64{1, 2, 3}
	r, err := NewRaft(Config{
		ID:            1,
		Peers:         peers,
		ElectionTick:  10,
		HeartbeatTick: 1,
		HardState:     &HardState{Term: 2, Vote: 1, Commit: 0},
		Entries:       []Entry{{Term: 1, Index: 1, Data: []byte("old-term")}},
	})
	if err != nil {
		t.Fatalf("NewRaft: %v", err)
	}
	r.role = StateLeader
	r.lead = 1
	r.prs = map[uint64]*progress{
		1: {matchIndex: 1, nextIndex: 2, recentActive: true},
		2: {matchIndex: 1, nextIndex: 2, recentActive: true},
		3: {matchIndex: 0, nextIndex: 2, recentActive: true},
	}

	if r.maybeCommit() {
		t.Fatal("Figure 8 violation: leader committed entry from previous term without a current-term entry")
	}

	// Once a current-term entry (index 2, term 2) is replicated to quorum, both commit!
	r.log = append(r.log, Entry{Term: 2, Index: 2, Data: []byte("cur-term")})
	r.prs[1].matchIndex = 2
	r.prs[2].matchIndex = 2
	if !r.maybeCommit() || r.commit != 2 {
		t.Fatalf("expected commit to advance to 2, got commit=%d", r.commit)
	}
}

func TestRaftReadIndexOnLeaderAndFollower(t *testing.T) {
	sc := newSimCluster(t, 3, true, true)
	sc.tickAll(40)

	leader := sc.findLeader(nil)
	if leader == nil {
		t.Fatal("no leader elected")
	}
	var follower *Raft
	for _, r := range sc.nodes {
		if r.id != leader.id {
			follower = r
			break
		}
	}

	if err := leader.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte("x=1")}}}); err != nil {
		t.Fatalf("propose: %v", err)
	}
	sc.deliverAll()

	// 1. ReadIndex on Leader
	ctxL := []byte("read-L")
	_ = leader.Step(Message{Type: MsgReadIndex, Context: ctxL})
	sc.deliverAll()
	if len(sc.readStates[leader.id]) != 1 || !bytes.Equal(sc.readStates[leader.id][0].RequestCtx, ctxL) || sc.readStates[leader.id][0].Index < leader.commit {
		t.Fatalf("leader ReadStates = %+v", sc.readStates[leader.id])
	}

	// 2. ReadIndex on Follower (forwarded to Leader, confirmed via quorum heartbeat)
	ctxF := []byte("read-F")
	_ = follower.Step(Message{Type: MsgReadIndex, Context: ctxF})
	sc.deliverAll()
	if len(sc.readStates[follower.id]) != 1 || !bytes.Equal(sc.readStates[follower.id][0].RequestCtx, ctxF) || sc.readStates[follower.id][0].Index < leader.commit {
		t.Fatalf("follower ReadStates = %+v", sc.readStates[follower.id])
	}

	// 3. Partition Leader away from quorum -> ReadIndex on isolated Leader must NOT confirm!
	sc.isolated[leader.id] = true
	sc.readStates[leader.id] = nil
	_ = leader.Step(Message{Type: MsgReadIndex, Context: []byte("stale-read")})
	sc.deliverAll()
	if len(sc.readStates[leader.id]) != 0 {
		t.Fatalf("isolated leader confirmed stale ReadIndex: %+v", sc.readStates[leader.id])
	}
}

func TestRaftUnreliableNetworkDropAndReorder(t *testing.T) {
	sc := newSimCluster(t, 3, true, true)
	sc.dropRate = 0.20
	sc.reorder = true

	sc.tickAll(120)
	leader := sc.findLeader(nil)
	if leader == nil {
		t.Fatal("failed to elect leader under 20% packet drop")
	}

	want := make([]string, 0, 20)
	for i := range 20 {
		cmd := fmt.Sprintf("u-%02d", i)
		want = append(want, cmd)
		for range 30 {
			l := sc.findLeader(nil)
			if l != nil && l.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte(cmd)}}}) == nil {
				break
			}
			sc.tickAll(5)
		}
		sc.tickAll(4)
	}

	// Let remaining retransmissions settle.
	sc.dropRate = 0
	sc.tickAll(20)

	for id := range sc.nodes {
		got := sc.committedData(id)
		if !slices.Equal(got, want) {
			t.Fatalf("node %d committed %d entries, want %d\ngot:  %v\nwant: %v", id, len(got), len(want), got, want)
		}
	}
}
