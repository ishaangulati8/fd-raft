package fdraft

import (
	"errors"
	"net"
	"net/rpc"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ewma "fd-raft/fdraft/ewma"
)

// scriptedPeer is a fake Raft peer served over net/rpc. Each RPC takes the
// next scripted reply for its method; once the script runs out it answers
// success (or a granted vote) in term.
type scriptedPeer struct {
	addr string

	mu          sync.Mutex
	term        int
	appendQueue []func(*AppendEntriesArgs, *AppendEntriesReply) error
	snapQueue   []func(*InstallSnapshotArgs, *InstallSnapshotReply) error
	voteQueue   []func(*RequestVoteArgs, *RequestVoteReply) error
	appendCalls int
	snapCalls   int
}

func newScriptedPeer(t *testing.T, term int) *scriptedPeer {
	t.Helper()
	p := &scriptedPeer{term: term}
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", p); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.addr = ln.Addr().String()
	var conns sync.WaitGroup
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			go func() { defer conns.Done(); srv.ServeConn(conn) }()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return p
}

func (p *scriptedPeer) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	p.mu.Lock()
	p.appendCalls++
	var f func(*AppendEntriesArgs, *AppendEntriesReply) error
	if len(p.appendQueue) > 0 {
		f, p.appendQueue = p.appendQueue[0], p.appendQueue[1:]
	}
	term := p.term
	p.mu.Unlock()
	if f != nil {
		return f(args, reply)
	}
	reply.Term, reply.Success, reply.XLen = term, true, NULL_VALUE
	return nil
}

func (p *scriptedPeer) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	p.mu.Lock()
	p.snapCalls++
	var f func(*InstallSnapshotArgs, *InstallSnapshotReply) error
	if len(p.snapQueue) > 0 {
		f, p.snapQueue = p.snapQueue[0], p.snapQueue[1:]
	}
	term := p.term
	p.mu.Unlock()
	if f != nil {
		return f(args, reply)
	}
	reply.Term, reply.Success = term, true
	return nil
}

func (p *scriptedPeer) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	p.mu.Lock()
	var f func(*RequestVoteArgs, *RequestVoteReply) error
	if len(p.voteQueue) > 0 {
		f, p.voteQueue = p.voteQueue[0], p.voteQueue[1:]
	}
	term := p.term
	p.mu.Unlock()
	if f != nil {
		return f(args, reply)
	}
	reply.Term, reply.VoteGranted = term, true
	return nil
}

func (p *scriptedPeer) calls() (appends, snaps int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.appendCalls, p.snapCalls
}

var errScripted = errors.New("scripted handler error")

func failAppend(*AppendEntriesArgs, *AppendEntriesReply) error       { return errScripted }
func failSnapshot(*InstallSnapshotArgs, *InstallSnapshotReply) error { return errScripted }
func slowAppend(d time.Duration) func(*AppendEntriesArgs, *AppendEntriesReply) error {
	return func(_ *AppendEntriesArgs, r *AppendEntriesReply) error {
		time.Sleep(d)
		r.Success, r.XLen = true, NULL_VALUE
		return nil
	}
}

// newScriptedLeader returns node 0 of a two-node cluster as leader of term 1,
// with leader state set up as becomeLeader does but without its background
// goroutines, so each sender runs only when a test calls it. Node 1 is p.
func newScriptedLeader(t *testing.T, p *scriptedPeer) *Raft {
	t.Helper()
	rf := newTestRaft(t, 2, 0)
	rf.rpcServer = &Server{id: 0}
	rf.rpcServer.setPeers([]Node{{Id: 0}, {Id: 1, Address: p.addr}})
	rf.CurrentTerm, rf.role, rf.LeaderId = 1, Leader, 0
	rf.reqSerialMap = map[int]int64{1: 0}
	rf.snapshotSending = map[int]int{}
	rf.unansweredRPCCount = map[int]int{1: 0}
	rf.ewmavgMap = map[int]EwmaEntry{1: {id: 1, avg: ewma.NewEWMA(0.785)}}
	rf.snapShotCache = make([]Log, 0)
	t.Cleanup(func() {
		atomic.StoreInt32(&rf.dead, 1) // stops senders still retrying in the background
		rf.rpcServer.setPeers(nil)
	})
	return rf
}

// withSnapshot gives the leader a log compacted through index 10 (term 1) and
// a snapshot on disk, with peer 1 behind it.
func withSnapshot(rf *Raft) {
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.Logs = makeLogs(11, 12, 1)
	rf.persister.SaveWithSnapshot(rf.persistentState(), []byte("snapshot"))
	rf.nextIndex[1], rf.matchIndex[1] = 3, 0
}

func (rf *Raft) peerIndexes(peer int) (next, match int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.nextIndex[peer], rf.matchIndex[peer]
}

func (rf *Raft) roleAndTerm() (Role, int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.role, rf.CurrentTerm
}

/*
* installSnapshotSender
 */

func TestInstallSnapshotSenderSuccessAdvancesPeer(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.installSnapshotSender(1, 1)
	if next, match := rf.peerIndexes(1); next < 11 || match != 10 {
		t.Fatalf("after snapshot: nextIndex %d, matchIndex %d; want >= 11, 10", next, match)
	}
	// Success starts an AppendEntries sender for the entries after the snapshot.
	waitFor(t, 2*time.Second, "follow-up AppendEntries", func() bool {
		appends, _ := p.calls()
		return appends > 0
	})
}

// The request carries the leader's active commit quorum and the log position
// it was announced at (spec §6.3), so a follower whose log no longer holds the
// announcing no-op can still learn it.
func TestInstallSnapshotSenderCarriesCommitQuorum(t *testing.T) {
	p := newScriptedPeer(t, 1)
	var got InstallSnapshotArgs
	p.snapQueue = append(p.snapQueue, func(a *InstallSnapshotArgs, r *InstallSnapshotReply) error {
		got = *a
		r.Term, r.Success = 1, true
		return nil
	})
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.CommitQuorum, rf.CommitQuorumIndex, rf.CommitQuorumTerm = []int{1}, 7, 1
	rf.installSnapshotSender(1, 1)
	if !reflect.DeepEqual(got.CommitQuorum, []int{1}) || got.CommitQuorumIndex != 7 || got.CommitQuorumTerm != 1 {
		t.Fatalf("request carried quorum %v at (%d,%d), want [1] at (7,1)", got.CommitQuorum, got.CommitQuorumIndex, got.CommitQuorumTerm)
	}
}

func TestInstallSnapshotSenderHigherTermStepsDown(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.snapQueue = append(p.snapQueue, func(_ *InstallSnapshotArgs, r *InstallSnapshotReply) error {
		r.Term = 5
		return nil
	})
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.installSnapshotSender(1, 1)
	if role, term := rf.roleAndTerm(); role != Follower || term != 5 {
		t.Fatalf("role %v term %d, want follower in term 5", role, term)
	}
}

func TestInstallSnapshotSenderRejectedLeavesPeer(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.snapQueue = append(p.snapQueue, func(_ *InstallSnapshotArgs, r *InstallSnapshotReply) error {
		r.Term, r.Success = 1, false
		return nil
	})
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.installSnapshotSender(1, 1)
	if next, match := rf.peerIndexes(1); next != 3 || match != 0 {
		t.Fatalf("rejected snapshot moved peer to next %d match %d", next, match)
	}
}

// A failed call is retried; the retry succeeds.
func TestInstallSnapshotSenderRetriesFailedCall(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.snapQueue = append(p.snapQueue, failSnapshot)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.installSnapshotSender(1, 1)
	if _, snaps := p.calls(); snaps != 2 {
		t.Fatalf("%d InstallSnapshot calls, want 2 (fail, then retry)", snaps)
	}
	if _, match := rf.peerIndexes(1); match != 10 {
		t.Fatalf("matchIndex %d after retry, want 10", match)
	}
	rf.mu.Lock()
	unanswered := rf.unansweredRPCCount[1]
	rf.mu.Unlock()
	if unanswered != 1 {
		t.Fatalf("unanswered count %d, want 1", unanswered)
	}
}

// With retries off (the peer is being shut down) a failed call is final.
func TestInstallSnapshotSenderNoRetryWhenDisabled(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.snapQueue = append(p.snapQueue, failSnapshot)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.retry = false
	rf.installSnapshotSender(1, 1)
	if _, snaps := p.calls(); snaps != 1 {
		t.Fatalf("%d InstallSnapshot calls with retry off, want 1", snaps)
	}
}

// A failed call whose snapshot a newer sender has already delivered is not retried.
func TestInstallSnapshotSenderNoRetryOnceInstalled(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	p.snapQueue = append(p.snapQueue, func(*InstallSnapshotArgs, *InstallSnapshotReply) error {
		rf.mu.Lock()
		rf.nextIndex[1] = 11 // meanwhile installed by another sender
		rf.mu.Unlock()
		return errScripted
	})
	rf.installSnapshotSender(1, 1)
	if _, snaps := p.calls(); snaps != 1 {
		t.Fatalf("%d InstallSnapshot calls, want 1", snaps)
	}
}

func TestInstallSnapshotSenderSkipsWhenStale(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)

	rf.installSnapshotSender(2, 1) // a term this node does not lead
	rf.mu.Lock()
	rf.nextIndex[1] = 11 // already past the snapshot
	rf.mu.Unlock()
	rf.installSnapshotSender(1, 1)
	if _, snaps := p.calls(); snaps != 0 {
		t.Fatalf("%d InstallSnapshot calls from stale senders, want 0", snaps)
	}
}

// Leadership lost while the call was out: its reply is ignored.
func TestInstallSnapshotSenderIgnoresReplyAfterSteppingDown(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	p.snapQueue = append(p.snapQueue, func(_ *InstallSnapshotArgs, r *InstallSnapshotReply) error {
		rf.mu.Lock()
		rf.becomeFollower(2)
		rf.mu.Unlock()
		r.Term, r.Success = 1, true
		return nil
	})
	rf.installSnapshotSender(1, 1)
	if role, term := rf.roleAndTerm(); role != Follower || term != 2 {
		t.Fatalf("role %v term %d, want follower in term 2", role, term)
	}
}

/*
* appendEntrySender
 */

func TestAppendEntrySenderReplicatesEntries(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 3, 1)
	rf.nextIndex[1] = 1
	rf.appendEntrySender(1, 1)
	if next, match := rf.peerIndexes(1); next != 4 || match != 3 {
		t.Fatalf("nextIndex %d matchIndex %d, want 4, 3", next, match)
	}
}

func TestAppendEntrySenderHigherTermStepsDown(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, func(_ *AppendEntriesArgs, r *AppendEntriesReply) error {
		r.Term = 4
		return nil
	})
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 1, 1)
	rf.nextIndex[1] = 1
	rf.appendEntrySender(1, 1)
	if role, term := rf.roleAndTerm(); role != Follower || term != 4 {
		t.Fatalf("role %v term %d, want follower in term 4", role, term)
	}
}

// A rejection naming the follower's log length moves nextIndex back to it,
// and the resend from there succeeds.
func TestAppendEntrySenderBacksOffOnRejection(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, func(_ *AppendEntriesArgs, r *AppendEntriesReply) error {
		r.Term, r.Success, r.XLen = 1, false, 2
		return nil
	})
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 5, 1)
	rf.nextIndex[1] = 6
	rf.appendEntrySender(1, 1)
	if appends, _ := p.calls(); appends != 2 {
		t.Fatalf("%d AppendEntries calls, want 2 (rejected, then resent)", appends)
	}
	if next, match := rf.peerIndexes(1); next != 6 || match != 5 {
		t.Fatalf("nextIndex %d matchIndex %d, want 6, 5", next, match)
	}
}

// A rejection with a conflicting term moves nextIndex to the reported XIndex.
func TestAppendEntrySenderUsesXIndex(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, func(a *AppendEntriesArgs, r *AppendEntriesReply) error {
		r.Term, r.Success, r.XLen, r.XIndex = 1, false, NULL_VALUE, 3
		return nil
	})
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 5, 1)
	rf.nextIndex[1] = 6
	rf.appendEntrySender(1, 1)
	if next, _ := rf.peerIndexes(1); next != 6 {
		t.Fatalf("nextIndex %d after resend from XIndex 3, want 6", next)
	}
}

// A follower behind the leader's snapshot is handed to installSnapshotSender.
func TestAppendEntrySenderSwitchesToSnapshot(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	rf.appendEntrySender(1, 1)
	waitFor(t, 2*time.Second, "InstallSnapshot to the lagging peer", func() bool {
		_, snaps := p.calls()
		return snaps > 0
	})
}

// A failed call to a peer outside the commit quorum is retried as an ordinary resend.
func TestAppendEntrySenderRetriesFailedCall(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, failAppend)
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 1, 1)
	rf.nextIndex[1] = 1
	rf.appendEntrySender(1, 1)
	if appends, _ := p.calls(); appends != 2 {
		t.Fatalf("%d AppendEntries calls, want 2", appends)
	}
	if _, match := rf.peerIndexes(1); match != 1 {
		t.Fatalf("matchIndex %d after retry, want 1", match)
	}
}

// A failed call to a commit-quorum member for an uncommitted entry falls back
// to majority replication, then keeps retrying the member.
func TestAppendEntrySenderQuorumFailureFallsBackToMajority(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, failAppend)
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 1, 1)
	rf.nextIndex[1] = 1
	rf.CommitQuorum = []int{1}
	rf.appendEntrySender(1, 1)
	rf.mu.Lock()
	fallback := rf.fallbackIndex
	rf.mu.Unlock()
	if fallback != 1 {
		t.Fatalf("fallbackIndex %d, want 1 (fell back for entry 1)", fallback)
	}
	if _, match := rf.peerIndexes(1); match != 1 {
		t.Fatalf("matchIndex %d, want 1", match)
	}
}

// No reply within RPC_TIMEOUT_DURATION counts as unanswered and, with
// retries off, ends the sender.
func TestAppendEntrySenderTimeout(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, slowAppend(RPC_TIMEOUT_DURATION+100*time.Millisecond))
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 1, 1)
	rf.nextIndex[1] = 1
	rf.retry = false
	rf.appendEntrySender(1, 1)
	rf.mu.Lock()
	unanswered := rf.unansweredRPCCount[1]
	rf.mu.Unlock()
	if unanswered != 1 {
		t.Fatalf("unanswered count %d after a timeout, want 1", unanswered)
	}
	if _, match := rf.peerIndexes(1); match != 0 {
		t.Fatalf("timed-out append advanced matchIndex to %d", match)
	}
}

// A timeout for a commit-quorum member's uncommitted entry falls back to
// majority replication and retries; the retry succeeds.
func TestAppendEntrySenderQuorumTimeoutFallsBackAndRetries(t *testing.T) {
	p := newScriptedPeer(t, 1)
	p.appendQueue = append(p.appendQueue, slowAppend(RPC_TIMEOUT_DURATION+100*time.Millisecond))
	rf := newScriptedLeader(t, p)
	rf.Logs = makeLogs(1, 1, 1)
	rf.nextIndex[1] = 1
	rf.CommitQuorum = []int{1}
	rf.appendEntrySender(1, 1)
	if _, match := rf.peerIndexes(1); match != 1 {
		t.Fatalf("matchIndex %d after retry, want 1", match)
	}
}

func TestAppendEntrySenderStopsWhenNotLeader(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	rf.role = Follower
	rf.appendEntrySender(1, 1)
	if appends, _ := p.calls(); appends != 0 {
		t.Fatalf("follower sent %d AppendEntries", appends)
	}
}

/*
* startElection
 */

// A vote reply from a higher term turns the candidate into a follower of that term.
func TestStartElectionHigherTermReplyStepsDown(t *testing.T) {
	p := newScriptedPeer(t, 0)
	p.voteQueue = append(p.voteQueue, func(_ *RequestVoteArgs, r *RequestVoteReply) error {
		r.Term = 7
		return nil
	})
	rf := newScriptedLeader(t, p)
	rf.role, rf.CurrentTerm = Follower, 1
	rf.mu.Lock()
	rf.startElection()
	rf.mu.Unlock()
	waitFor(t, 2*time.Second, "candidate to step down", func() bool {
		role, term := rf.roleAndTerm()
		return role == Follower && term == 7
	})
}

// A vote reply that arrives after the candidate moved to a later term is ignored.
func TestStartElectionIgnoresStaleVoteReply(t *testing.T) {
	p := newScriptedPeer(t, 0)
	rf := newScriptedLeader(t, p)
	rf.role, rf.CurrentTerm = Follower, 1
	p.voteQueue = append(p.voteQueue, func(_ *RequestVoteArgs, r *RequestVoteReply) error {
		rf.mu.Lock()
		rf.CurrentTerm = 9 // a newer election started meanwhile
		rf.mu.Unlock()
		r.Term, r.VoteGranted = 2, true
		return nil
	})
	rf.mu.Lock()
	rf.startElection()
	rf.mu.Unlock()
	time.Sleep(200 * time.Millisecond)
	if role, term := rf.roleAndTerm(); role == Leader || term != 9 {
		t.Fatalf("stale vote changed state: role %v term %d", role, term)
	}
}

// Against a peer that refuses connections, the sender's loop is the only retry
// layer: one dial per attempt, each counted as one unanswered RPC, paced by
// FAST_FAILURE_RETRY_DELAY.
func TestAppendEntrySenderPacesRefusedPeer(t *testing.T) {
	rf := newScriptedLeader(t, newScriptedPeer(t, 1))
	rf.rpcServer.peer(1).dial = refuseDial
	dials := countDials(rf.rpcServer)
	_, term := rf.roleAndTerm()

	done := make(chan struct{})
	start := time.Now()
	go func() { rf.appendEntrySender(term, 1); close(done) }()
	time.Sleep(10 * FAST_FAILURE_RETRY_DELAY)
	rf.mu.Lock()
	rf.role = Follower // stops the sender
	failures := rf.unansweredRPCCount[1]
	rf.mu.Unlock()
	<-done

	n := int(dials.Load())
	if limit := int(time.Since(start)/FAST_FAILURE_RETRY_DELAY) + 1; n < 2 || n > limit {
		t.Fatalf("dialled %d times, want 2 to %d", n, limit)
	}
	// The attempt in flight when the sender was stopped may go uncounted.
	if n != failures && n != failures+1 {
		t.Fatalf("%d dials but %d unanswered RPCs; want one each", n, failures)
	}
}

// Every heartbeat to a peer that needs a snapshot asks for one. While a
// transfer is running, that must not start further copies of it.
func TestInstallSnapshotSenderSendsOneCopyAtATime(t *testing.T) {
	p := newScriptedPeer(t, 1)
	release := make(chan struct{})
	slow := func(_ *InstallSnapshotArgs, r *InstallSnapshotReply) error {
		<-release
		r.Term, r.Success = 1, true
		return nil
	}
	for range 5 {
		p.snapQueue = append(p.snapQueue, slow)
	}
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	for range 5 { // five heartbeats during one transfer
		go rf.appendEntrySender(1, 1)
		time.Sleep(20 * time.Millisecond)
	}
	_, snaps := p.calls()
	close(release)
	if snaps != 1 {
		t.Errorf("%d copies of the snapshot in flight, want 1", snaps)
	}
	waitFor(t, 2*time.Second, "snapshot to be acknowledged", func() bool {
		_, match := rf.peerIndexes(1)
		return match >= 10
	})

	// The finished transfer must not block a later one.
	rf.mu.Lock()
	rf.nextIndex[1] = 3
	rf.mu.Unlock()
	before := snaps
	go rf.appendEntrySender(1, 1)
	waitFor(t, 2*time.Second, "a second transfer", func() bool {
		_, n := p.calls()
		return n > before
	})
}

// A retry sends the leader's current snapshot, not the one it first tried.
func TestInstallSnapshotSenderRetrySendsLatestSnapshot(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	withSnapshot(rf)
	p.snapQueue = append(p.snapQueue, func(*InstallSnapshotArgs, *InstallSnapshotReply) error {
		rf.mu.Lock()
		rf.lastApplied = 12
		rf.mu.Unlock()
		rf.Snapshot(12, []byte("newer"))
		return errScripted
	})
	rf.installSnapshotSender(1, 1)
	if _, match := rf.peerIndexes(1); match != 12 {
		t.Fatalf("matchIndex %d after retry, want 12 from the newer snapshot", match)
	}
}

// savedLastIndex returns the last log index a restart of rf would recover.
func savedLastIndex(t *testing.T, rf *Raft) int {
	t.Helper()
	restarted := newTestRaft(t, len(rf.peers), rf.me)
	restarted.readPersist(rf.persister.ReadRaftState())
	last, _ := restarted.getLastLogIndexAndTerm()
	return last
}

// With batching, Start leaves the entry unsaved until the batcher next runs,
// and a heartbeat or retry can replicate it before then. The quorum member's
// ack must not commit it yet: if the leader crashed, only that member would
// hold a committed entry, and four nodes without it could elect a leader.
func TestBatchingCommitWaitsForLeaderSave(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	rf.mu.Lock()
	rf.persist()
	rf.batching = 1
	rf.nextIndex[1] = 1
	rf.CommitQuorum = []int{1}
	rf.mu.Unlock()

	index, _, _ := rf.Start("x")
	rf.appendEntrySender(1, 1) // as a heartbeat would; returns once peer 1 acked

	rf.mu.Lock()
	if match := rf.matchIndex[1]; match != index {
		t.Errorf("peer 1 match index %d, want %d", match, index)
	}
	if saved := savedLastIndex(t, rf); rf.commitIndex >= index && saved < index {
		t.Errorf("committed index %d but the leader has saved only up to %d", rf.commitIndex, saved)
	}
	rf.mu.Unlock()

	// The ack came first, so the save itself has to commit the entry: with the
	// peer gone, no later reply can do it.
	rf.rpcServer.setPeers(nil)
	go rf.batcher()
	t.Cleanup(rf.Kill)
	waitFor(t, 2*time.Second, "entry to commit once saved", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return rf.commitIndex >= index
	})
	if saved := savedLastIndex(t, rf); saved < index {
		t.Fatalf("committed index %d but the leader has saved only up to %d", index, saved)
	}
}

// The leader sends new entries while it is still saving them, so a slow disk
// does not delay replication; but the follower's ack alone must not commit.
func TestLeaderSendsWhileSaving(t *testing.T) {
	p := newScriptedPeer(t, 1)
	rf := newScriptedLeader(t, p)
	rf.mu.Lock()
	rf.persist()
	rf.nextIndex[1] = 1
	rf.CommitQuorum = []int{1}
	rf.mu.Unlock()

	rf.persister.mu.Lock() // the leader's disk is stuck
	stuck := true
	defer func() {
		if stuck {
			rf.persister.mu.Unlock()
		}
	}()
	index, _, _ := rf.Start("x")
	waitFor(t, 2*time.Second, "follower to ack while the leader's disk is stuck", func() bool {
		_, match := rf.peerIndexes(1)
		return match == index
	})
	commit := func() int {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return rf.commitIndex
	}
	if got := commit(); got >= index {
		t.Fatalf("committed index %d before the leader saved it", got)
	}
	rf.persister.mu.Unlock()
	stuck = false
	waitFor(t, 2*time.Second, "commit once saved", func() bool { return commit() >= index })
}

// A save that finishes after its leader was deposed and elected again says
// nothing about the new term: another leader may have replaced those entries.
func TestSaveFromEarlierTermDoesNotCount(t *testing.T) {
	rf := newScriptedLeader(t, newScriptedPeer(t, 1))
	rf.batching = 1 // nothing is sent or saved by Start itself
	rf.Start("x")

	rf.persister.mu.Lock()
	rf.mu.Lock()
	rf.persistInBackground()
	seq := rf.persister.lastQueued()
	rf.CurrentTerm = 3 // deposed, then elected again
	rf.mu.Unlock()
	rf.persister.mu.Unlock()

	rf.persister.Flush(seq)
	time.Sleep(50 * time.Millisecond) // let the background save see it is done
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.durableIndex != 0 {
		t.Fatalf("durableIndex = %d from a save in an earlier term, want 0", rf.durableIndex)
	}
}
