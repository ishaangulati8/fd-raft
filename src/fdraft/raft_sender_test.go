package fdraft

import (
	"errors"
	"net"
	"net/rpc"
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
	rf.snapshotReqSerialMap = map[int]int{1: 0}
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
	rf.persister.SaveStateAndSnapshot(1, []byte("state"), []byte("snapshot"))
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
