package fdraft

import (
	"os"
	"reflect"
	"testing"
	"time"

	ewma "fd-raft/fdraft/ewma"
)

// ---------------------------------------------------------------------------
// Log helpers
// ---------------------------------------------------------------------------

func TestGetLastLogIndexAndTerm(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	if i, tm := rf.getLastLogIndexAndTerm(); i != 0 || tm != 0 {
		t.Fatalf("empty log: got (%d,%d), want (0,0)", i, tm)
	}
	rf.LastIncludedIndex, rf.LastIncludedTerm = 7, 3
	if i, tm := rf.getLastLogIndexAndTerm(); i != 7 || tm != 3 {
		t.Fatalf("snapshot only: got (%d,%d), want (7,3)", i, tm)
	}
	rf.Logs = makeLogs(8, 10, 4)
	if i, tm := rf.getLastLogIndexAndTerm(); i != 10 || tm != 4 {
		t.Fatalf("with log: got (%d,%d), want (10,4)", i, tm)
	}
}

func TestIsRPCLogUpToDate(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = append(makeLogs(1, 3, 1), makeLogs(4, 5, 2)...) // last = (5, term 2)

	cases := []struct {
		name        string
		index, term int
		want        bool
	}{
		{"higher term, shorter log", 1, 3, true},
		{"same term, same index", 5, 2, true},
		{"same term, longer log", 9, 2, true},
		{"same term, shorter log", 4, 2, false},
		{"lower term, longer log", 100, 1, false},
	}
	for _, c := range cases {
		if got := rf.isRPCLogUpToDate(c.index, c.term); got != c.want {
			t.Errorf("%s: isRPCLogUpToDate(%d,%d)=%v, want %v", c.name, c.index, c.term, got, c.want)
		}
	}
}

func TestFindXIndex(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	// terms by index: 1:1 2:1 3:2 4:2 5:2
	rf.Logs = append(makeLogs(1, 2, 1), makeLogs(3, 5, 2)...)
	// array idx 4 (raft idx 5) is term 2; first term-2 entry is raft index 3.
	if got := rf.findXIndex(4, 2); got != 3 {
		t.Errorf("findXIndex(4,2)=%d, want 3", got)
	}
	// whole log is one term → first index after the snapshot.
	rf.Logs = makeLogs(1, 5, 1)
	if got := rf.findXIndex(4, 1); got != 1 {
		t.Errorf("findXIndex single term=%d, want 1", got)
	}
}

func TestAppendEntriesArgsLastEntryIndex(t *testing.T) {
	if got := (&AppendEntriesArgs{}).lastEntryIndex(); got != NULL_VALUE {
		t.Errorf("heartbeat lastEntryIndex=%d, want %d", got, NULL_VALUE)
	}
	args := &AppendEntriesArgs{Entries: makeLogs(4, 6, 1)}
	if got := args.lastEntryIndex(); got != 6 {
		t.Errorf("lastEntryIndex=%d, want 6", got)
	}
}

func TestCheckSliceEquals(t *testing.T) {
	cases := []struct {
		a, b []int
		want bool
	}{
		{nil, nil, true},
		{[]int{}, nil, true},
		{[]int{1, 2}, []int{1, 2}, true},
		{[]int{1, 2}, []int{2, 1}, false},
		{[]int{1}, []int{1, 2}, false},
	}
	for _, c := range cases {
		if got := checkSliceEquals(c.a, c.b); got != c.want {
			t.Errorf("checkSliceEquals(%v,%v)=%v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// ---------------------------------------------------------------------------
// State, persistence
// ---------------------------------------------------------------------------

func TestGetState(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 4
	if term, leader := rf.GetState(); term != 4 || leader {
		t.Fatalf("follower: got (%d,%v)", term, leader)
	}
	rf.role = Leader
	if _, leader := rf.GetState(); !leader {
		t.Fatal("leader: GetState reported not leader")
	}
}

func TestGetCommitQuorumReturnsCopy(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CommitQuorum = []int{3}
	got := rf.GetCommitQuorum()
	if !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("GetCommitQuorum=%v, want [3]", got)
	}
	got[0] = 99
	if rf.CommitQuorum[0] != 3 {
		t.Fatal("GetCommitQuorum leaked internal slice")
	}
}

// Without an established commit quorum the caller should see an empty slice;
// returning [0] makes it look like node 0 is in the commit quorum.
func TestGetCommitQuorumEmpty(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	if got := rf.GetCommitQuorum(); len(got) != 0 {
		t.Fatalf("GetCommitQuorum with no quorum=%v, want []", got)
	}
}

func TestPersistRoundTrip(t *testing.T) {
	rf := newTestRaft(t, 5, 2)
	rf.CurrentTerm = 9
	rf.VotedFor = 4
	rf.LastIncludedIndex, rf.LastIncludedTerm = 3, 2
	rf.LastKnownLeader = 4
	rf.CommitQuorum = []int{1}
	rf.CommitQuorumIndex, rf.CommitQuorumTerm = 6, 9
	rf.Logs = append(makeLogs(4, 5, 8), Log{Term: 9, Index: 6, Type: NO_OP,
		Configuration: NoOpEntry{LeaderId: 4, CommitQuorum: []int{1}}})
	rf.persist()

	restored := newTestRaft(t, 5, 2)
	restored.persister = rf.persister
	restored.readPersist(rf.persister.ReadRaftState())

	if restored.CurrentTerm != 9 || restored.VotedFor != 4 ||
		restored.LastIncludedIndex != 3 || restored.LastIncludedTerm != 2 ||
		restored.LastKnownLeader != 4 || !reflect.DeepEqual(restored.CommitQuorum, []int{1}) ||
		restored.CommitQuorumIndex != 6 || restored.CommitQuorumTerm != 9 {
		t.Fatalf("restored metadata mismatch: %+v", restored)
	}
	if !reflect.DeepEqual(restored.Logs, rf.Logs) {
		t.Fatalf("restored logs=%v, want %v", restored.Logs, rf.Logs)
	}
	if !reflect.DeepEqual(rf.encodedRaftState(), rf.persister.ReadRaftState()) {
		t.Fatal("encodedRaftState differs from what persist() wrote")
	}
}

func TestReadPersistEmptyIsNoop(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 5
	rf.readPersist(nil)
	rf.readPersist([]byte{})
	if rf.CurrentTerm != 5 {
		t.Fatal("readPersist on empty data changed state")
	}
}

// ---------------------------------------------------------------------------
// RequestVote handler and vote counting
// ---------------------------------------------------------------------------

func TestRequestVote(t *testing.T) {
	t.Run("rejects stale term", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm = 5
		reply := &RequestVoteReply{}
		rf.RequestVote(&RequestVoteArgs{Term: 4, CandidateId: 1}, reply)
		if reply.VoteGranted || reply.Term != 5 {
			t.Fatalf("got %+v", reply)
		}
	})
	t.Run("grants and steps down on higher term", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm, rf.role, rf.VotedFor = 2, Candidate, 0
		reply := &RequestVoteReply{}
		rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateId: 1}, reply)
		if !reply.VoteGranted || reply.Term != 3 {
			t.Fatalf("got %+v", reply)
		}
		if rf.role != Follower || rf.VotedFor != 1 || rf.CurrentTerm != 3 {
			t.Fatalf("state after vote: role=%v votedFor=%d term=%d", rf.role, rf.VotedFor, rf.CurrentTerm)
		}
	})
	t.Run("one vote per term", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm = 3
		r1, r2, r3 := &RequestVoteReply{}, &RequestVoteReply{}, &RequestVoteReply{}
		rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateId: 1}, r1)
		rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateId: 2}, r2)
		rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateId: 1}, r3) // retry from same candidate
		if !r1.VoteGranted || r2.VoteGranted || !r3.VoteGranted {
			t.Fatalf("votes: %v %v %v, want true false true", r1.VoteGranted, r2.VoteGranted, r3.VoteGranted)
		}
	})
	t.Run("rejects out-of-date log", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm = 3
		rf.Logs = makeLogs(1, 5, 3)
		reply := &RequestVoteReply{}
		rf.RequestVote(&RequestVoteArgs{Term: 4, CandidateId: 1, LastLogIndex: 9, LastLogTerm: 2}, reply)
		if reply.VoteGranted {
			t.Fatal("granted vote to candidate with older last term")
		}
		if rf.CurrentTerm != 4 {
			t.Fatalf("term not updated: %d", rf.CurrentTerm)
		}
	})
	t.Run("persists vote", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.RequestVote(&RequestVoteArgs{Term: 1, CandidateId: 3}, &RequestVoteReply{})
		restored := newTestRaft(t, 5, 0)
		restored.readPersist(rf.persister.ReadRaftState())
		if restored.VotedFor != 3 || restored.CurrentTerm != 1 {
			t.Fatalf("persisted votedFor=%d term=%d", restored.VotedFor, restored.CurrentTerm)
		}
	})
}

func TestPessimisticVoteQuorumSatisfied(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	// With COMMIT_QUORUM_SIZE=1 and 5 peers, a candidate that doesn't know the
	// commit quorum needs every node's vote.
	if rf.pessimisticVoteQuorumSatisfied(4) {
		t.Error("4 of 5 votes should not satisfy pessimistic quorum")
	}
	if !rf.pessimisticVoteQuorumSatisfied(5) {
		t.Error("5 of 5 votes should satisfy pessimistic quorum")
	}
}

func TestCommitQuorumVoteSatisfied(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CommitQuorum = []int{2}
	rf.LastKnownLeader = 3

	votes := func(ids ...int) map[int]struct{} {
		m := map[int]struct{}{}
		for _, id := range ids {
			m[id] = struct{}{}
		}
		return m
	}
	if rf.commitQuorumVoteSatisfied(3, votes(0, 1, 4)) {
		t.Error("no commit-quorum member or last leader voted; should be false")
	}
	// By protocol design, an election that relies on the commit quorum needs
	// strictly more than majority+1 votes (4 of 5), even when a member voted.
	if rf.commitQuorumVoteSatisfied(3, votes(0, 2, 4)) {
		t.Error("3 votes is not > majority+1 for 5 nodes; should be false")
	}
	if !rf.commitQuorumVoteSatisfied(4, votes(0, 1, 2, 4)) {
		t.Error("commit-quorum member voted with 4 votes; should be true")
	}
	if !rf.commitQuorumVoteSatisfied(4, votes(0, 1, 3, 4)) {
		t.Error("last known leader voted with 4 votes; should be true")
	}
}

// ---------------------------------------------------------------------------
// AppendEntries handler
// ---------------------------------------------------------------------------

func TestAppendEntriesRejectsStaleTerm(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 5
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 4, LeaderId: 1}, reply)
	if reply.Success || reply.Term != 5 {
		t.Fatalf("got %+v", reply)
	}
	if rf.LeaderId != NULL_VALUE {
		t.Fatal("stale leader was recorded")
	}
}

func TestAppendEntriesAppendsAndCommits(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role = Candidate
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{
		Term: 1, LeaderId: 2, PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: makeLogs(1, 3, 1), LeaderCommit: 2,
	}, reply)

	if !reply.Success {
		t.Fatalf("expected success, got %+v", reply)
	}
	if rf.role != Follower || rf.CurrentTerm != 1 || rf.LeaderId != 2 || rf.LastKnownLeader != 2 {
		t.Fatalf("role=%v term=%d leader=%d", rf.role, rf.CurrentTerm, rf.LeaderId)
	}
	if len(rf.Logs) != 3 || rf.commitIndex != 2 {
		t.Fatalf("len(logs)=%d commitIndex=%d, want 3 and 2", len(rf.Logs), rf.commitIndex)
	}

	// LeaderCommit beyond our log is clamped to our last index.
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 2, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 10}, reply)
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex=%d, want 3", rf.commitIndex)
	}
}

func TestAppendEntriesIsIdempotent(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	args := &AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 3, 1)}
	rf.AppendEntries(args, &AppendEntriesReply{})
	rf.AppendEntries(args, &AppendEntriesReply{})
	if len(rf.Logs) != 3 {
		t.Fatalf("duplicate AppendEntries produced %d entries, want 3", len(rf.Logs))
	}
}

// A delayed, shorter AppendEntries from the same leader must not truncate entries.
func TestAppendEntriesStaleShorterRequestKeepsLog(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 5, 1)}, &AppendEntriesReply{})
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 2, 1)}, reply)
	if !reply.Success || len(rf.Logs) != 5 {
		t.Fatalf("success=%v len=%d, want true and 5", reply.Success, len(rf.Logs))
	}
}

func TestAppendEntriesTruncatesConflict(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 2
	rf.Logs = append(makeLogs(1, 2, 1), makeLogs(3, 5, 2)...) // 3..5 from a deposed leader
	entries := makeLogs(3, 4, 3)
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 3, LeaderId: 1, PrevLogIndex: 2, PrevLogTerm: 1, Entries: entries}, reply)
	if !reply.Success {
		t.Fatalf("got %+v", reply)
	}
	want := append(makeLogs(1, 2, 1), entries...)
	if !reflect.DeepEqual(rf.Logs, want) {
		t.Fatalf("logs=%v, want %v", rf.Logs, want)
	}
}

func TestAppendEntriesFollowerLogTooShort(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = makeLogs(1, 2, 1)
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 6, PrevLogTerm: 1}, reply)
	if reply.Success || reply.XLen != 3 {
		t.Fatalf("got %+v, want failure with XLen=3", reply)
	}
}

func TestAppendEntriesTermMismatchReportsConflictTerm(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = append(makeLogs(1, 2, 1), makeLogs(3, 5, 2)...)
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 3, LeaderId: 1, PrevLogIndex: 5, PrevLogTerm: 3}, reply)
	if reply.Success || reply.XTerm != 2 || reply.XIndex != 3 || reply.XLen != NULL_VALUE {
		t.Fatalf("got %+v, want XTerm=2 XIndex=3 XLen=-1", reply)
	}
}

func TestAppendEntriesBehindSnapshot(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.Logs = makeLogs(11, 12, 1)
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 5, PrevLogTerm: 1}, reply)
	if reply.Success || reply.XIndex != 11 || reply.XLen != NULL_VALUE {
		t.Fatalf("got %+v, want XIndex=11 XLen=-1", reply)
	}
}

func TestAppendEntriesAfterSnapshot(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.commitIndex, rf.lastApplied = 10, 10
	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 10, PrevLogTerm: 1,
		Entries: makeLogs(11, 12, 1), LeaderCommit: 12}, reply)
	if !reply.Success || len(rf.Logs) != 2 || rf.Logs[0].Index != 11 || rf.commitIndex != 12 {
		t.Fatalf("success=%v logs=%v commit=%d", reply.Success, rf.Logs, rf.commitIndex)
	}
}

func TestAppendEntriesNoOpUpdatesCommitQuorum(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	entry := Log{Term: 1, Index: 1, Type: NO_OP, Configuration: NoOpEntry{LeaderId: 3, CommitQuorum: []int{4}}}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 3, Entries: []Log{entry}}, &AppendEntriesReply{})
	if !reflect.DeepEqual(rf.CommitQuorum, []int{4}) {
		t.Fatalf("CommitQuorum=%v, want [4]", rf.CommitQuorum)
	}
	if rf.CommitQuorumIndex != 1 || rf.CommitQuorumTerm != 1 {
		t.Fatalf("commit quorum position=(%d,%d), want the no-op's (1,1)", rf.CommitQuorumIndex, rf.CommitQuorumTerm)
	}
}

func TestBecomeFollowerVoteReset(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm, rf.role, rf.VotedFor = 3, Candidate, 0
	rf.becomeFollower(3) // same term: the self-vote stands, or the node could vote twice
	if rf.VotedFor != 0 {
		t.Fatalf("same-term step-down cleared the vote: votedFor=%d", rf.VotedFor)
	}
	rf.becomeFollower(4) // new term: no vote cast yet
	if rf.VotedFor != NULL_VALUE {
		t.Fatalf("higher-term step-down kept a stale vote: votedFor=%d", rf.VotedFor)
	}
}

// A vote from an old term must not block voting in a term entered through
// AppendEntries (Rule E4 step 2 applies however the term was learnt).
func TestAppendEntriesHigherTermClearsStaleVote(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm, rf.VotedFor = 2, 3
	rf.AppendEntries(&AppendEntriesArgs{Term: 4, LeaderId: 1}, &AppendEntriesReply{})
	reply := &RequestVoteReply{}
	rf.RequestVote(&RequestVoteArgs{Term: 4, CandidateId: 2}, reply)
	if !reply.VoteGranted {
		t.Fatalf("vote for term 2 blocked a vote in term 4: votedFor=%d", rf.VotedFor)
	}
}

func TestBecomeFollowerClearsLeaderState(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role = Leader
	rf.snapShotCache = makeLogs(1, 2, 1)
	rf.becomeFollower(7)
	if rf.role != Follower || rf.CurrentTerm != 7 || rf.nextIndex != nil || rf.matchIndex != nil ||
		rf.ewmavgMap != nil || len(rf.snapShotCache) != 0 {
		t.Fatalf("leader state not cleared: %+v", rf)
	}
}

// ---------------------------------------------------------------------------
// Leader-side logic
// ---------------------------------------------------------------------------

func TestBecomeLeaderAppendsQuorumNoOp(t *testing.T) {
	rf := newTestRaft(t, 5, 1)
	rf.dead = 1 // keep heartBeatTicker/quorumAdapter from issuing RPCs
	rf.CurrentTerm = 3
	rf.Logs = makeLogs(1, 4, 2)
	rf.becomeLeader()

	if rf.role != Leader || rf.LeaderId != 1 || rf.LastKnownLeader != 1 {
		t.Fatalf("role=%v leader=%d", rf.role, rf.LeaderId)
	}
	for p := range rf.peers {
		if p == 1 {
			continue
		}
		if rf.nextIndex[p] != 5 || rf.matchIndex[p] != 0 {
			t.Errorf("peer %d next=%d match=%d, want 5 and 0", p, rf.nextIndex[p], rf.matchIndex[p])
		}
		if _, ok := rf.ewmavgMap[p]; !ok {
			t.Errorf("no EWMA entry for peer %d", p)
		}
	}
	last := rf.Logs[len(rf.Logs)-1]
	if last.Type != NO_OP || last.Index != 5 || last.Term != 3 {
		t.Fatalf("last entry %+v, want NO_OP at 5 term 3", last)
	}
	// NearByNodes for node 1 in testNodes are [2,3]; quorum takes the first COMMIT_QUORUM_SIZE.
	if !reflect.DeepEqual(last.Configuration.CommitQuorum, []int{2}) ||
		!reflect.DeepEqual(rf.pendingCommitQuorum, []int{2}) ||
		!rf.pendingQuorumChange || rf.pendingQuorumChangeIndex != 5 {
		t.Fatalf("pending quorum=%v change=%v idx=%d", rf.pendingCommitQuorum, rf.pendingQuorumChange, rf.pendingQuorumChangeIndex)
	}
}

func TestBecomeLeaderSmallClusterHasNoCommitQuorum(t *testing.T) {
	rf := newTestRaft(t, 2, 0) // COMMIT_QUORUM_SIZE+1 >= 2 peers
	rf.dead = 1
	rf.becomeLeader()
	if len(rf.Logs) != 0 || rf.pendingQuorumChange {
		t.Fatalf("2-node cluster should not append quorum NO_OP; logs=%v", rf.Logs)
	}
}

func TestStart(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.batching = 1 // don't send RPCs from Start
	rf.CurrentTerm = 2
	if idx, term, ok := rf.Start("x"); ok || idx != -1 || term != 2 {
		t.Fatalf("follower Start=(%d,%d,%v)", idx, term, ok)
	}
	rf.role = Leader
	rf.LastIncludedIndex, rf.LastIncludedTerm = 4, 1
	idx, term, ok := rf.Start("y")
	if !ok || idx != 5 || term != 2 {
		t.Fatalf("leader Start=(%d,%d,%v), want (5,2,true)", idx, term, ok)
	}
	if e := rf.Logs[0]; e.Index != 5 || e.Command != "y" || e.Type != CLIENT_OPERATION || !rf.newEntry {
		t.Fatalf("appended %+v newEntry=%v", e, rf.newEntry)
	}
}

func TestCheckCommitMajority(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.Logs = makeLogs(1, 5, 1)
	rf.persist()
	rf.matchIndex = map[int]int{1: 5, 2: 5, 3: 0, 4: 0}
	rf.checkCommit()
	if rf.commitIndex != 5 {
		t.Fatalf("commitIndex=%d, want 5", rf.commitIndex)
	}
}

// Raft only commits entries from the current term by counting replicas.
func TestCheckCommitIgnoresOldTermEntries(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 2
	rf.Logs = makeLogs(1, 3, 1)
	rf.persist()
	rf.matchIndex = map[int]int{1: 3, 2: 3, 3: 3, 4: 3}
	rf.checkCommit()
	if rf.commitIndex != 0 {
		t.Fatalf("committed old-term entry: commitIndex=%d", rf.commitIndex)
	}
}

// Followers 1 and 2 both hold index 9 (follower 1 also holds 10), so index 9
// is on a majority (leader, 1, 2) and must commit.
func TestCheckCommitMajorityWithUnevenMatchIndex(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.Logs = makeLogs(1, 10, 1)
	rf.persist()
	rf.matchIndex = map[int]int{1: 10, 2: 9, 3: 0, 4: 0}
	rf.checkCommit()
	if rf.commitIndex != 9 {
		t.Fatalf("commitIndex=%d, want 9", rf.commitIndex)
	}
}

func TestCheckCommitViaCommitQuorum(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.Logs = makeLogs(1, 5, 1)
	rf.persist()
	rf.CommitQuorum = []int{3}
	rf.matchIndex = map[int]int{1: 0, 2: 0, 3: 5, 4: 0}
	rf.checkCommit()
	if rf.commitIndex != 5 {
		t.Fatalf("commit quorum ack should commit; commitIndex=%d", rf.commitIndex)
	}
}

func TestCheckCommitPendingQuorumUsesMajority(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.Logs = makeLogs(1, 5, 1)
	rf.persist()
	rf.CommitQuorum = []int{3}
	rf.pendingQuorumChange = true
	rf.pendingQuorumChangeIndex = 5
	rf.pendingCommitQuorum = []int{1}
	rf.matchIndex = map[int]int{1: 0, 2: 0, 3: 5, 4: 0}

	rf.checkCommit()
	if rf.commitIndex != 0 {
		t.Fatalf("during a quorum change a single ack must not commit; commitIndex=%d", rf.commitIndex)
	}

	rf.matchIndex = map[int]int{1: 5, 2: 5, 3: 5, 4: 0}
	rf.checkCommit()
	if rf.commitIndex != 5 {
		t.Fatalf("majority ack should commit; commitIndex=%d", rf.commitIndex)
	}
	if !reflect.DeepEqual(rf.CommitQuorum, []int{1}) || rf.pendingQuorumChange || rf.pendingQuorumChangeIndex != NULL_VALUE {
		t.Fatalf("quorum change not finalised: quorum=%v pending=%v idx=%d", rf.CommitQuorum, rf.pendingQuorumChange, rf.pendingQuorumChangeIndex)
	}
	if rf.CommitQuorumIndex != 5 || rf.CommitQuorumTerm != 1 {
		t.Fatalf("commit quorum position=(%d,%d), want the no-op's (5,1)", rf.CommitQuorumIndex, rf.CommitQuorumTerm)
	}
}

// Entries 4 and 5 are in the leader's log but not yet saved (batching).
func TestCheckCommitCountsLeaderOnlyWhenSaved(t *testing.T) {
	for _, tc := range []struct {
		name       string
		matchIndex map[int]int
		want       int
	}{
		{"commit quorum needs the leader's copy", map[int]int{1: 0, 2: 0, 3: 5, 4: 0}, 3},
		{"leader and two followers", map[int]int{1: 5, 2: 5, 3: 0, 4: 0}, 3},
		{"majority of followers suffices", map[int]int{1: 5, 2: 5, 3: 5, 4: 0}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rf := newTestRaft(t, 5, 0)
			rf.role, rf.CurrentTerm = Leader, 1
			rf.CommitQuorum = []int{3}
			rf.Logs = makeLogs(1, 3, 1)
			rf.persist()
			rf.Logs = makeLogs(1, 5, 1)
			rf.matchIndex = tc.matchIndex
			rf.checkCommit()
			if rf.commitIndex != tc.want {
				t.Fatalf("commitIndex=%d before the save, want %d", rf.commitIndex, tc.want)
			}
			rf.persist()
			rf.checkCommit()
			if rf.commitIndex != 5 {
				t.Fatalf("commitIndex=%d after the save, want 5", rf.commitIndex)
			}
		})
	}
}

// A write dropped because the peer was killed must not count as saved.
func TestPersistAfterKillIsNotDurable(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = makeLogs(1, 3, 1)
	rf.persist()
	rf.Kill()
	rf.Logs = makeLogs(1, 5, 1)
	rf.persist()
	if rf.durableIndex != 3 {
		t.Fatalf("durableIndex=%d, want 3", rf.durableIndex)
	}
}

// Saved entries can be replaced while this node follows another leader, so a
// new leadership must not trust the old mark. Two nodes: becomeLeader then
// appends no no-op, whose save would overwrite the mark anyway.
func TestBecomeLeaderResetsDurableIndex(t *testing.T) {
	rf := newTestRaft(t, 2, 0)
	t.Cleanup(rf.Kill)
	rf.Logs = makeLogs(1, 5, 1)
	rf.persist()
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.becomeLeader()
	if rf.durableIndex != 0 {
		t.Fatalf("durableIndex=%d, want 0", rf.durableIndex)
	}
}

func TestLatencyScore(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.ewmavgMap = map[int]EwmaEntry{1: {id: 1, avg: ewma.NewEWMA(0.5)}, 2: {id: 2, avg: ewma.NewEWMA(0.5)}}
	rf.unansweredRPCCount = map[int]int{1: 0, 2: 1}
	rf.ewmavgMap[1].addValue(60 * 1e6) // 60 ms, answers everything
	rf.ewmavgMap[2].addValue(50 * 1e6) // 50 ms, but one RPC unanswered
	// One unanswered RPC costs one RPC timeout (150 ms), so peer 2 ranks worse
	// despite the lower average. Added as a raw count it would not have.
	if rf.latencyScore(2) <= rf.latencyScore(1) {
		t.Fatalf("score(2)=%v should exceed score(1)=%v", rf.latencyScore(2), rf.latencyScore(1))
	}
	if want := 50*1e6 + float64(RPC_TIMEOUT_DURATION.Nanoseconds()); rf.latencyScore(2) != want {
		t.Fatalf("score(2)=%v, want %v", rf.latencyScore(2), want)
	}
}

func TestShouldRetry(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 3
	rf.CommitQuorum = []int{2}
	rf.reqSerialMap = map[int]int64{1: 5, 2: 5}
	rf.commitIndex = 10

	if ok, _ := rf.shouldRetry(5, 2, 1, NULL_VALUE); ok {
		t.Error("should not retry for an old term")
	}
	if ok, kind := rf.shouldRetry(4, 3, 1, NULL_VALUE); ok || kind != NULL_VALUE {
		t.Error("should not retry a superseded request")
	}
	if ok, kind := rf.shouldRetry(5, 3, 1, NULL_VALUE); !ok || kind != ONLY_PEER {
		t.Errorf("current request: got (%v,%d), want (true,ONLY_PEER)", ok, kind)
	}
	if ok, kind := rf.shouldRetry(1, 3, 2, 11); !ok || kind != ALL_NODES {
		t.Errorf("uncommitted entry to commit-quorum peer: got (%v,%d), want (true,ALL_NODES)", ok, kind)
	}
	rf.role = Follower
	if ok, _ := rf.shouldRetry(5, 3, 1, NULL_VALUE); ok {
		t.Error("followers should not retry")
	}
}

func TestPrepareAppendEntriesRequest(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 2
	rf.Logs = append(makeLogs(1, 3, 1), makeLogs(4, 5, 2)...)
	rf.commitIndex = 3
	rf.nextIndex[1] = 4

	args := rf.prepareAppendEntriesRequest(1)
	if args == nil {
		t.Fatal("nil args")
	}
	if args.PrevLogIndex != 3 || args.PrevLogTerm != 1 || args.LeaderCommit != 3 || args.Term != 2 || args.LeaderId != 0 {
		t.Fatalf("args=%+v", args)
	}
	if !reflect.DeepEqual(args.Entries, makeLogs(4, 5, 2)) {
		t.Fatalf("entries=%v", args.Entries)
	}
	args.Entries[0].Term = 99
	if rf.Logs[3].Term == 99 {
		t.Fatal("entries alias the leader's log")
	}

	// Heartbeat for an up-to-date follower carries no entries.
	rf.nextIndex[1] = 6
	if args := rf.prepareAppendEntriesRequest(1); len(args.Entries) != 0 || args.PrevLogIndex != 5 || args.PrevLogTerm != 2 {
		t.Fatalf("heartbeat args=%+v", args)
	}
}

func TestPrepareAppendEntriesRequestAfterSnapshot(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.Logs = makeLogs(11, 13, 1)
	rf.nextIndex[1] = 11
	args := rf.prepareAppendEntriesRequest(1)
	if args.PrevLogIndex != 10 || args.PrevLogTerm != 1 || len(args.Entries) != 3 {
		t.Fatalf("args=%+v", args)
	}
}

func TestPrepareAppendEntriesRequestFromSnapshotCache(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.snapShotCache = makeLogs(6, 10, 1)
	rf.Logs = makeLogs(11, 12, 1)
	rf.nextIndex[1] = 8

	args := rf.prepareAppendEntriesRequest(1)
	if args == nil {
		t.Fatal("expected request built from snapshot cache, got nil")
	}
	if args.PrevLogIndex != 7 || args.PrevLogTerm != 1 {
		t.Fatalf("prev=(%d,%d), want (7,1)", args.PrevLogIndex, args.PrevLogTerm)
	}
	if !reflect.DeepEqual(args.Entries, makeLogs(8, 12, 1)) {
		t.Fatalf("entries=%v, want 8..12", args.Entries)
	}
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

func TestSnapshotTrimsLog(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = makeLogs(1, 30, 1)
	rf.commitIndex, rf.lastApplied = 25, 25
	snap := []byte("kv-state")

	rf.Snapshot(25, snap)

	if rf.LastIncludedIndex != 25 || rf.LastIncludedTerm != 1 {
		t.Fatalf("lastIncluded=(%d,%d), want (25,1)", rf.LastIncludedIndex, rf.LastIncludedTerm)
	}
	if len(rf.Logs) != 5 || rf.Logs[0].Index != 26 {
		t.Fatalf("remaining logs=%v, want 26..30", rf.Logs)
	}
	if len(rf.snapShotCache) != SNAPSHOT_CACHE_SIZE || rf.snapShotCache[0].Index != 6 ||
		rf.snapShotCache[len(rf.snapShotCache)-1].Index != 25 {
		t.Fatalf("snapshot cache=%v, want 6..25", rf.snapShotCache)
	}
	if got := rf.persister.ReadSnapshot(); string(got) != string(snap) {
		t.Fatalf("persisted snapshot=%.24q (%d bytes), want %q", got, len(got), snap)
	}
}

func TestSnapshotIgnoresInvalidIndex(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = makeLogs(1, 10, 1)
	rf.commitIndex, rf.lastApplied = 5, 5
	rf.LastIncludedIndex = 0

	rf.Snapshot(8, []byte("x")) // beyond lastApplied
	rf.Snapshot(0, []byte("x")) // not beyond LastIncludedIndex
	if len(rf.Logs) != 10 || rf.LastIncludedIndex != 0 {
		t.Fatalf("invalid snapshot changed state: logs=%d lii=%d", len(rf.Logs), rf.LastIncludedIndex)
	}
}

func TestInstallSnapshot(t *testing.T) {
	t.Run("rejects stale term", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm = 3
		reply := &InstallSnapshotReply{}
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 2, LastIncludedIndex: 5}, reply)
		if reply.Success || reply.Term != 3 || rf.pendingSnapshot {
			t.Fatalf("got %+v pending=%v", reply, rf.pendingSnapshot)
		}
	})
	t.Run("discards whole log", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.Logs = makeLogs(1, 3, 1)
		reply := &InstallSnapshotReply{}
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LeaderId: 2, LastIncludedIndex: 10, LastIncludedTerm: 1, Data: []byte("s")}, reply)
		if !reply.Success || len(rf.Logs) != 0 || rf.LastIncludedIndex != 10 || rf.commitIndex != 10 ||
			rf.lastApplied != 10 || !rf.pendingSnapshot || rf.pendingSnapshotLastIndex != 10 || rf.LeaderId != 2 {
			t.Fatalf("state after install: %+v", rf)
		}
	})
	t.Run("keeps suffix", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.Logs = makeLogs(1, 10, 1)
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: 6, LastIncludedTerm: 1, Data: []byte("s")}, &InstallSnapshotReply{})
		if len(rf.Logs) != 4 || rf.Logs[0].Index != 7 {
			t.Fatalf("logs=%v, want 7..10", rf.Logs)
		}
	})
	// Rule S5: if the entry at the snapshot's last index is from another term,
	// the entries after it belong to a different history and must go too.
	t.Run("discards conflicting suffix", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.Logs = makeLogs(1, 10, 1)
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 3, LastIncludedIndex: 6, LastIncludedTerm: 2, Data: []byte("s")}, &InstallSnapshotReply{})
		if index, term := rf.getLastLogIndexAndTerm(); len(rf.Logs) != 0 || index != 6 || term != 2 {
			t.Fatalf("log ends at index %d term %d with %d entries kept; want the snapshot's 6, 2 and none", index, term, len(rf.Logs))
		}
	})
	t.Run("ignores older snapshot", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.LastIncludedIndex = 10
		reply := &InstallSnapshotReply{}
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: 5}, reply)
		if !reply.Success || rf.pendingSnapshot || rf.LastIncludedIndex != 10 {
			t.Fatalf("older snapshot was installed: %+v", rf)
		}
	})
	t.Run("persists snapshot data", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: 4, LastIncludedTerm: 1, Data: []byte("kv")}, &InstallSnapshotReply{})
		if got := rf.persister.ReadSnapshot(); string(got) != "kv" {
			t.Fatalf("persisted snapshot=%.24q (%d bytes), want \"kv\"", got, len(got))
		}
	})
	// Rule C8/S4: the snapshot carries the leader's commit quorum and the log
	// position it was announced at; the follower takes it only if that position
	// is fresher than its own.
	t.Run("adopts fresher commit quorum", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CommitQuorum, rf.CommitQuorumIndex, rf.CommitQuorumTerm = []int{2}, 3, 1
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderId: 1, LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("s"),
			CommitQuorum: []int{4}, CommitQuorumIndex: 8, CommitQuorumTerm: 2}, &InstallSnapshotReply{})
		if !reflect.DeepEqual(rf.CommitQuorum, []int{4}) || rf.CommitQuorumIndex != 8 || rf.CommitQuorumTerm != 2 {
			t.Fatalf("quorum=%v at (%d,%d), want [4] at (8,2)", rf.CommitQuorum, rf.CommitQuorumIndex, rf.CommitQuorumTerm)
		}
		restored := newTestRaft(t, 5, 0)
		restored.readPersist(rf.persister.ReadRaftState())
		if !reflect.DeepEqual(restored.CommitQuorum, []int{4}) || restored.CommitQuorumIndex != 8 {
			t.Fatalf("adopted quorum not persisted: %v at %d", restored.CommitQuorum, restored.CommitQuorumIndex)
		}
	})
	t.Run("keeps fresher local commit quorum", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CommitQuorum, rf.CommitQuorumIndex, rf.CommitQuorumTerm = []int{2}, 12, 2
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderId: 1, LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("s"),
			CommitQuorum: []int{4}, CommitQuorumIndex: 8, CommitQuorumTerm: 2}, &InstallSnapshotReply{})
		if !reflect.DeepEqual(rf.CommitQuorum, []int{2}) || rf.CommitQuorumIndex != 12 {
			t.Fatalf("older quorum from snapshot replaced a newer one: %v at %d", rf.CommitQuorum, rf.CommitQuorumIndex)
		}
	})
	t.Run("adopts commit quorum even when snapshot is not needed", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.LastIncludedIndex, rf.lastApplied = 10, 10
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LeaderId: 1, LastIncludedIndex: 10, LastIncludedTerm: 1,
			CommitQuorum: []int{3}, CommitQuorumIndex: 4, CommitQuorumTerm: 1}, &InstallSnapshotReply{})
		if !reflect.DeepEqual(rf.CommitQuorum, []int{3}) || rf.pendingSnapshot {
			t.Fatalf("quorum=%v pending=%v, want [3] false", rf.CommitQuorum, rf.pendingSnapshot)
		}
	})
	// The term is persistent state (§4.1): a term learnt from a snapshot the
	// follower does not need must still reach disk before the reply.
	t.Run("persists term when snapshot already installed", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm, rf.LastIncludedIndex, rf.lastApplied = 1, 10, 10
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 5, LeaderId: 1, LastIncludedIndex: 10, LastIncludedTerm: 1}, &InstallSnapshotReply{})
		restored := newTestRaft(t, 5, 0)
		restored.readPersist(rf.persister.ReadRaftState())
		if restored.CurrentTerm != 5 || restored.LastKnownLeader != 1 {
			t.Fatalf("persisted term=%d leader=%d, want 5 and 1", restored.CurrentTerm, restored.LastKnownLeader)
		}
	})
	// One vote per term (Rule E4): a candidate that learns of a same-term
	// leader keeps its self-vote.
	t.Run("same-term candidate keeps its vote", func(t *testing.T) {
		rf := newTestRaft(t, 5, 0)
		rf.CurrentTerm, rf.role, rf.VotedFor = 2, Candidate, 0
		rf.InstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderId: 1, LastIncludedIndex: 4, LastIncludedTerm: 2, Data: []byte("s")}, &InstallSnapshotReply{})
		if rf.role != Follower || rf.VotedFor != 0 {
			t.Fatalf("role=%v votedFor=%d, want follower still voted for self", rf.role, rf.VotedFor)
		}
	})
}

// ---------------------------------------------------------------------------
// Committer goroutine
// ---------------------------------------------------------------------------

func TestCommitterAppliesInOrder(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Logs = makeLogs(1, 3, 1)
	go rf.committer()
	defer rf.Kill()

	rf.mu.Lock()
	rf.commitIndex = 3
	rf.applyCond.Cond.Broadcast()
	rf.mu.Unlock()

	for want := 1; want <= 3; want++ {
		select {
		case m := <-rf.applyCh:
			if !m.CommandValid || m.CommandIndex != want || m.Command != want {
				t.Fatalf("apply %d: got %+v", want, m)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for apply %d", want)
		}
	}
}

func TestCommitterDeliversPendingSnapshot(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	go rf.committer()
	defer rf.Kill()

	rf.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: 7, LastIncludedTerm: 1, Data: []byte("snap")}, &InstallSnapshotReply{})
	select {
	case m := <-rf.applyCh:
		if !m.SnapshotValid || m.SnapshotIndex != 7 || string(m.Snapshot) != "snap" {
			t.Fatalf("got %+v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for snapshot apply")
	}
}

func TestCommitterClosesApplyChOnKill(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	done := make(chan struct{})
	go func() { rf.committer(); close(done) }()
	time.Sleep(20 * time.Millisecond)
	rf.Kill()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("committer did not exit after Kill")
	}
	if _, ok := <-rf.applyCh; ok {
		t.Fatal("applyCh not closed")
	}
}

// ---------------------------------------------------------------------------
// Quorum adapter wake-ups
// ---------------------------------------------------------------------------

func TestSendWakeOnQuorumChangeOnlyForQuorumMembers(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CommitQuorum = []int{2}
	rf.unansweredRPCCount = map[int]int{1: MAX_UNANSWERED_RPC, 2: MAX_UNANSWERED_RPC}
	rf.quorumChangeChan = make(chan bool, 1)

	rf.sendWakeOnQuorumChangeChannel(1) // not in quorum
	time.Sleep(50 * time.Millisecond)
	if len(rf.quorumChangeChan) != 0 {
		t.Fatal("woke quorum adapter for a non-member")
	}
	rf.sendWakeOnQuorumChangeChannel(2)
	waitFor(t, time.Second, "quorum change wake", func() bool { return len(rf.quorumChangeChan) == 1 })
}

// ---------------------------------------------------------------------------
// Handlers write their state outside rf.mu, but before returning
// ---------------------------------------------------------------------------

// lockWithin reports whether mu could be locked within d (and leaves it locked).
func lockWithin(mu interface{ Lock() }, d time.Duration) bool {
	locked := make(chan struct{})
	go func() { mu.Lock(); close(locked) }()
	select {
	case <-locked:
		return true
	case <-time.After(d):
		return false
	}
}

// While a handler's disk write is held up, rf.mu must already be free (other
// goroutines are not stuck behind the disk) and the handler must not have
// returned (the reply is not sent before the state is written).
func TestHandlersWriteOutsideRaftLockBeforeReturning(t *testing.T) {
	handlers := map[string]func(rf *Raft){
		"AppendEntries": func(rf *Raft) {
			rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 3, 1)}, &AppendEntriesReply{})
		},
		"RequestVote": func(rf *Raft) {
			rf.RequestVote(&RequestVoteArgs{Term: 1, CandidateId: 2}, &RequestVoteReply{})
		},
	}
	for name, call := range handlers {
		t.Run(name, func(t *testing.T) {
			rf := newTestRaft(t, 5, 0)
			rf.persister.mu.Lock() // hold up the disk write
			released := false
			release := func() {
				if !released {
					released = true
					rf.persister.mu.Unlock()
				}
			}

			returned := make(chan struct{})
			go func() { call(rf); close(returned) }()
			// However the test exits, let the write finish before the temp
			// dir is removed, so a failure is reported instead of a panic.
			defer func() {
				release()
				select {
				case <-returned:
				case <-time.After(2 * time.Second):
				}
			}()

			// Wait until the handler has numbered its state (so it is at, or
			// past, its write), checking each time that rf.mu can be taken.
			// Writing under rf.mu would hold the lock from here on.
			deadline := time.Now().Add(2 * time.Second)
			for {
				if !lockWithin(&rf.mu, time.Second) {
					t.Fatal("rf.mu still held while the handler waits for its disk write")
				}
				seq := rf.persistSeq
				rf.mu.Unlock()
				if seq > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("handler never reached its write")
				}
				time.Sleep(time.Millisecond)
			}
			select {
			case <-returned:
				t.Fatal("handler returned before its state was written")
			case <-time.After(50 * time.Millisecond):
			}

			release() // let the write through
			select {
			case <-returned:
			case <-time.After(time.Second):
				t.Fatal("handler did not return after the write completed")
			}
			restored := newTestRaft(t, 5, 0)
			restored.readPersist(rf.persister.ReadRaftState())
			if restored.CurrentTerm != 1 {
				t.Fatalf("persisted term = %d, want 1", restored.CurrentTerm)
			}
		})
	}
}

// The stale-term path of AppendEntries writes nothing and releases rf.mu.
func TestAppendEntriesStaleTermReleasesLockWithoutWriting(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 5
	rf.AppendEntries(&AppendEntriesArgs{Term: 4, LeaderId: 1}, &AppendEntriesReply{})
	if !lockWithin(&rf.mu, time.Second) {
		t.Fatal("rf.mu left locked after a stale AppendEntries")
	}
	rf.mu.Unlock()
	if rf.persister.RaftStateSize() != 0 {
		t.Fatal("stale AppendEntries wrote state")
	}
}

// A changed state gets the next number; an unchanged one keeps its number.
func TestNextPersistedStateNumbering(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	s1, _ := rf.nextPersistedState()
	s2, _ := rf.nextPersistedState()
	if s1 == 0 || s2 != s1 {
		t.Fatalf("unchanged state numbered %d then %d; want the same non-zero number", s1, s2)
	}
	rf.CurrentTerm++
	if s3, _ := rf.nextPersistedState(); s3 != s1+1 {
		t.Fatalf("changed state numbered %d, want %d", s3, s1+1)
	}
}

func TestKillClosesPersister(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.Kill()
	rf.mu.Lock()
	rf.CurrentTerm = 9
	rf.persist()
	rf.mu.Unlock()
	if rf.persister.RaftStateSize() != 0 {
		t.Fatal("a killed peer still wrote its state")
	}
}

// A failed commit-quorum member triggers one broadcast per new uncommitted
// index, to every peer except itself and the leader.
func TestFallBackToMajorityBroadcastsOncePerIndex(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.dead = 1 // spawned senders exit at once instead of sending RPCs
	rf.role, rf.CurrentTerm = Leader, 1

	sent := rf.fallBackToMajority(1, 2, 5)
	if !reflect.DeepEqual(sent, []int{1, 3, 4}) {
		t.Fatalf("first fallback sent to %v, want [1 3 4]", sent)
	}
	if sent := rf.fallBackToMajority(1, 2, 5); sent != nil {
		t.Fatalf("repeat failure for the same entries sent to %v, want nothing", sent)
	}
	if sent := rf.fallBackToMajority(1, 2, 4); sent != nil {
		t.Fatalf("failure for older entries sent to %v, want nothing", sent)
	}
	if sent := rf.fallBackToMajority(1, 2, 6); len(sent) != 3 {
		t.Fatalf("new uncommitted entry sent to %v, want 3 peers", sent)
	}
}

func TestBecomeLeaderResetsFallbackIndex(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.dead = 1
	rf.fallbackIndex = 42
	rf.becomeLeader()
	if rf.fallbackIndex != 0 {
		t.Fatalf("fallbackIndex = %d after becoming leader, want 0", rf.fallbackIndex)
	}
}

// sameFile reports whether path still names the file described by before:
// every write renames a new file into place, so a rewrite changes it.
func sameFile(t *testing.T, path string, before os.FileInfo) bool {
	t.Helper()
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return os.SameFile(before, after)
}

// Heartbeats and rejected votes change nothing, so they must not rewrite (and
// fsync) the state file.
func TestUnchangedStateIsNotRewritten(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 3, 1)}, &AppendEntriesReply{})
	before, err := os.Stat(rf.persister.raftFile)
	if err != nil {
		t.Fatal(err)
	}

	reply := &AppendEntriesReply{}
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 3, PrevLogTerm: 1}, reply)
	if !reply.Success {
		t.Fatalf("heartbeat rejected: %+v", reply)
	}
	if !sameFile(t, rf.persister.raftFile, before) {
		t.Fatal("heartbeat rewrote the state file")
	}
	rf.RequestVote(&RequestVoteArgs{Term: 0, CandidateId: 2}, &RequestVoteReply{})
	if !sameFile(t, rf.persister.raftFile, before) {
		t.Fatal("stale vote request rewrote the state file")
	}

	rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 3, PrevLogTerm: 1, Entries: makeLogs(4, 4, 1)}, &AppendEntriesReply{})
	if sameFile(t, rf.persister.raftFile, before) {
		t.Fatal("a new entry did not rewrite the state file")
	}
}

// Skipping an unchanged state must not skip waiting for it: a heartbeat that
// arrives while the change it confirms is still being written must not reply
// until that write is on disk.
func TestUnchangedStateWaitsForInFlightWrite(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.persister.mu.Lock() // hold up the disk write
	released := false
	release := func() {
		if !released {
			released = true
			rf.persister.mu.Unlock()
		}
	}

	changeDone := make(chan struct{})
	go func() {
		rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, Entries: makeLogs(1, 3, 1)}, &AppendEntriesReply{})
		close(changeDone)
	}()
	heartbeatDone := make(chan struct{})
	defer func() {
		release()
		for _, c := range []chan struct{}{changeDone, heartbeatDone} {
			select {
			case <-c:
			case <-time.After(2 * time.Second):
			}
		}
	}()

	// wait until the change has been numbered (and rf.mu released)
	deadline := time.Now().Add(2 * time.Second)
	for {
		rf.mu.Lock()
		seq := rf.persistSeq
		rf.mu.Unlock()
		if seq > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("change never reached its write")
		}
		time.Sleep(time.Millisecond)
	}

	go func() {
		rf.AppendEntries(&AppendEntriesArgs{Term: 1, LeaderId: 1, PrevLogIndex: 3, PrevLogTerm: 1}, &AppendEntriesReply{})
		close(heartbeatDone)
	}()
	select {
	case <-heartbeatDone:
		t.Fatal("heartbeat replied before the state it confirms was written")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case <-heartbeatDone:
	case <-time.After(time.Second):
		t.Fatal("heartbeat did not return after the write completed")
	}
}
