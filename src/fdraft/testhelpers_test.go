package fdraft

import (
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sasha-s/go-deadlock"
)

// newTestPersister returns a Persister whose files live in a per-test temp dir,
// so tests never touch src/files.
func newTestPersister(t testing.TB, id int) *Persister {
	t.Helper()
	dir := t.TempDir()
	ps := &Persister{
		id:           id,
		raftFile:     filepath.Join(dir, "raft"),
		snapshotFile: filepath.Join(dir, "snapshot"),
	}
	t.Cleanup(ps.Close) // before the dir is removed: leaders save in the background
	return ps
}

// testNodes builds n nodes; each node's NearByNodes are the next two ids (mod n).
func testNodes(n int) []Node {
	nodes := make([]Node, n)
	for i := range nodes {
		nodes[i] = Node{Id: i, NearByNodes: []int{(i + 1) % n, (i + 2) % n}}
	}
	return nodes
}

// newTestRaft builds a Raft peer like Make() does, but without starting the
// ticker/committer goroutines, so handlers can be exercised deterministically.
func newTestRaft(t *testing.T, n, me int) *Raft {
	t.Helper()
	rf := &Raft{
		peers:                    testNodes(n),
		persister:                newTestPersister(t, me),
		me:                       me,
		VotedFor:                 NULL_VALUE,
		LeaderId:                 NULL_VALUE,
		LastKnownLeader:          NULL_VALUE,
		role:                     Follower,
		retry:                    true,
		Logs:                     make([]Log, 0),
		applyCh:                  make(chan ApplyMsg, 100),
		nextIndex:                map[int]int{},
		matchIndex:               map[int]int{},
		rand:                     rand.New(rand.NewSource(1)),
		CommitQuorum:             make([]int, 0),
		pendingCommitQuorum:      make([]int, 0),
		pendingQuorumChangeIndex: NULL_VALUE,
		quorumChangeChan:         make(chan bool),
	}
	rf.applyCond = new(deadlock.Cond)
	rf.applyCond.Cond = *sync.NewCond(&rf.mu)
	rf.resetElectionTimeout()
	return rf
}

// makeLogs returns entries with indexes from..to (inclusive), all in the given term.
func makeLogs(from, to, term int) []Log {
	logs := make([]Log, 0, to-from+1)
	for i := from; i <= to; i++ {
		logs = append(logs, Log{Term: term, Index: i, Command: i, Type: CLIENT_OPERATION})
	}
	return logs
}

// waitFor polls cond until it is true or the timeout elapses.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}
