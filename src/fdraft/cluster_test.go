package fdraft

import (
	"fmt"
	"net"
	"net/rpc"
	"reflect"
	"testing"
	"time"
)

// testCluster runs n full nodes (Raft + KVServer + net/rpc) in-process on
// loopback ports, each with its own temp-dir persister.
type testCluster struct {
	t       *testing.T
	nodes   []Node
	servers []*Server
	dead    []bool
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, nodes: testNodes(n), servers: make([]*Server, n), dead: make([]bool, n)}
	lns := make([]net.Listener, n)
	for i := range c.nodes {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		c.nodes[i].Address = ln.Addr().String()
	}
	for i := range c.nodes {
		c.servers[i] = newServer(i, 0, Config{Nodes: c.nodes}, newTestPersister(t, i), lns[i], -1)
		go c.servers[i].serve()
	}
	t.Cleanup(func() {
		for i, s := range c.servers {
			if !c.dead[i] {
				s.Kill()
			}
		}
	})
	return c
}

func (c *testCluster) kill(i int) {
	c.dead[i] = true
	c.servers[i].Kill()
}

func (c *testCluster) rf(i int) *Raft { return c.servers[i].Proxy.kvServer.rf }

// leader returns the live node that believes it leads the highest term, or -1.
func (c *testCluster) leader() int {
	best, bestTerm := -1, -1
	for i := range c.servers {
		if c.dead[i] {
			continue
		}
		if term, ok := c.rf(i).GetState(); ok && term > bestTerm {
			best, bestTerm = i, term
		}
	}
	return best
}

func (c *testCluster) waitLeader(timeout time.Duration) int {
	c.t.Helper()
	l := -1
	waitFor(c.t, timeout, "leader election", func() bool { l = c.leader(); return l != -1 })
	return l
}

// stableQuorum returns the leader's commit quorum once it is not mid-change.
func (c *testCluster) stableQuorum(l int) []int {
	rf := c.rf(l)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.pendingQuorumChange || len(rf.CommitQuorum) == 0 {
		return nil
	}
	return append([]int(nil), rf.CommitQuorum...)
}

func (c *testCluster) clerk() *Clerk {
	return &Clerk{servers: map[int]*rpc.Client{}, me: Nrand(), opId: 1, config: Config{Nodes: c.nodes}}
}

// within runs f, failing the test if it does not finish in time (Clerk retries forever).
func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not complete within %v", what, d)
	}
}

// waitReplicated waits until every live node's KV table matches want for the given keys.
func (c *testCluster) waitReplicated(timeout time.Duration, want map[string]string) {
	c.t.Helper()
	waitFor(c.t, timeout, "replication to all live nodes", func() bool {
		for i, s := range c.servers {
			if c.dead[i] {
				continue
			}
			kv := s.Proxy.kvServer
			kv.mu.Lock()
			got := map[string]string{}
			for k := range want {
				got[k] = kv.Tbl[k]
			}
			kv.mu.Unlock()
			if !reflect.DeepEqual(got, want) {
				return false
			}
		}
		return true
	})
}

func TestClusterReplicationAndFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("cluster test waits for Raft's 15s startup delay")
	}
	c := newTestCluster(t, 5)
	ck := c.clerk()

	// --- 1. Election and basic replication -------------------------------
	leader := c.waitLeader(30 * time.Second)
	t.Logf("initial leader: %d", leader)

	want := map[string]string{}
	within(t, 15*time.Second, "initial writes", func() {
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("k%d", i)
			ck.Put(k, "v")
			ck.Append(k, fmt.Sprint(i))
			want[k] = "v" + fmt.Sprint(i)
		}
	})
	within(t, 5*time.Second, "read", func() {
		if got := ck.Get("k3"); got != "v3" {
			t.Errorf("Get(k3) = %q, want \"v3\"", got)
		}
		if got := ck.Get("missing"); got != "" {
			t.Errorf("Get(missing) = %q, want \"\"", got)
		}
	})
	c.waitReplicated(10*time.Second, want)

	// --- 2. Leader failure: a new leader takes over -----------------------
	c.kill(leader)
	t.Logf("killed leader %d", leader)
	leader = c.waitLeader(30 * time.Second)
	t.Logf("new leader: %d", leader)

	within(t, 15*time.Second, "writes after leader failover", func() {
		ck.Put("after-leader-crash", "ok")
		want["after-leader-crash"] = "ok"
		if got := ck.Get("k5"); got != "v5" {
			t.Errorf("Get(k5) after failover = %q, want \"v5\"", got)
		}
	})
	c.waitReplicated(10*time.Second, want)

	// --- 3. Commit-quorum member failure: writes continue and the leader
	//        replaces the failed member in its commit quorum ----------------
	var quorum []int
	waitFor(t, 15*time.Second, "stable commit quorum", func() bool {
		quorum = c.stableQuorum(leader)
		return quorum != nil
	})
	victim := quorum[0]
	c.kill(victim)
	t.Logf("leader %d: killed commit-quorum member %d", leader, victim)

	within(t, 15*time.Second, "writes after commit-quorum failure", func() {
		for i := 0; i < 5; i++ {
			k := fmt.Sprintf("q%d", i)
			ck.Put(k, "x")
			want[k] = "x"
		}
	})
	waitFor(t, 20*time.Second, "commit quorum to drop the failed node", func() bool {
		q := c.stableQuorum(leader)
		return q != nil && !reflect.DeepEqual(q, quorum)
	})
	newQuorum := c.stableQuorum(leader)
	for _, id := range newQuorum {
		if id == victim || id == leader {
			t.Fatalf("new commit quorum %v contains the failed node or the leader", newQuorum)
		}
	}
	t.Logf("commit quorum changed %v -> %v", quorum, newQuorum)

	within(t, 10*time.Second, "writes with new commit quorum", func() {
		ck.Put("final", "done")
		want["final"] = "done"
	})
	c.waitReplicated(10*time.Second, want)
}
