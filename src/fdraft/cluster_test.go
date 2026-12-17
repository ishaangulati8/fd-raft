package fdraft

import (
	"fmt"
	"net"
	"net/rpc"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

// testCluster runs n full nodes (Raft + KVServer + net/rpc) in-process on
// loopback ports. Each node keeps its persister files in its own temp dir, so a
// killed node can be restarted from what it wrote to disk.
type testCluster struct {
	t            *testing.T
	nodes        []Node
	servers      []*Server
	lns          []net.Listener
	dirs         []string
	dead         []bool
	batching     int
	maxraftstate int
	net          *faultNet // nil = plain TCP between nodes
}

type clusterOpts struct {
	batching     int // 1 = leader sends entries from the batcher, as in the -bat- experiments
	maxraftstate int // snapshot threshold in bytes; -1 disables snapshots
	net          *faultNet
}

func newTestCluster(t *testing.T, n int) *testCluster {
	return newTestClusterOpts(t, n, clusterOpts{maxraftstate: -1})
}

func newTestClusterOpts(t *testing.T, n int, o clusterOpts) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, nodes: testNodes(n), servers: make([]*Server, n), lns: make([]net.Listener, n),
		dirs: make([]string, n), dead: make([]bool, n), batching: o.batching, maxraftstate: o.maxraftstate, net: o.net,
	}
	for i := range c.nodes {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.lns[i] = ln
		c.nodes[i].Address = ln.Addr().String()
		c.dirs[i] = t.TempDir()
	}
	for i := range c.nodes {
		c.startServer(i)
	}
	t.Cleanup(func() {
		for i := range c.servers {
			if !c.dead[i] {
				c.kill(i)
			}
		}
	})
	return c
}

// persister opens node i's files afresh, as a restarted process would.
func (c *testCluster) persister(i int) *Persister {
	return &Persister{
		id:           i,
		raftFile:     filepath.Join(c.dirs[i], "raft"),
		snapshotFile: filepath.Join(c.dirs[i], "snapshot"),
	}
}

func (c *testCluster) startServer(i int) {
	c.servers[i] = newServer(i, c.batching, Config{Nodes: c.nodes}, c.persister(i), c.lns[i], c.maxraftstate)
	if c.net != nil {
		c.net.install(c.servers[i])
	}
	c.dead[i] = false
	go c.servers[i].serve()
}

// kill crashes node i; Server.Kill also closes all of its connections.
func (c *testCluster) kill(i int) {
	c.dead[i] = true
	c.servers[i].Kill()
}

// restart brings a killed node back on the same address, from its own files.
func (c *testCluster) restart(i int) {
	c.t.Helper()
	if !c.dead[i] {
		c.t.Fatalf("restart of live node %d", i)
	}
	var ln net.Listener
	waitFor(c.t, 5*time.Second, fmt.Sprintf("rebinding %s", c.nodes[i].Address), func() bool {
		var err error
		ln, err = net.Listen("tcp", c.nodes[i].Address)
		return err == nil
	})
	c.lns[i] = ln
	c.startServer(i)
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
	skipShort(t)
	runReplicationAndFailover(t, newTestCluster(t, 5))
}

// The same scenario with batching on: the leader persists and sends new
// entries from the batcher every BATCHER_DURATION instead of on each Start.
func TestClusterBatchingReplicationAndFailover(t *testing.T) {
	skipShort(t)
	runReplicationAndFailover(t, newTestClusterOpts(t, 5, clusterOpts{batching: 1, maxraftstate: -1}))
}

func skipShort(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("cluster test waits for Raft's 15s startup delay")
	}
}

// concurrentWrites runs one clerk per writer (a Clerk is not safe for
// concurrent use), each putting n keys prefixed by its id, and records them in want.
func (c *testCluster) concurrentWrites(writers, n int, prefix string, want map[string]string) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := c.clerk()
			for i := range n {
				k, v := fmt.Sprintf("%s-%d-%d", prefix, w, i), fmt.Sprint(i)
				ck.Put(k, v)
				mu.Lock()
				want[k] = v
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

func runReplicationAndFailover(t *testing.T, c *testCluster) {
	ck := c.clerk()

	// --- 1. Election and basic replication -------------------------------
	leader := c.waitLeader(30 * time.Second)
	t.Logf("initial leader: %d", leader)

	want := map[string]string{}
	within(t, 15*time.Second, "initial writes", func() {
		for i := range 10 {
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
	// Concurrent clients: with batching, several entries share one append.
	within(t, 30*time.Second, "concurrent writes", func() {
		c.concurrentWrites(5, 10, "c", want)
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
	// The quorum may still name the node killed in step 2; the leader must
	// replace it before a live member can be failed.
	var quorum []int
	waitFor(t, 20*time.Second, "stable commit quorum of live nodes", func() bool {
		quorum = c.stableQuorum(leader)
		if quorum == nil {
			return false
		}
		for _, id := range quorum {
			if c.dead[id] {
				return false
			}
		}
		return true
	})
	victim := quorum[0]
	if c.dead[victim] {
		t.Fatalf("victim %d is already dead", victim)
	}
	c.kill(victim)
	t.Logf("leader %d: killed commit-quorum member %d", leader, victim)

	within(t, 15*time.Second, "writes after commit-quorum failure", func() {
		for i := range 5 {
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
