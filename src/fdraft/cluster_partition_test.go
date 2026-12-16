package fdraft

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Failure scenarios in a live 5-node cluster whose commit quorum is the leader
// plus one follower ("cq" below). An entry commits on {leader, cq} or on any 3
// nodes; winning an election takes 4 votes, so that it meets both.

// partitionCluster is a testCluster with fault injection, a record of the
// writes acknowledged so far, and a monitor checking safety throughout.
type partitionCluster struct {
	*testCluster
	leader, cq int
	rest       []int // the three nodes outside {leader, cq}
	ck         *Clerk
	want       map[string]string
	writes     int
}

func newPartitionCluster(t *testing.T) *partitionCluster {
	t.Helper()
	skipShort(t)
	t.Parallel() // each cluster spends its first 15s idle
	c := &partitionCluster{
		testCluster: newTestClusterOpts(t, 5, clusterOpts{maxraftstate: -1, net: newFaultNet()}),
		want:        map[string]string{},
	}
	c.ck = c.clerk()
	c.monitorSafety()
	c.leader = c.waitLeader(40 * time.Second)
	c.write(3, 20*time.Second)
	c.refreshRoles()
	c.waitReplicated(10*time.Second, c.want)
	return c
}

// refreshRoles re-reads who leads and who is in the commit quorum.
func (c *partitionCluster) refreshRoles() {
	c.t.Helper()
	waitFor(c.t, 30*time.Second, "a leader with a stable commit quorum", func() bool {
		c.leader = c.testCluster.leader()
		if c.leader == -1 {
			return false
		}
		q := c.stableQuorum(c.leader)
		if len(q) != 1 || q[0] == c.leader {
			return false
		}
		c.cq = q[0]
		return true
	})
	c.rest = c.others(c.leader, c.cq)
	c.t.Logf("leader %d, commit quorum member %d, rest %v", c.leader, c.cq, c.rest)
}

func (c *partitionCluster) others(not ...int) []int {
	var ids []int
	for i := range c.servers {
		if !slices.Contains(not, i) {
			ids = append(ids, i)
		}
	}
	return ids
}

func (c *partitionCluster) partition(groups ...[]int) {
	c.t.Logf("partition %v", groups)
	c.net.partition(len(c.servers), groups...)
}

func (c *partitionCluster) heal() {
	c.t.Log("heal")
	c.net.heal(len(c.servers))
}

// write appends n new values, each of which must be acknowledged in time. They
// are Appends so that an op applied twice shows up as a doubled value.
func (c *partitionCluster) write(n int, d time.Duration) {
	c.t.Helper()
	within(c.t, d, fmt.Sprintf("%d writes", n), func() {
		for range n {
			k := fmt.Sprintf("w%d", c.writes)
			c.ck.Append(k, "["+k+"]")
			c.want[k] = "[" + k + "]"
			c.writes++
		}
	})
}

// tryWrite sends one Put to one node and reports whether it was acknowledged.
func (c *partitionCluster) tryWrite(node int, key string) bool {
	ck := c.clerk()
	reply := &PutAppendReply{}
	args := &PutAppendArgs{Key: key, Value: "x", Op: opPut, ClientId: ck.me, OpId: 1}
	return ck.Call(node, "KVServer.PutAppend", args, reply) && reply.Err == OK
}

// noCommits asserts that no node acknowledges a write during d.
func (c *partitionCluster) noCommits(d time.Duration) {
	c.t.Helper()
	var wg sync.WaitGroup
	end := time.Now().Add(d)
	for i := range c.servers {
		wg.Go(func() {
			for n := 0; time.Now().Before(end); n++ {
				if c.tryWrite(i, fmt.Sprintf("unavailable-%d-%d", i, n)) {
					c.t.Errorf("node %d committed a write without a quorum", i)
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
	wg.Wait()
}

// noLeaderAmong asserts that none of ids leads at any time during d.
func (c *partitionCluster) noLeaderAmong(d time.Duration, ids ...int) {
	c.t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for _, i := range ids {
			if _, ok := c.rf(i).GetState(); ok {
				c.t.Fatalf("node %d became leader without an election quorum", i)
			}
		}
	}
}

func (c *partitionCluster) waitLeaderAmong(d time.Duration, ids ...int) int {
	c.t.Helper()
	l := -1
	waitFor(c.t, d, fmt.Sprintf("a leader among %v", ids), func() bool {
		for _, i := range ids {
			if _, ok := c.rf(i).GetState(); ok {
				l = i
				return true
			}
		}
		return false
	})
	return l
}

// recovered heals the network and checks that the cluster takes writes again
// and that every node ends up with exactly the acknowledged data.
func (c *partitionCluster) recovered() {
	c.t.Helper()
	c.heal()
	c.write(3, 40*time.Second)
	c.waitReplicated(30*time.Second, c.want)
}

// monitorSafety samples all nodes until the test ends, checking that no term
// has two leaders and that an index, once committed on any node, holds the
// same entry on every node that commits it, then and later.
func (c *partitionCluster) monitorSafety() {
	type id struct {
		term int
		cmd  string
	}
	leaders := map[int]int{}  // term -> leader
	committed := map[int]id{} // index -> entry
	checked := map[int]int{}  // node -> its commit index when last sampled
	samples := 0
	sample := func() {
		samples++
		for i := range c.servers {
			rf := c.rf(i)
			rf.mu.Lock()
			role, term := rf.role, rf.CurrentTerm
			commit := rf.commitIndex
			logs := slices.Clone(rf.Logs[:commit-rf.LastIncludedIndex]) // the rest is compacted
			rf.mu.Unlock()
			if role == Leader {
				if l, ok := leaders[term]; ok && l != i {
					c.t.Errorf("SAFETY: nodes %d and %d both led term %d", l, i, term)
				}
				leaders[term] = i
			}
			if commit < checked[i] {
				c.t.Errorf("SAFETY: node %d's commit index went back from %d to %d", i, checked[i], commit)
			}
			checked[i] = commit
			for _, e := range logs {
				got := id{e.Term, fmt.Sprintf("%v %v", e.Command, e.Configuration)}
				if want, ok := committed[e.Index]; ok && want != got {
					c.t.Errorf("SAFETY: node %d committed %v at index %d, where %v was committed before", i, got, e.Index, want)
				}
				committed[e.Index] = got
			}
		}
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for !c.t.Failed() {
			sample()
			select {
			case <-stop:
				sample()
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	// Registered after the cluster's cleanup, so it runs before the nodes are killed.
	c.t.Cleanup(func() {
		close(stop)
		<-done
		c.t.Logf("safety monitor: %d samples, %d committed entries, %d terms with a leader", samples, len(committed), len(leaders))
	})
}

// waitQuorumWithout waits until the leader's commit quorum excludes ids.
func (c *partitionCluster) waitQuorumWithout(d time.Duration, ids ...int) {
	c.t.Helper()
	waitFor(c.t, d, fmt.Sprintf("a commit quorum without %v", ids), func() bool {
		l := c.testCluster.leader()
		q := c.stableQuorum(l)
		return len(q) > 0 && !slices.ContainsFunc(q, func(m int) bool { return slices.Contains(ids, m) })
	})
}

/*
* Commit-quorum member drops connections while its process stays up
 */

func TestPartitionQuorumMemberUnreachable(t *testing.T) {
	t.Parallel()
	for name, st := range map[string]linkState{"refused": linkRefused, "silent": linkSilent} {
		t.Run(name, func(t *testing.T) {
			c := newPartitionCluster(t)
			c.net.set(st, linksOf(c.cq, c.others()...)...)
			c.write(5, 10*time.Second) // by majority
			c.waitQuorumWithout(20*time.Second, c.cq)
			if l := c.testCluster.leader(); l != c.leader {
				t.Fatalf("leader changed from %d to %d; losing one follower must not cost leadership", c.leader, l)
			}
			c.write(5, 10*time.Second) // by the new commit quorum
			c.recovered()
		})
	}
}

// Connections to the member keep breaking, often with a call in flight.
func TestPartitionQuorumMemberConnectionsFlap(t *testing.T) {
	c := newPartitionCluster(t)
	resets := 0
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(15 * time.Millisecond):
				resets += c.net.reset(c.cq)
			}
		}
	}()
	c.write(100, 60*time.Second)
	close(stop)
	<-done
	if resets < 10 {
		t.Fatalf("only %d connections were reset; the scenario did not happen", resets)
	}
	t.Logf("reset %d connections", resets)
	c.recovered()
}

// The member receives and stores entries, but its acknowledgements are lost.
func TestPartitionQuorumMemberRepliesLost(t *testing.T) {
	c := newPartitionCluster(t)
	c.net.set(linkSilent, link{c.cq, c.leader})
	c.write(5, 40*time.Second)
	c.recovered()
}

// Only the leader-member link is cut. The member hears no leader, so it
// campaigns and deposes the leader until a node that reaches everyone leads.
func TestPartitionOnlyLeaderToQuorumMemberCut(t *testing.T) {
	c := newPartitionCluster(t)
	c.net.set(linkSilent, linksOf(c.leader, c.cq)...)
	c.write(5, 40*time.Second)
	// A node reaching all others must end up leading, and the writes must
	// reach all five nodes although the link is still cut.
	waitFor(t, 60*time.Second, "a leader that reaches everyone", func() bool {
		return slices.Contains(c.rest, c.testCluster.leader())
	})
	c.write(3, 20*time.Second)
	c.waitReplicated(20*time.Second, c.want)
	c.recovered()
}

// The replacement member fails as well, leaving a bare majority.
func TestPartitionSuccessiveQuorumMembersLost(t *testing.T) {
	c := newPartitionCluster(t)
	first := c.cq
	c.net.set(linkSilent, linksOf(first, c.others()...)...)
	c.write(3, 10*time.Second)
	c.waitQuorumWithout(20*time.Second, first)
	c.refreshRoles()
	second := c.cq
	c.net.set(linkSilent, linksOf(second, c.others()...)...)
	c.write(3, 10*time.Second)
	c.waitQuorumWithout(30*time.Second, first, second)
	c.write(3, 10*time.Second)
	c.recovered()
}

/*
* Leader partitions
 */

// Two nodes, leader and commit quorum, stay available; the other three are a
// majority but cannot elect, or they would miss what the two commit.
func TestPartitionLeaderWithQuorumMember(t *testing.T) {
	c := newPartitionCluster(t)
	c.partition([]int{c.leader, c.cq}, c.rest)
	c.write(5, 10*time.Second)
	c.noLeaderAmong(5*time.Second, c.rest...)
	c.write(5, 10*time.Second)
	c.recovered()
}

// Entries stored only on {leader, cq} are committed. When either of the two is
// then cut off, the next leader must still have them.
func TestPartitionQuorumOnlyCommitsSurvive(t *testing.T) {
	t.Parallel()
	for _, lost := range []string{"leader", "member"} {
		t.Run("then "+lost+" lost", func(t *testing.T) {
			c := newPartitionCluster(t)
			c.partition([]int{c.leader, c.cq}, c.rest)
			c.write(5, 10*time.Second)
			for _, i := range c.rest {
				if _, ok := c.kvTable(i)[fmt.Sprintf("w%d", c.writes-1)]; ok {
					t.Fatalf("write crossed the partition to node %d", i)
				}
			}
			gone, holder := c.leader, c.cq
			if lost == "member" {
				gone, holder = c.cq, c.leader
			}
			side := c.others(gone)
			c.partition(side, []int{gone})
			// All 4 votes are needed, so only the node holding the entries can win.
			waitFor(t, 60*time.Second, fmt.Sprintf("node %d to lead with every write", holder), func() bool {
				if _, ok := c.rf(holder).GetState(); !ok {
					return false
				}
				for _, i := range side {
					got := c.kvTable(i)
					for k, v := range c.want {
						if got[k] != v {
							return false
						}
					}
				}
				return true
			})
			c.write(3, 20*time.Second)
			c.recovered()
		})
	}
}

// The leader keeps a majority but loses its commit quorum.
func TestPartitionLeaderWithMajorityWithoutQuorumMember(t *testing.T) {
	c := newPartitionCluster(t)
	minority := []int{c.cq, c.rest[2]}
	c.partition([]int{c.leader, c.rest[0], c.rest[1]}, minority)
	c.write(5, 10*time.Second)
	c.waitQuorumWithout(30*time.Second, minority...)
	c.write(5, 10*time.Second)
	c.noLeaderAmong(2*time.Second, minority...)
	c.recovered()
}

// Neither side can do anything: {leader, f} has no commit quorum and no
// majority; the other three have a majority but only 3 of the 4 votes needed.
// Being unavailable here is the price of 2-node commits.
func TestPartitionNeitherSideAvailable(t *testing.T) {
	c := newPartitionCluster(t)
	majority := []int{c.cq, c.rest[1], c.rest[2]}
	c.partition([]int{c.leader, c.rest[0]}, majority)
	var wg sync.WaitGroup
	wg.Go(func() { c.noCommits(6 * time.Second) })
	c.noLeaderAmong(6*time.Second, majority...)
	wg.Wait()
	c.recovered()
}

// The other four replace an isolated leader, which still believes it leads
// but cannot commit; what it accepted meanwhile is discarded.
func TestPartitionLeaderAlone(t *testing.T) {
	c := newPartitionCluster(t)
	old := c.leader
	c.partition([]int{old}, c.others(old))
	if c.tryWrite(old, "lost") {
		t.Fatal("isolated leader acknowledged a write")
	}
	l := c.waitLeaderAmong(60*time.Second, c.others(old)...)
	t.Logf("new leader %d", l)
	c.write(5, 30*time.Second)
	if c.tryWrite(old, "lost") {
		t.Fatal("isolated leader acknowledged a write after being replaced")
	}
	c.recovered()
	for i := range c.servers {
		if _, ok := c.kvTable(i)["lost"]; ok {
			t.Errorf("node %d applied a write that was never committed", i)
		}
	}
}

func TestPartitionEveryNodeIsolated(t *testing.T) {
	c := newPartitionCluster(t)
	c.partition()
	var wg sync.WaitGroup
	wg.Go(func() { c.noCommits(6 * time.Second) })
	c.noLeaderAmong(6*time.Second, c.others(c.leader)...)
	wg.Wait()
	c.recovered()
}

// An isolated leader piles up entries nobody else has while the others commit
// past it and compact. Healed, it needs a snapshot that ends in the middle of
// its abandoned entries, and the first transfer is itself cut off.
func TestPartitionStaleLeaderCatchesUpBySnapshot(t *testing.T) {
	c := newPartitionCluster(t)
	old := c.leader
	c.partition([]int{old}, c.others(old))
	for i := range 200 {
		c.rf(old).Start(Op{Type: opPut, Key: "lost", Value: "x", ClientId: 1, OpId: i + 1})
	}
	c.waitLeaderAmong(60*time.Second, c.others(old)...)
	c.write(SNAPSHOT_CACHE_SIZE+20, 60*time.Second)
	last := fmt.Sprintf("w%d", c.writes-1)
	for _, i := range c.others(old) {
		// Equal snapshots, so that any of the four can lead after healing.
		waitFor(t, 10*time.Second, fmt.Sprintf("node %d to apply every write", i), func() bool {
			return c.kvTable(i)[last] != ""
		})
		c.snapshot(i)
	}
	l := c.testCluster.leader()
	snapAt, _ := c.raftIndexes(l)
	if _, last := c.raftIndexes(old); snapAt == 0 || last <= snapAt {
		t.Fatalf("snapshot ends at %d, old leader's log at %d; the scenario needs a conflicting suffix", snapAt, last)
	}

	// Lose the replies only: snapshots arrive, acknowledgements do not.
	c.heal()
	c.net.set(linkSilent, link{old, l})
	time.Sleep(2 * time.Second)
	c.recovered()
	if included, _ := c.raftIndexes(old); included < snapAt {
		t.Fatalf("node %d caught up without the snapshot (LastIncludedIndex %d, want >= %d)", old, included, snapAt)
	}
	for i := range c.servers {
		if _, ok := c.kvTable(i)["lost"]; ok {
			t.Errorf("node %d applied an entry that was never committed", i)
		}
	}
}

// snapshot makes node i compact its log now, as its snapshoter would.
func (c *partitionCluster) snapshot(i int) {
	c.t.Helper()
	kv := c.servers[i].Proxy.kvServer
	kv.mu.Lock()
	defer kv.mu.Unlock()
	data := kv.kvServerSnapshot()
	if data == nil {
		c.t.Fatal("could not encode a snapshot")
	}
	kv.rf.Snapshot(kv.appliedCommandIndex, data)
}

// Random faults under concurrent clients. FDRAFT_SEED replays a fault sequence
// (its timing against the cluster still varies).
func TestPartitionRandomFaults(t *testing.T) {
	c := newPartitionCluster(t)
	seed := time.Now().UnixNano()
	if s := os.Getenv("FDRAFT_SEED"); s != "" {
		var err error
		if seed, err = strconv.ParseInt(s, 10, 64); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("FDRAFT_SEED=%d", seed)
	rng := rand.New(rand.NewSource(seed))

	const clients = 4
	stop := make(chan struct{})
	logs := make([]string, clients) // acknowledged appends of each client, in order
	var wg sync.WaitGroup
	for w := range clients {
		wg.Go(func() {
			ck := c.clerk()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				v := fmt.Sprintf("%d,", n)
				ck.Append(fmt.Sprintf("client%d", w), v)
				logs[w] += v
				// A read must see all of this client's acknowledged writes.
				if got := ck.Get(fmt.Sprintf("client%d", w)); got != logs[w] {
					t.Errorf("client %d read %d bytes, want its %d acknowledged", w, len(got), len(logs[w]))
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}

	for range 12 {
		leader := max(c.testCluster.leader(), 0)
		perm := rng.Perm(len(c.servers))
		switch rng.Intn(5) {
		case 0: // random split
			k := 1 + rng.Intn(len(perm)-1)
			c.partition(perm[:k], perm[k:])
		case 1: // leader alone
			c.partition([]int{leader}, c.others(leader))
		case 2: // leader with its commit quorum
			side := append([]int{leader}, c.rf(leader).GetCommitQuorum()...)
			c.partition(side, c.others(side...))
		case 3: // one direction of a few links
			c.net.set(linkSilent, link{perm[0], perm[1]}, link{perm[2], perm[3]})
			t.Logf("one-way loss %d->%d, %d->%d", perm[0], perm[1], perm[2], perm[3])
		case 4: // break connections of a node that stays reachable
			t.Logf("reset %d connections of node %d", c.net.reset(perm[0]), perm[0])
		}
		time.Sleep(time.Duration(500+rng.Intn(2500)) * time.Millisecond)
		if rng.Intn(2) == 0 {
			c.heal()
			time.Sleep(time.Duration(rng.Intn(3000)) * time.Millisecond)
		}
	}
	c.heal()
	close(stop)
	within(t, 60*time.Second, "clients finishing after the last fault", wg.Wait)

	final := maps.Clone(c.want)
	for w, l := range logs {
		final[fmt.Sprintf("client%d", w)] = l
		t.Logf("client %d: %d acknowledged appends", w, strings.Count(l, ","))
		if l == "" {
			t.Errorf("client %d made no progress", w)
		}
	}
	c.want = final
	c.recovered()
}
