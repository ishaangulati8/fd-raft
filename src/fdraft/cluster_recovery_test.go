package fdraft

import (
	"fmt"
	"maps"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// noFsync turns off fsync for one test. Use it only where durability against
// power loss is not what is tested: process crashes keep the page cache, so
// restarts still see every write. Servers must be started after this call;
// the deferred restore runs after the cluster cleanup has killed them all.
func noFsync(t *testing.T) {
	prev := syncWrites
	syncWrites = false
	t.Cleanup(func() { syncWrites = prev })
}

func (c *testCluster) raftIndexes(i int) (lastIncluded, lastLog int) {
	rf := c.rf(i)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	lastLog, _ = rf.getLastLogIndexAndTerm()
	return rf.LastIncludedIndex, lastLog
}

func (c *testCluster) kvTable(i int) map[string]string {
	kv := c.servers[i].Proxy.kvServer
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return maps.Clone(kv.Tbl)
}

// follower returns a live node that is neither the leader nor in its commit quorum.
func (c *testCluster) follower(leader int) int {
	c.t.Helper()
	var quorum []int
	waitFor(c.t, 20*time.Second, "stable commit quorum", func() bool {
		quorum = c.stableQuorum(leader)
		return quorum != nil
	})
	inQuorum := map[int]bool{leader: true}
	for _, id := range quorum {
		inQuorum[id] = true
	}
	for i := range c.servers {
		if !c.dead[i] && !inQuorum[i] {
			return i
		}
	}
	c.t.Fatalf("no follower outside leader %d and quorum %v", leader, quorum)
	return -1
}

// A follower that was down while the leader compacted its log past the
// follower's last entry (and past the snapshot cache) can only catch up by
// InstallSnapshot. After that, a restart restores it from its own snapshot.
func TestClusterSnapshotCatchUp(t *testing.T) {
	skipShort(t)
	noFsync(t) // 600+ sequential writes; fsync would make this take minutes
	// Small enough that the state passes snapshotThresholdRatio well before
	// the applier first wakes the snapshoter (after snapshoterAppliedMsgInterval entries).
	c := newTestClusterOpts(t, 5, clusterOpts{maxraftstate: 4096})
	leader := c.waitLeader(30 * time.Second)
	ck := c.clerk()

	want := map[string]string{}
	within(t, 10*time.Second, "initial writes", func() {
		for i := range 10 {
			k := fmt.Sprintf("a%d", i)
			ck.Put(k, "x")
			ck.Append(k, fmt.Sprint(i)) // a replayed Append would show up as a doubled suffix
			want[k] = "x" + fmt.Sprint(i)
		}
	})
	c.waitReplicated(10*time.Second, want)

	victim := c.follower(leader)
	c.kill(victim)
	_, victimLast := c.raftIndexes(victim)
	t.Logf("leader %d, killed follower %d at log index %d", leader, victim, victimLast)

	n := snapshoterAppliedMsgInterval + 100
	within(t, 60*time.Second, fmt.Sprintf("%d writes", n), func() {
		for i := range n {
			k := fmt.Sprintf("b%d", i)
			ck.Put(k, fmt.Sprint(i))
			want[k] = fmt.Sprint(i)
		}
	})
	// The leader must have compacted past the victim's log and the cache in
	// front of its snapshot, or AppendEntries alone could catch the victim up.
	waitFor(t, 20*time.Second, "leader snapshot past the follower's log", func() bool {
		included, _ := c.raftIndexes(leader)
		return included > victimLast+SNAPSHOT_CACHE_SIZE+1
	})
	leaderIncluded, _ := c.raftIndexes(leader)
	t.Logf("leader snapshot covers through index %d", leaderIncluded)

	c.restart(victim)
	c.waitReplicated(30*time.Second, want)
	if included, _ := c.raftIndexes(victim); included <= victimLast {
		t.Fatalf("follower %d caught up without a snapshot (LastIncludedIndex %d, log was at %d)",
			victim, included, victimLast)
	}

	// Restart again: the KV table must come back from the follower's own
	// snapshot file, before any message from the leader is applied.
	victimIncluded, _ := c.raftIndexes(victim)
	c.kill(victim)
	c.restart(victim)
	if got := c.kvTable(victim)["a3"]; got != "x3" {
		t.Fatalf("after restart, follower %d's snapshot gave a3 = %q, want \"x3\"", victim, got)
	}
	if included, _ := c.raftIndexes(victim); included < victimIncluded {
		t.Fatalf("after restart, LastIncludedIndex = %d, want at least %d", included, victimIncluded)
	}
	within(t, 10*time.Second, "write after restart", func() {
		ck.Put("final", "done")
		want["final"] = "done"
	})
	c.waitReplicated(20*time.Second, want)
}

// Nodes restarted from their files keep every committed write: first one
// follower (catching up by AppendEntries from its own log), then the whole
// cluster at once, where the data exists only in the persisted logs.
func TestClusterCrashRestart(t *testing.T) {
	skipShort(t)
	c := newTestCluster(t, 5)
	leader := c.waitLeader(30 * time.Second)
	ck := c.clerk()

	want := map[string]string{}
	write := func(what string, keys ...string) {
		t.Helper()
		within(t, 15*time.Second, what, func() {
			for _, k := range keys {
				ck.Put(k, "v")
				ck.Append(k, "+"+k)
				want[k] = "v+" + k
			}
		})
	}

	// --- 1. One follower crashes and restarts ----------------------------
	write("initial writes", "k0", "k1", "k2", "k3", "k4")
	c.waitReplicated(10*time.Second, want)
	victim := c.follower(leader)
	c.kill(victim)
	write("writes while a follower is down", "k5", "k6", "k7")
	c.restart(victim)
	t.Logf("restarted follower %d", victim)
	c.waitReplicated(20*time.Second, want)

	// --- 2. Every node crashes; the cluster restarts from disk -----------
	for i := range c.servers {
		c.kill(i)
	}
	t.Log("killed all nodes")
	for i := range c.servers {
		c.restart(i)
	}
	leader = c.waitLeader(40 * time.Second)
	t.Logf("leader after full restart: %d", leader)

	// The same clerk: its connections died with the servers, and it must redial.
	within(t, 20*time.Second, "reads after full restart", func() {
		for k, v := range want {
			if got := ck.Get(k); got != v {
				t.Errorf("Get(%s) = %q after restart, want %q", k, got, v)
			}
		}
	})
	write("writes after full restart", "k8", "k9")
	c.waitReplicated(20*time.Second, want)
}

// Every node crashes at once while clients are writing, each leaving part of an
// interrupted write at the end of its WAL. After the restart, every write that
// was acknowledged is still there.
func TestClusterCrashDuringWrites(t *testing.T) {
	skipShort(t)
	for _, batching := range []int{0, 1} {
		t.Run(fmt.Sprintf("batching=%d", batching), func(t *testing.T) {
			c := newTestClusterOpts(t, 5, clusterOpts{batching: batching, maxraftstate: -1})
			leader := c.waitLeader(30 * time.Second)
			const clients = 8
			var acked [clients]atomic.Int64
			var stop atomic.Bool
			for i := range clients {
				go func() {
					ck := c.clerk()
					ck.leader = leader
					for n := 1; !stop.Load(); n++ {
						ck.Put(fmt.Sprintf("c%d-%d", i, n), fmt.Sprint(n))
						// A write acknowledged after the crash began may have
						// gone through once the nodes were back: not counted.
						if !stop.Load() {
							acked[i].Store(int64(n))
						}
					}
				}()
			}
			time.Sleep(2 * time.Second)
			stop.Store(true)
			for i := range c.servers {
				c.kill(i)
			}
			total := int64(0)
			for i := range c.servers {
				path := c.persister(i).walFile()
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				frame := encodeFrame(t, &wal{seq: lastFrameSeq(t, data)}, &walRecord{Entries: makeLogs(1, 5, 1)})
				os.WriteFile(path, append(data, frame[:len(frame)-1-i]...), 0666)
			}
			for i := range c.servers {
				c.restart(i)
			}
			c.waitLeader(40 * time.Second)
			ck := c.clerk()
			within(t, 60*time.Second, "reads after restart", func() {
				for i := range clients {
					for n := int64(1); n <= acked[i].Load(); n++ {
						total++
						if got := ck.Get(fmt.Sprintf("c%d-%d", i, n)); got != fmt.Sprint(n) {
							t.Errorf("acknowledged write c%d-%d reads %q after the crash", i, n, got)
						}
					}
				}
			})
			if total == 0 {
				t.Fatal("no write was acknowledged before the crash")
			}
			t.Logf("%d acknowledged writes survived", total)
		})
	}
}
