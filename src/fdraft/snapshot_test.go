package fdraft

import (
	"fmt"
	"os"
	"testing"
	"time"
)

func writeSnapshotFile(t *testing.T, ps *Persister, file []byte) {
	t.Helper()
	if err := os.WriteFile(ps.snapshotFile, file, 0666); err != nil {
		t.Fatal(err)
	}
}

// Any single flipped bit and any cut is noticed, wherever it is.
func TestSnapshotDamageIsDetected(t *testing.T) {
	data := []byte("the K/V state")
	file := append(snapshotHeader(7, data), data...)
	if got, index, ok, err := decodeSnapshot(file); string(got) != string(data) || index != 7 || !ok || err != nil {
		t.Fatalf("intact file decoded to %q, %d, %v, %v", got, index, ok, err)
	}
	for i := range len(file) * 8 {
		bad := append([]byte(nil), file...)
		bad[i/8] ^= 1 << (i % 8)
		if _, _, _, err := decodeSnapshot(bad); err == nil {
			t.Errorf("flipped bit %d of byte %d not noticed", i%8, i/8)
		}
	}
	// A cut inside the magic leaves nothing to recognise the file by; the K/V
	// server's decoder refuses that (TestKVReadSnapshotRefusesBadData).
	for n := len(snapshotMagic); n < len(file); n++ {
		if _, _, _, err := decodeSnapshot(file[:n]); err == nil {
			t.Errorf("file cut to %d bytes not noticed", n)
		}
	}
	if _, _, _, err := decodeSnapshot(append(file, 0)); err == nil {
		t.Error("extra byte at the end not noticed")
	}
}

func TestReadSnapshotChecksLogPosition(t *testing.T) {
	ps := newTestPersister(t, 0)
	if ps.ReadSnapshot(0) != nil {
		t.Error("a node without a snapshot read one")
	}
	mustPanic(t, "missing snapshot", func() { ps.ReadSnapshot(5) })

	ps.SaveWithSnapshot(persistentState{LastIncludedIndex: 5, LastIncludedTerm: 1}, []byte("kv"))
	for _, lastIncluded := range []int{0, 4, 5} { // newer than the log start: a crash between the two files
		if got := ps.ReadSnapshot(lastIncluded); string(got) != "kv" {
			t.Errorf("ReadSnapshot(%d) = %q", lastIncluded, got)
		}
	}
	mustPanic(t, "snapshot that ends before the log starts", func() { ps.ReadSnapshot(6) })

	writeSnapshotFile(t, ps, nil)
	mustPanic(t, "empty file", func() { ps.ReadSnapshot(0) })

	writeSnapshotFile(t, ps, []byte("from before the header"))
	if got := ps.ReadSnapshot(5); string(got) != "from before the header" {
		t.Errorf("old snapshot file read as %q", got)
	}

	ps.Close()
	writeSnapshotFile(t, ps, nil)
	if ps.ReadSnapshot(5) != nil {
		t.Error("a killed peer read its snapshot")
	}
}

// A leader whose snapshot file went bad while it ran must not send it.
func TestLeaderDoesNotSendDamagedSnapshot(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm = Leader, 1
	rf.nextIndex[1] = 3
	rf.LastIncludedIndex, rf.LastIncludedTerm = 10, 1
	rf.persister.SaveWithSnapshot(rf.persistentState(), []byte("kv"))
	writeSnapshotFile(t, rf.persister, []byte(snapshotMagic+"garbage"))
	mustPanic(t, "sending a damaged snapshot", func() { rf.transferSnapshot(1, 1) })
}

// A node whose snapshot is damaged or gone refuses to start, the others go on
// without it, and a healthy node's snapshot file repairs it.
func TestClusterDamagedSnapshot(t *testing.T) {
	skipShort(t)
	noFsync(t)
	c := newTestClusterOpts(t, 5, clusterOpts{maxraftstate: 4096})
	leader := c.waitLeader(30 * time.Second)
	ck := c.clerk()
	want := map[string]string{}
	write := func(prefix string, n int) {
		within(t, 60*time.Second, "writes", func() {
			for i := range n {
				k := fmt.Sprintf("%s%d", prefix, i)
				ck.Put(k, "x")
				ck.Append(k, fmt.Sprint(i)) // applied twice, it would show
				want[k] = "x" + fmt.Sprint(i)
			}
		})
	}
	write("a", snapshoterAppliedMsgInterval)
	victim := c.follower(leader)
	donor := leader
	for _, i := range []int{victim, donor} {
		waitFor(t, 30*time.Second, "snapshot", func() bool { inc, _ := c.raftIndexes(i); return inc > 0 })
	}
	c.waitReplicated(30*time.Second, want)
	c.kill(victim)

	ps := c.persister(victim)
	lastIncluded := ps.ReadRaftState().LastIncludedIndex
	good, err := os.ReadFile(ps.snapshotFile)
	if err != nil {
		t.Fatal(err)
	}
	refuses := func(what string) {
		t.Helper()
		mustPanic(t, what, func() {
			StartKVServer(c.nodes, victim, c.persister(victim), &Server{id: victim}, c.maxraftstate, 0)
		})
	}
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)/2] ^= 1
	writeSnapshotFile(t, ps, flipped)
	refuses("start with a damaged snapshot")
	writeSnapshotFile(t, ps, good[:len(good)/2])
	refuses("start with a cut snapshot")
	os.Remove(ps.snapshotFile)
	refuses("start without its snapshot")

	// Writes go on until the donor's snapshot covers the victim's.
	write("b", snapshoterAppliedMsgInterval)
	waitFor(t, 30*time.Second, "newer snapshot on the donor", func() bool {
		inc, _ := c.raftIndexes(donor)
		return inc >= lastIncluded
	})
	file, err := os.ReadFile(c.persister(donor).snapshotFile)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFile(t, ps, file)
	c.restart(victim)
	write("c", 20)
	c.waitReplicated(30*time.Second, want)
}
