package fdraft

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestPersisterEmptyWhenNoFiles(t *testing.T) {
	ps := newTestPersister(t, 0)
	if got := ps.ReadRaftState(); len(got) != 0 {
		t.Errorf("ReadRaftState on fresh persister = %v", got)
	}
	if got := ps.ReadSnapshot(); len(got) != 0 {
		t.Errorf("ReadSnapshot on fresh persister = %v", got)
	}
	if ps.RaftStateSize() != 0 || ps.SnapshotSize() != 0 {
		t.Errorf("sizes = %d/%d, want 0/0", ps.RaftStateSize(), ps.SnapshotSize())
	}
}

func TestPersisterSaveRaftState(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(1, []byte("first"))
	ps.SaveRaftState(2, []byte("second-longer"))
	if got := string(ps.ReadRaftState()); got != "second-longer" {
		t.Fatalf("ReadRaftState = %q", got)
	}
	if ps.RaftStateSize() != int64(len("second-longer")) {
		t.Fatalf("RaftStateSize = %d", ps.RaftStateSize())
	}
	if _, err := os.Stat(ps.raftFile + "-temp"); !os.IsNotExist(err) {
		t.Fatal("temp file left behind")
	}
}

func TestPersisterSaveStateAndSnapshot(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveStateAndSnapshot(1, []byte("raft-state"), []byte("kv-snapshot"))
	if got := string(ps.ReadRaftState()); got != "raft-state" {
		t.Errorf("raft state = %q, want \"raft-state\"", got)
	}
	if got := string(ps.ReadSnapshot()); got != "kv-snapshot" {
		t.Errorf("snapshot = %q, want \"kv-snapshot\"", got)
	}
	if ps.SnapshotSize() != int64(len("kv-snapshot")) {
		t.Errorf("SnapshotSize = %d, want %d", ps.SnapshotSize(), len("kv-snapshot"))
	}
}

func TestPersistersAreIsolatedById(t *testing.T) {
	dir := t.TempDir()
	a := &Persister{id: 0, raftFile: filepath.Join(dir, "raft_0"), snapshotFile: filepath.Join(dir, "snapshot_0")}
	b := &Persister{id: 1, raftFile: filepath.Join(dir, "raft_1"), snapshotFile: filepath.Join(dir, "snapshot_1")}
	a.SaveRaftState(1, []byte("a"))
	b.SaveRaftState(1, []byte("b"))
	if string(a.ReadRaftState()) != "a" || string(b.ReadRaftState()) != "b" {
		t.Fatal("persisters share state")
	}
}

func TestMakePersisterPaths(t *testing.T) {
	ps := MakePersister(3)
	wd, _ := os.Getwd()
	if ps.raftFile != filepath.Join(wd, "files", "raft_3") || ps.snapshotFile != filepath.Join(wd, "files", "snapshot_3") {
		t.Fatalf("paths = %q, %q", ps.raftFile, ps.snapshotFile)
	}
}

func TestPersisterCopyKeepsFiles(t *testing.T) {
	ps := newTestPersister(t, 4)
	ps.SaveRaftState(1, []byte("x"))
	cp := ps.Copy()
	if cp.raftFile != ps.raftFile || string(cp.ReadRaftState()) != "x" {
		t.Fatalf("copy points at %q", cp.raftFile)
	}
}

// A write that reaches the Persister after a newer one is skipped, so older
// state never replaces newer state on disk.
func TestPersisterSkipsStaleWrite(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(2, []byte("newer"))
	ps.SaveRaftState(1, []byte("older"))
	if got := string(ps.ReadRaftState()); got != "newer" {
		t.Fatalf("raft state = %q, want \"newer\"", got)
	}
	ps.SaveRaftState(2, []byte("same-seq"))
	if got := string(ps.ReadRaftState()); got != "newer" {
		t.Fatalf("raft state = %q after a repeated seq, want \"newer\"", got)
	}
}

// SaveStateAndSnapshot shares the numbering, so an older SaveRaftState that
// lands after it cannot undo its raft-state write.
func TestPersisterSnapshotWriteSharesOrdering(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveStateAndSnapshot(5, []byte("state-5"), []byte("snap"))
	ps.SaveRaftState(4, []byte("state-4"))
	if got := string(ps.ReadRaftState()); got != "state-5" {
		t.Fatalf("raft state = %q, want \"state-5\"", got)
	}
	ps.SaveRaftState(6, []byte("state-6"))
	if got := string(ps.ReadRaftState()); got != "state-6" {
		t.Fatalf("raft state = %q, want \"state-6\"", got)
	}
	if got := string(ps.ReadSnapshot()); got != "snap" {
		t.Fatalf("snapshot = %q, want \"snap\"", got)
	}
}

// Many writers arriving in random order leave the highest-numbered state on
// disk, and a concurrent reader only ever sees a complete state.
func TestPersisterConcurrentWritersAndReaders(t *testing.T) {
	ps := newTestPersister(t, 0)
	const writers = 64
	valid := map[string]bool{}
	payload := func(i int) []byte {
		// distinct lengths, so a torn write would not match any valid state
		return []byte(fmt.Sprintf("state-%d-%s", i, string(make([]byte, i*37))))
	}
	for i := 1; i <= writers; i++ {
		valid[string(payload(i))] = true
	}

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	var bad []string
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if got := string(ps.ReadRaftState()); got != "" && !valid[got] {
				bad = append(bad, fmt.Sprintf("%.20q (len %d)", got, len(got)))
			}
			ps.RaftStateSize()
		}
	}()

	order := rand.Perm(writers)
	var wg sync.WaitGroup
	for _, i := range order {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			ps.SaveRaftState(uint64(seq), payload(seq))
		}(i + 1)
	}
	wg.Wait()
	close(stop)
	<-readerDone

	if len(bad) > 0 {
		t.Fatalf("reader saw %d incomplete states, e.g. %s", len(bad), bad[0])
	}
	if got := string(ps.ReadRaftState()); got != string(payload(writers)) {
		t.Fatalf("final state is %.20q, want the highest-numbered one", got)
	}
}

// BenchmarkSaveRaftState measures one persisted write (with syncWrites, the
// fsync of the file and its directory). Run on the evaluation machines with
// go test -bench SaveRaftState -run '^$' ./fdraft/
func BenchmarkSaveRaftState(b *testing.B) {
	dir := b.TempDir()
	ps := &Persister{raftFile: filepath.Join(dir, "raft"), snapshotFile: filepath.Join(dir, "snapshot")}
	state := make([]byte, 64*1024) // roughly a few hundred encoded log entries
	b.SetBytes(int64(len(state)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ps.SaveRaftState(uint64(i+1), state)
	}
}

// After Close, writes are dropped: a killed peer must not change its state.
func TestPersisterCloseDropsLaterWrites(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(1, []byte("before"))
	ps.Close()
	ps.SaveRaftState(2, []byte("after"))
	ps.SaveStateAndSnapshot(3, []byte("after"), []byte("snap"))
	if got := string(ps.ReadRaftState()); got != "before" {
		t.Fatalf("raft state = %q after Close, want \"before\"", got)
	}
	if ps.SnapshotSize() != 0 {
		t.Fatal("snapshot written after Close")
	}
}

// Close waits for a write already in progress instead of racing it.
func TestPersisterCloseWaitsForInFlightWrite(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.mu.Lock() // a write is "in progress"
	closed := make(chan struct{})
	go func() { ps.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a write held the lock")
	case <-time.After(50 * time.Millisecond):
	}
	ps.mu.Unlock()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after the write finished")
	}
}

// The same number again means the state is already written: no rewrite.
func TestSaveRaftStateSameSeqDoesNotRewrite(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(1, []byte("a"))
	before, _ := os.Stat(ps.raftFile)
	ps.SaveRaftState(1, []byte("a"))
	after, _ := os.Stat(ps.raftFile)
	if !os.SameFile(before, after) {
		t.Fatal("same seq rewrote the state file")
	}
}

// A snapshot older than the state on disk writes neither file; one with the
// same number (unchanged state) still writes its snapshot.
func TestSaveStateAndSnapshotOrdering(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(5, []byte("state-5"))
	ps.SaveStateAndSnapshot(4, []byte("state-4"), []byte("old-snap"))
	if got := string(ps.ReadRaftState()); got != "state-5" {
		t.Fatalf("raft state = %q, want \"state-5\"", got)
	}
	if ps.SnapshotSize() != 0 {
		t.Fatal("snapshot older than the state on disk was written")
	}

	before, _ := os.Stat(ps.raftFile)
	ps.SaveStateAndSnapshot(5, []byte("state-5"), []byte("snap"))
	if got := string(ps.ReadSnapshot()); got != "snap" {
		t.Fatalf("snapshot = %q, want \"snap\"", got)
	}
	after, _ := os.Stat(ps.raftFile)
	if !os.SameFile(before, after) {
		t.Fatal("unchanged state was rewritten alongside the snapshot")
	}
}

// failingWrite makes the next atomic write of path fail (a directory sits where
// its temp file goes) and returns a function that removes the obstacle.
func failingWrite(t *testing.T, path string) func() {
	t.Helper()
	if err := os.Mkdir(path+"-temp", 0o755); err != nil {
		t.Fatal(err)
	}
	return func() { os.Remove(path + "-temp") }
}

func mustPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not fail", what)
		}
	}()
	f()
}

// SaveStateAndSnapshot writes the snapshot before the Raft state. A crash
// between the two then leaves the new snapshot with the old state, which
// recovery handles (the snapshot's client table skips the replayed entries).
// The reverse, new state with an old snapshot, would lose the entries the new
// state compacted away. A failed write stands in for the crash here.
func TestSaveStateAndSnapshotWritesSnapshotFirst(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveStateAndSnapshot(1, []byte("state-1"), []byte("snap-1"))

	// Crash while writing the snapshot: neither file may change.
	restore := failingWrite(t, ps.snapshotFile)
	mustPanic(t, "snapshot write", func() { ps.SaveStateAndSnapshot(2, []byte("state-2"), []byte("snap-2")) })
	restore()
	if got := string(ps.ReadRaftState()); got != "state-1" {
		t.Fatalf("raft state = %q after a failed snapshot write, want \"state-1\"", got)
	}

	// Crash while writing the state: only the snapshot is new.
	restore = failingWrite(t, ps.raftFile)
	mustPanic(t, "state write", func() { ps.SaveStateAndSnapshot(2, []byte("state-2"), []byte("snap-2")) })
	restore()
	if st, sn := string(ps.ReadRaftState()), string(ps.ReadSnapshot()); st != "state-1" || sn != "snap-2" {
		t.Fatalf("after a failed state write: state %q, snapshot %q; want \"state-1\", \"snap-2\"", st, sn)
	}

	// Neither failure counted as written: the same seq goes through.
	ps.SaveStateAndSnapshot(2, []byte("state-2"), []byte("snap-2"))
	if st, sn := string(ps.ReadRaftState()), string(ps.ReadSnapshot()); st != "state-2" || sn != "snap-2" {
		t.Fatalf("retry: state %q, snapshot %q", st, sn)
	}
}

func TestParseBool(t *testing.T) {
	for _, v := range []string{"1", "true", "TRUE", " on ", "yes"} {
		if b, err := parseBool(v); err != nil || !b {
			t.Errorf("parseBool(%q) = %v, %v; want true", v, b, err)
		}
	}
	for _, v := range []string{"0", "false", "Off", "no"} {
		if b, err := parseBool(v); err != nil || b {
			t.Errorf("parseBool(%q) = %v, %v; want false", v, b, err)
		}
	}
	if _, err := parseBool("ture"); err == nil {
		t.Error("parseBool accepted a typo")
	}
}

func TestEnvBool(t *testing.T) {
	const name = "FDRAFT_TEST_ENV_BOOL"
	t.Setenv(name, "")
	if !envBool(name, true) {
		t.Error("empty value did not use the default")
	}
	t.Setenv(name, "off")
	if envBool(name, true) {
		t.Error("\"off\" read as true")
	}
	t.Setenv(name, "maybe")
	defer func() {
		if recover() == nil {
			t.Error("unrecognised value did not panic")
		}
	}()
	envBool(name, true)
}

// A Copy stands for the persister of a restarted process, whose Raft numbers
// its writes from 1 again: the copy must accept them.
func TestPersisterCopyAcceptsWritesFromRestartedRaft(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.SaveRaftState(500, []byte("before-restart"))
	ps.Close()
	cp := ps.Copy()
	cp.SaveRaftState(1, []byte("after-restart"))
	if got := string(cp.ReadRaftState()); got != "after-restart" {
		t.Fatalf("raft state = %q, want \"after-restart\"", got)
	}
}

// A read error other than "no such file" is not mistaken for empty state.
func TestPersisterReadErrorPanics(t *testing.T) {
	ps := newTestPersister(t, 0)
	os.Mkdir(ps.raftFile, 0o755) // reading a directory fails
	os.Mkdir(ps.snapshotFile, 0o755)
	mustPanic(t, "ReadRaftState of a directory", func() { ps.ReadRaftState() })
	mustPanic(t, "ReadSnapshot of a directory", func() { ps.ReadSnapshot() })
}
