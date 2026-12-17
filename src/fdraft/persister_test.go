package fdraft

import (
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestPersisterEmptyWhenNoFiles(t *testing.T) {
	ps := newTestPersister(t, 0)
	if got := ps.ReadRaftState(); got != nil {
		t.Errorf("ReadRaftState on fresh persister = %v", got)
	}
	if got := ps.ReadSnapshot(0); len(got) != 0 {
		t.Errorf("ReadSnapshot on fresh persister = %v", got)
	}
	if ps.RaftStateSize() != 0 || ps.SnapshotSize() != 0 {
		t.Errorf("sizes = %d/%d, want 0/0", ps.RaftStateSize(), ps.SnapshotSize())
	}
}

// stateWith returns a state of the given term with a log of n entries.
func stateWith(term, n int) persistentState {
	return persistentState{Hard: hardState{Term: term, VotedFor: NULL_VALUE}, Logs: makeLogs(1, n, 1)}
}

// A save appends only what changed: its size does not depend on the log's.
func TestPersisterSaveAppendsOnlyTheChange(t *testing.T) {
	ps := newTestPersister(t, 0)
	grew := func(st persistentState) int64 {
		before := ps.RaftStateSize()
		ps.Save(st)
		return ps.RaftStateSize() - before
	}
	if first := grew(stateWith(1, 2000)); first < 2000 {
		t.Fatalf("first save wrote %d bytes, want the whole log", first)
	}
	if n := grew(stateWith(1, 2001)); n == 0 || n > 200 {
		t.Fatalf("saving one more entry wrote %d bytes", n)
	}
	if n := grew(stateWith(2, 2001)); n == 0 || n > 200 {
		t.Fatalf("saving a new term wrote %d bytes", n)
	}
	if n := grew(stateWith(2, 2001)); n != 0 {
		t.Fatalf("saving an unchanged state wrote %d bytes", n)
	}
	fi, err := os.Stat(ps.walFile())
	if err != nil || fi.Size() != ps.RaftStateSize() {
		t.Fatalf("file holds %v bytes (%v), RaftStateSize says %d", fi.Size(), err, ps.RaftStateSize())
	}
	want := stateWith(2, 2001)
	if got := ps.ReadRaftState(); !sameState(got, &want) {
		t.Fatal("recovered state differs")
	}
}

// A snapshot starts a new, smaller file that holds only the remaining log.
func TestPersisterSnapshotStartsNewFile(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.Save(stateWith(1, 1000))
	before := ps.RaftStateSize()
	st := persistentState{Hard: hardState{Term: 1}, LastIncludedIndex: 998, LastIncludedTerm: 1, Logs: makeLogs(999, 1000, 1)}
	ps.SaveWithSnapshot(st, []byte("kv-snapshot"))
	if after := ps.RaftStateSize(); after*4 > before {
		t.Fatalf("WAL is %d bytes after the snapshot, was %d", after, before)
	}
	st.Logs = makeLogs(999, 1001, 1)
	ps.Save(st)
	if got := ps.ReadRaftState(); !sameState(got, &st) {
		t.Fatalf("recovered %+v, want %+v", got, st)
	}
	if got := string(ps.ReadSnapshot(998)); got != "kv-snapshot" || ps.SnapshotSize() != int64(snapshotHeaderLen+len(got)) {
		t.Errorf("snapshot = %q, size %d", got, ps.SnapshotSize())
	}
}

func TestPersistersAreIsolatedById(t *testing.T) {
	dir := t.TempDir()
	a := &Persister{id: 0, raftFile: filepath.Join(dir, "raft_0"), snapshotFile: filepath.Join(dir, "snapshot_0")}
	b := &Persister{id: 1, raftFile: filepath.Join(dir, "raft_1"), snapshotFile: filepath.Join(dir, "snapshot_1")}
	a.Save(stateWith(1, 0))
	b.Save(stateWith(2, 0))
	if a.ReadRaftState().Hard.Term != 1 || b.ReadRaftState().Hard.Term != 2 {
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

// Changes flushed in any order, concurrently, are written in the order they
// were queued; each Flush returns only once its own change is on disk.
func TestPersisterConcurrentFlushes(t *testing.T) {
	ps := newTestPersister(t, 0)
	const n = 64
	seqs := make([]uint64, n)
	for i := range seqs {
		seqs[i] = ps.Enqueue(stateWith(1, i+1))
	}
	var wg sync.WaitGroup
	for _, i := range rand.Perm(n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !ps.Flush(seqs[i]) {
				t.Error("write dropped")
			}
			if got := len(ps.ReadRaftState().Logs); got < i+1 {
				t.Errorf("Flush returned with %d entries on disk, want at least %d", got, i+1)
			}
		}()
	}
	wg.Wait()
	want := stateWith(1, n)
	if got := ps.ReadRaftState(); !sameState(got, &want) {
		t.Fatalf("recovered %+v", got)
	}
}

// Whatever queues up behind a write goes to disk as one frame, with one fsync.
func TestPersisterGroupsQueuedWrites(t *testing.T) {
	ps := newTestPersister(t, 0)
	ps.Save(stateWith(1, 1))
	frames := func() int {
		data, err := os.ReadFile(ps.walFile())
		if err != nil {
			t.Fatal(err)
		}
		return len(frameOffsets(t, data)) - 1
	}
	before := frames()
	ps.mu.Lock() // a write is in progress
	var wg sync.WaitGroup
	for i := 2; i <= 20; i++ {
		seq := ps.Enqueue(stateWith(1, i))
		wg.Add(1)
		go func() { defer wg.Done(); ps.Flush(seq) }()
	}
	ps.mu.Unlock()
	wg.Wait()
	if got := frames() - before; got != 1 {
		t.Fatalf("19 queued changes took %d writes, want 1", got)
	}
	if got := len(ps.ReadRaftState().Logs); got != 20 {
		t.Fatalf("recovered %d entries, want 20", got)
	}
}

// Raft truncates and refills its log array in place, so a queued change must
// not refer to it.
func TestPersisterQueuedChangeIsACopy(t *testing.T) {
	ps := newTestPersister(t, 0)
	st := stateWith(1, 3)
	st.Hard.CommitQuorum = []int{1}
	seq := ps.Enqueue(st)
	st.Logs[2].Command = "overwritten"
	st.Hard.CommitQuorum[0] = 4
	ps.Flush(seq)
	got := ps.ReadRaftState()
	if got.Logs[2].Command != 3 || got.Hard.CommitQuorum[0] != 1 {
		t.Fatalf("recovered %+v", got)
	}
}

// BenchmarkSaveEntry measures saving one new entry behind a long log (with
// syncWrites, one fsync). Run on the evaluation machines with
// go test -bench SaveEntry -run '^$' ./fdraft/
func BenchmarkSaveEntry(b *testing.B) {
	ps := newTestPersister(b, 0)
	st := stateWith(1, 1000)
	ps.Save(st)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st.Logs = append(st.Logs, Log{Term: 1, Index: len(st.Logs) + 1, Command: i, Type: CLIENT_OPERATION})
		ps.Save(st)
	}
}

// After Close, writes are dropped, including those already queued: a killed
// peer must not change its state. Flush says so.
func TestPersisterCloseDropsLaterWrites(t *testing.T) {
	ps := newTestPersister(t, 0)
	first := ps.Enqueue(stateWith(1, 0))
	ps.Flush(first)
	queued := ps.Enqueue(stateWith(2, 0))
	ps.Close()
	if ps.Flush(queued) || ps.Save(stateWith(3, 0)) || ps.SaveWithSnapshot(stateWith(4, 0), []byte("snap")) {
		t.Fatal("a write after Close was reported as saved")
	}
	if !ps.Flush(first) {
		t.Fatal("a write from before Close was reported as dropped")
	}
	if got := ps.ReadRaftState().Hard.Term; got != 1 {
		t.Fatalf("term = %d after Close, want 1", got)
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

// SaveWithSnapshot writes the snapshot before the Raft state. A crash between
// the two then leaves the new snapshot with the old state, which recovery
// handles (the snapshot's client table skips the replayed entries). The
// reverse, new state with an old snapshot, would lose the entries the new state
// compacted away. A failed write stands in for the crash here; after one, the
// persister must refuse to go on.
func TestSaveWithSnapshotWritesSnapshotFirst(t *testing.T) {
	for _, tc := range []struct {
		name     string
		obstacle func(*Persister) string
		wantSnap string
	}{
		{"snapshot write fails", func(ps *Persister) string { return ps.snapshotFile }, "snap-1"},
		{"state write fails", func(ps *Persister) string { return ps.walFile() }, "snap-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps := newTestPersister(t, 0)
			ps.SaveWithSnapshot(stateWith(1, 0), []byte("snap-1"))
			restore := failingWrite(t, tc.obstacle(ps))
			mustPanic(t, "save", func() { ps.SaveWithSnapshot(stateWith(2, 0), []byte("snap-2")) })
			restore()
			mustPanic(t, "save after a failed one", func() { ps.Save(stateWith(3, 0)) })
			cp := ps.Copy()
			if st, sn := cp.ReadRaftState().Hard.Term, string(cp.ReadSnapshot(0)); st != 1 || sn != tc.wantSnap {
				t.Fatalf("recovered term %d with %q, want term 1 with %q", st, sn, tc.wantSnap)
			}
		})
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

// A Copy stands for the persister of a restarted process: it reads what the old
// one wrote, and accepts writes although the old one was closed.
func TestPersisterCopyAcceptsWritesFromRestartedRaft(t *testing.T) {
	ps := newTestPersister(t, 4)
	ps.Save(stateWith(5, 3))
	ps.Close()
	cp := ps.Copy()
	st := *cp.ReadRaftState()
	if st.Hard.Term != 5 || len(st.Logs) != 3 {
		t.Fatalf("copy read %+v", st)
	}
	st.Hard.Term = 6
	if !cp.Save(st) || cp.ReadRaftState().Hard.Term != 6 {
		t.Fatal("copy did not save")
	}
}

// A read error other than "no such file" is not mistaken for empty state, and
// neither is a damaged file.
func TestPersisterReadErrorPanics(t *testing.T) {
	for name, path := range map[string]func(*Persister) string{
		"WAL": (*Persister).walFile, "old state file": func(ps *Persister) string { return ps.raftFile },
	} {
		ps := newTestPersister(t, 0)
		os.Mkdir(path(ps), 0o755) // reading a directory fails
		mustPanic(t, "reading a directory as the "+name, func() { ps.ReadRaftState() })
	}
	ps := newTestPersister(t, 0)
	os.Mkdir(ps.snapshotFile, 0o755)
	mustPanic(t, "ReadSnapshot of a directory", func() { ps.ReadSnapshot(0) })
	os.WriteFile(ps.walFile(), nil, 0666)
	mustPanic(t, "reading an empty WAL", func() { ps.ReadRaftState() })
}

// lastQueued returns the number of the last change queued.
func (ps *Persister) lastQueued() uint64 {
	ps.queueMu.Lock()
	defer ps.queueMu.Unlock()
	return ps.queued
}
