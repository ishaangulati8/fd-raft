package fdraft

import (
	"os"
	"path/filepath"
	"testing"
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
	ps.SaveRaftState([]byte("first"))
	ps.SaveRaftState([]byte("second-longer"))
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
	ps.SaveStateAndSnapshot([]byte("raft-state"), []byte("kv-snapshot"))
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
	a.SaveRaftState([]byte("a"))
	b.SaveRaftState([]byte("b"))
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
	ps.SaveRaftState([]byte("x"))
	cp := ps.Copy()
	if cp.raftFile != ps.raftFile || string(cp.ReadRaftState()) != "x" {
		t.Fatalf("copy points at %q", cp.raftFile)
	}
}
