package fdraft

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/sasha-s/go-deadlock"
)

// Persister stores a peer's Raft state and snapshot in files. ps.mu makes
// every read and write of those files exclusive, so a reader never runs
// concurrently with a write.
type Persister struct {
	mu                     deadlock.Mutex
	id                     int
	raftstate              []byte
	snapshot               []byte
	raftFile, snapshotFile string

	// lastSeq numbers the Raft state currently in raftFile. Raft numbers each
	// state in the order it produced it (under rf.mu), but writes made outside
	// rf.mu can reach ps.mu in any order; a write older than lastSeq is
	// skipped, so older state is never put back over newer state.
	lastSeq uint64

	// closed is set by Close: the peer is dead and writes are dropped.
	closed bool
}

// Close waits for any write in progress and drops all later ones. Called when
// the peer is killed: RPC handlers write outside rf.mu, so a write can still
// be on its way after Kill, and a dead peer must not change its stored state.
func (ps *Persister) Close() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.closed = true
}

func MakePersister(id int) *Persister {
	persister := new(Persister)
	dir, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	persister.id = id
	persister.raftFile = fmt.Sprintf("%s/files/raft_%d", dir, id)
	persister.snapshotFile = fmt.Sprintf("%s/files/snapshot_%d", dir, id)
	return persister
}

func clone(orig []byte) []byte {
	x := make([]byte, len(orig))
	copy(x, orig)
	return x
}

func (ps *Persister) Copy() *Persister {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	np := MakePersister(ps.id)
	np.raftstate = ps.raftstate
	np.snapshot = ps.snapshot
	np.raftFile = ps.raftFile
	np.snapshotFile = ps.snapshotFile
	// A copy is the persister of a restarted process: its Raft numbers writes
	// from 1 again, and it is open even if the old one was closed by Kill.
	np.lastSeq = 0
	np.closed = false
	return np
}

// syncWrites makes every persisted write durable (fsync) before it counts as
// done, which is what Raft's crash-recovery guarantees assume. Turning it off
// keeps writes atomic but lets them sit in the OS page cache, so a power loss
// or kernel crash (not a process crash) can lose acknowledged state. Use the
// same setting for every system being compared: fsync dominates write cost.
//
// Set with the environment variable FDRAFT_SYNC_WRITES (default on; 0, false,
// off or no turn it off). It is read once at startup, before any goroutine
// runs, and never changed afterwards.
var syncWrites = envBool("FDRAFT_SYNC_WRITES", true)

// envBool reads a boolean environment variable. An unrecognised value panics:
// silently guessing could run an experiment with the wrong setting.
func envBool(name string, def bool) bool {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	b, err := parseBool(v)
	if err != nil {
		panic(fmt.Sprintf("%s=%q: %v", name, v, err))
	}
	return b
}

func parseBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "on", "yes":
		return true, nil
	case "0", "false", "off", "no":
		return false, nil
	}
	return false, fmt.Errorf("want one of 1/true/on/yes or 0/false/off/no")
}

// writeFileAtomic replaces path with data by writing a temp file next to it
// and renaming it into place, so a reader or a restarted process sees either
// the old contents or the new, never a partial write. With syncWrites, the
// data and the rename are both on stable storage before it returns. Callers
// hold ps.mu, so only one write uses a temp file at a time.
func writeFileAtomic(path string, data []byte) {
	tmp := path + "-temp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0666)
	if err != nil {
		panic(err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		panic(err)
	}
	// Flush the data before the rename: otherwise the rename can reach the
	// disk first, and a crash leaves path naming an empty or partial file.
	if syncWrites {
		if err := f.Sync(); err != nil {
			f.Close()
			panic(err)
		}
	}
	if err := f.Close(); err != nil {
		panic(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		panic(err)
	}
	// The rename is a change to the directory; flush it too, or a crash can
	// bring back the old file.
	if syncWrites {
		if err := syncDir(filepath.Dir(path)); err != nil {
			panic(err)
		}
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// SaveRaftState makes state, numbered seq, durable. Raft reuses a number for an
// unchanged state, so seq == lastSeq means this exact state is already written
// and nothing touches the disk; a lower seq is older than what is on disk and
// is skipped (Raft state only moves forward, so the newer state covers it).
// Either way, once it returns, state numbered seq or newer is on disk: a call
// that arrives while that write is still in progress waits for it on ps.mu.
func (ps *Persister) SaveRaftState(seq uint64, state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.saveRaftStateLocked(seq, state)
}

func (ps *Persister) saveRaftStateLocked(seq uint64, state []byte) {
	if ps.closed || seq <= ps.lastSeq {
		return
	}
	writeFileAtomic(ps.raftFile, state)
	ps.lastSeq = seq
}

func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	data, err := os.ReadFile(ps.raftFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make([]byte, 0)
		}
		fmt.Print(err)
		panic(err)
	}
	return data
	// return clone(ps.raftstate)
}

func (ps *Persister) RaftStateSize() int64 {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	fileInfo, err := os.Stat(ps.raftFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		panic(err)
	}
	return fileInfo.Size()
}

// SaveStateAndSnapshot writes the K/V snapshot and then the Raft state
// (numbered seq, as in SaveRaftState) under one lock. The two renames are not
// one atomic step, so the order matters for a crash between them:
//   - snapshot first (this order): the new snapshot sits with the old state,
//     whose log still holds the entries the snapshot covers. On restart they
//     are applied again, and the snapshot's client table recognises each as
//     already applied, so the K/V state is unchanged.
//   - state first: the new state, its log already compacted, would sit with
//     the old snapshot, and the entries between the two would be lost.
func (ps *Persister) SaveStateAndSnapshot(seq uint64, state []byte, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed || seq < ps.lastSeq {
		// Older than the state on disk. This cannot happen while callers hold
		// rf.mu (their seq is then the newest), but if it did, writing its
		// snapshot would pair newer state with an older snapshot: write neither.
		return
	}
	writeFileAtomic(ps.snapshotFile, snapshot)
	ps.saveRaftStateLocked(seq, state) // no-op if this exact state is already written
}

func (ps *Persister) ReadSnapshot() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	data, err := os.ReadFile(ps.snapshotFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make([]byte, 0)
		}
		panic(err)
	}
	return data
}

func (ps *Persister) SnapshotSize() int64 {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	fileInfo, err := os.Stat(ps.snapshotFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		panic(err)
	}
	return fileInfo.Size()
}
