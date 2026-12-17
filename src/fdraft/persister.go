package fdraft

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sasha-s/go-deadlock"
)

// Persister stores a peer's Raft state in a write-ahead log and its K/V snapshot
// in a separate file.
//
// Saving has two steps. Enqueue records what changed, in memory; Raft calls it
// under rf.mu, so changes are queued in the order they were made. Flush makes
// them durable, and may be called without rf.mu: whoever gets the disk first
// writes everything queued by then with a single fsync, and the callers that
// were waiting behind it find their own change already written.
type Persister struct {
	mu                     deadlock.Mutex // held during disk access; may be taken under rf.mu, never the reverse
	id                     int
	raftFile, snapshotFile string // the WAL is raftFile+".wal"; raftFile itself is the format used before it
	log                    *wal   // nil until the first write, which always starts a new file
	durable                uint64 // last change written

	// closed is set by Close: the peer is dead and writes are dropped.
	closed bool
	// failed is the error of a write that did not complete. What reached the
	// disk is then unknown, and an fsync that is retried can report success for
	// data the kernel has already thrown away, so no write is tried after it.
	failed error

	queueMu deadlock.Mutex // guards the fields below; only held briefly
	queue   []queuedWrite
	queued  uint64 // number of the last change queued
	// What the disk will hold once the queue is written, to tell what changed.
	// For the log, terms suffices: entries with the same index and term are the
	// same entry and follow the same ones (Raft's Log Matching property).
	last *queuedState
}

type queuedWrite struct {
	rec         *walRecord
	newFile     bool // rec is the complete state: start a new file with it
	snapshot    []byte
	hasSnapshot bool
}

type queuedState struct {
	hard                                hardState
	lastIncludedIndex, lastIncludedTerm int
	terms                               []int // terms[i] is the term of entry lastIncludedIndex+1+i
}

// Close waits for any write in progress and drops all later ones. Called when
// the peer is killed: RPC handlers write outside rf.mu, so a write can still
// be on its way after Kill, and a dead peer must not change its stored state.
func (ps *Persister) Close() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.closed = true
	if ps.log != nil {
		ps.log.close()
		ps.log = nil
	}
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

// Copy returns the persister of a restarted process: it opens the same files
// afresh, and is open even if ps was closed by Kill.
func (ps *Persister) Copy() *Persister {
	return &Persister{id: ps.id, raftFile: ps.raftFile, snapshotFile: ps.snapshotFile}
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

// writeFileAtomic replaces path with the chunks, in order, by writing a temp file next to it
// and renaming it into place, so a reader or a restarted process sees either
// the old contents or the new, never a partial write. With syncWrites, the
// data and the rename are both on stable storage before it returns. Callers
// hold ps.mu, so only one write uses a temp file at a time.
func writeFileAtomic(path string, chunks ...[]byte) error {
	tmp := path + "-temp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0666)
	if err != nil {
		return err
	}
	for _, data := range chunks {
		if _, err := f.Write(data); err != nil {
			f.Close()
			return err
		}
	}
	// Flush the data before the rename: otherwise the rename can reach the
	// disk first, and a crash leaves path naming an empty or partial file.
	if syncWrites {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	// The rename is a change to the directory; flush it too, or a crash can
	// bring back the old file.
	if syncWrites {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (ps *Persister) walFile() string { return ps.raftFile + ".wal" }

// Enqueue queues what changed in st since the last call and returns the change's
// number for Flush. If nothing changed, that is the number of the last change,
// so flushing it waits for a write in progress but causes none. It does not
// touch the disk, and keeps no reference to st. Calls must be made in the order
// the states were produced, which holding rf.mu ensures.
func (ps *Persister) Enqueue(st persistentState) uint64 {
	return ps.enqueue(st, nil, false)
}

func (ps *Persister) enqueue(st persistentState, snapshot []byte, hasSnapshot bool) uint64 {
	ps.queueMu.Lock()
	defer ps.queueMu.Unlock()

	// A snapshot moves the start of the log, which a file cannot change.
	last := ps.last
	newFile := hasSnapshot || last == nil ||
		last.lastIncludedIndex != st.LastIncludedIndex || last.lastIncludedTerm != st.LastIncludedTerm
	if newFile {
		last = &queuedState{lastIncludedIndex: st.LastIncludedIndex, lastIncludedTerm: st.LastIncludedTerm}
		ps.last = last
	}
	n := min(len(last.terms), len(st.Logs)) // entries that are unchanged
	for n > 0 && last.terms[n-1] != st.Logs[n-1].Term {
		n--
	}
	if !newFile && n == len(last.terms) && n == len(st.Logs) && last.hard.equal(st.Hard) {
		return ps.queued
	}

	hard := st.Hard
	hard.CommitQuorum = slices.Clone(hard.CommitQuorum)
	last.hard = hard
	last.terms = last.terms[:n]
	for _, e := range st.Logs[n:] {
		last.terms = append(last.terms, e.Term)
	}
	ps.queue = append(ps.queue, queuedWrite{
		rec: &walRecord{
			Hard: hard, LastIncludedIndex: st.LastIncludedIndex, LastIncludedTerm: st.LastIncludedTerm,
			Keep:    st.LastIncludedIndex + n,
			Entries: slices.Clone(st.Logs[n:]), // Raft overwrites the array in place after a conflict
		},
		newFile: newFile, snapshot: snapshot, hasSnapshot: hasSnapshot,
	})
	ps.queued++
	return ps.queued
}

// Flush returns once change seq and all before it are durable, and reports
// whether they are: false means that the peer was killed before they were
// written. A failed write panics, stopping the node, since it can no longer
// keep the promises it makes to its peers.
func (ps *Persister) Flush(seq uint64) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.durable >= seq {
		return true // written together with another change
	}
	if ps.closed {
		return false
	}
	if ps.failed == nil {
		ps.queueMu.Lock()
		writes, last := ps.queue, ps.queued
		ps.queue = nil
		ps.queueMu.Unlock()
		if ps.failed = ps.write(writes); ps.failed == nil {
			ps.durable = last
		}
	}
	if ps.failed != nil {
		panic(fmt.Sprintf("node %d cannot save its state: %v", ps.id, ps.failed))
	}
	return true
}

// Save queues st and makes it durable; see Flush for the result.
func (ps *Persister) Save(st persistentState) bool {
	return ps.Flush(ps.Enqueue(st))
}

// SaveWithSnapshot makes the K/V snapshot and the Raft state that goes with it
// durable. The two files are not replaced in one atomic step, so the order
// matters for a crash between them:
//   - snapshot first (this order): the new snapshot sits with the old state,
//     whose log still holds the entries the snapshot covers. On restart they
//     are applied again, and the snapshot's client table recognises each as
//     already applied, so the K/V state is unchanged.
//   - state first: the new state, its log already compacted, would sit with
//     the old snapshot, and the entries between the two would be lost.
func (ps *Persister) SaveWithSnapshot(st persistentState, snapshot []byte) bool {
	return ps.Flush(ps.enqueue(st, snapshot, true))
}

// write makes the queued writes durable, in order. Called with ps.mu held.
func (ps *Persister) write(writes []queuedWrite) error {
	// A new file starts with the complete state, so only the last one matters
	// and nothing queued before it needs writing, apart from the snapshot.
	start := -1
	var snapshot *queuedWrite
	for i := range writes {
		if writes[i].newFile {
			start = i
		}
		if writes[i].hasSnapshot {
			snapshot = &writes[i]
		}
	}
	if snapshot != nil {
		header := snapshotHeader(snapshot.rec.LastIncludedIndex, snapshot.snapshot)
		if err := writeFileAtomic(ps.snapshotFile, header, snapshot.snapshot); err != nil {
			return err
		}
	}
	if start >= 0 {
		log, err := createWAL(ps.walFile(), writes[start].rec)
		if err != nil {
			return err
		}
		if ps.log != nil {
			ps.log.close()
		}
		ps.log = log
		// The WAL now replaces a state file in the old format. Rename it, so
		// that it cannot be mistaken for current state later.
		if err := os.Rename(ps.raftFile, ps.raftFile+".old"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	recs := make([]*walRecord, 0, len(writes))
	for _, w := range writes[start+1:] {
		recs = append(recs, w.rec)
	}
	if len(recs) == 0 {
		return nil
	}
	return ps.log.append(recs...)
}

// ReadRaftState returns the state on disk, or nil if none was ever saved. It
// panics if the file is corrupt: a node that carried on with less than it had
// acknowledged could vote for a leader that lacks a committed entry. For the
// same reason, deleting the file of such a node is not a safe way to repair it.
func (ps *Persister) ReadRaftState() *persistentState {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	data, err := os.ReadFile(ps.walFile())
	if err == nil {
		st, dropped, err := replayWAL(data)
		if err != nil {
			panic(fmt.Sprintf("node %d cannot recover from %s: %v", ps.id, ps.walFile(), err))
		}
		if dropped > 0 {
			fmt.Printf("%d ignored %d bytes of an interrupted write at the end of %s\n", ps.id, dropped, ps.walFile())
		}
		return st
	}
	if !errors.Is(err, os.ErrNotExist) {
		panic(err)
	}
	// No WAL yet: a file in the old format is converted by the first write.
	data, err = os.ReadFile(ps.raftFile)
	if errors.Is(err, os.ErrNotExist) || err == nil && len(data) == 0 {
		return nil
	}
	if err != nil {
		panic(err)
	}
	st, err := decodeLegacyState(data)
	if err != nil {
		panic(fmt.Sprintf("node %d cannot read its old state file %s: %v", ps.id, ps.raftFile, err))
	}
	return st
}

// RaftStateSize returns the size of the WAL. It grows with every change until a
// snapshot starts a new file.
func (ps *Persister) RaftStateSize() int64 {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.log != nil {
		return ps.log.size
	}
	fileInfo, err := os.Stat(ps.walFile())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		panic(err)
	}
	return fileInfo.Size()
}

// ReadSnapshot returns the K/V snapshot that goes with a log starting after
// index lastIncluded: nil if there is none and none is needed (lastIncluded is
// 0), or if the peer was killed.
//
// It panics if the snapshot is damaged, missing, or ends before lastIncluded.
// The log no longer has the entries it covers, so a node that carried on would
// serve a K/V state with writes missing, or send it to its peers. A snapshot
// that ends after lastIncluded is fine: a crash in SaveWithSnapshot leaves one,
// and entries applied a second time are recognised as duplicates. So is one
// copied from another node, which makes that a safe repair as long as the WAL
// is kept; the check here refuses a copy that is too old.
func (ps *Persister) ReadSnapshot(lastIncluded int) []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed {
		return nil
	}
	file, err := os.ReadFile(ps.snapshotFile)
	if errors.Is(err, os.ErrNotExist) && lastIncluded == 0 {
		return nil
	}
	var data []byte
	if err == nil {
		var index int
		var hasIndex bool
		data, index, hasIndex, err = decodeSnapshot(file)
		if err == nil && hasIndex && index < lastIncluded {
			err = fmt.Errorf("it ends at log index %d, but the log starts after %d", index, lastIncluded)
		}
	}
	if err != nil {
		panic(fmt.Sprintf("node %d cannot use its snapshot %s: %v. To repair it, replace only this file with the snapshot "+
			"of a healthy node that covers at least log index %d; keep %s", ps.id, ps.snapshotFile, err, lastIncluded, ps.walFile()))
	}
	return data
}

// SnapshotSize returns the size of the snapshot file, header included.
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
