package fdraft

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// persisterHarness drives a real Persister and a model of what its files must
// hold side by side, and checks them against each other after every step.
//
// Besides the API calls it simulates two kinds of crash:
//   - tornWrite: a write died before its rename, leaving a partial temp file
//     next to the real one. The real file must be unaffected, and the next
//     write must replace the leftover.
//   - reopen: the process restarts. A fresh Persister opens the same files;
//     its in-memory sequence number starts again from zero.
type persisterHarness struct {
	t   testing.TB
	dir string
	ps  *Persister
	log []string // steps so far, printed on failure

	// model
	raft, snap []byte // nil = file absent
	lastSeq    uint64
	closed     bool
}

func newPersisterHarness(t testing.TB) *persisterHarness {
	h := &persisterHarness{t: t, dir: t.TempDir()}
	h.ps = h.open()
	return h
}

func (h *persisterHarness) open() *Persister {
	return &Persister{raftFile: filepath.Join(h.dir, "raft"), snapshotFile: filepath.Join(h.dir, "snapshot")}
}

func (h *persisterHarness) step(format string, args ...any) {
	h.log = append(h.log, fmt.Sprintf(format, args...))
}

func (h *persisterHarness) saveRaftState(seq uint64, state []byte) {
	h.step("SaveRaftState(%d, %q)", seq, state)
	h.ps.SaveRaftState(seq, state)
	if !h.closed && seq > h.lastSeq {
		h.raft, h.lastSeq = state, seq
	}
	h.check()
}

func (h *persisterHarness) saveStateAndSnapshot(seq uint64, state, snap []byte) {
	h.step("SaveStateAndSnapshot(%d, %q, %q)", seq, state, snap)
	h.ps.SaveStateAndSnapshot(seq, state, snap)
	if !h.closed && seq >= h.lastSeq {
		if seq > h.lastSeq {
			h.raft, h.lastSeq = state, seq
		}
		h.snap = snap
	}
	h.check()
}

func (h *persisterHarness) close() {
	h.step("Close()")
	h.ps.Close()
	h.closed = true
	h.check()
}

func (h *persisterHarness) tornWrite(snapshotFile bool, junk []byte) {
	path := h.ps.raftFile
	if snapshotFile {
		path = h.ps.snapshotFile
	}
	h.step("torn write of %s: %q", filepath.Base(path), junk)
	if err := os.WriteFile(path+"-temp", junk, 0666); err != nil {
		h.t.Fatal(err)
	}
	h.check()
}

func (h *persisterHarness) reopen() {
	h.step("crash and reopen")
	h.ps = h.open()
	h.lastSeq, h.closed = 0, false
	h.check()
}

func (h *persisterHarness) check() {
	h.t.Helper()
	fail := func(format string, args ...any) {
		h.t.Helper()
		h.t.Fatalf("%s\nsteps:\n  %s", fmt.Sprintf(format, args...), joinLines(h.log))
	}
	if got := h.ps.ReadRaftState(); !bytes.Equal(got, h.raft) {
		fail("ReadRaftState = %q, want %q", got, h.raft)
	}
	if got := h.ps.ReadSnapshot(); !bytes.Equal(got, h.snap) {
		fail("ReadSnapshot = %q, want %q", got, h.snap)
	}
	if got := h.ps.RaftStateSize(); got != int64(len(h.raft)) {
		fail("RaftStateSize = %d, want %d", got, len(h.raft))
	}
	if got := h.ps.SnapshotSize(); got != int64(len(h.snap)) {
		fail("SnapshotSize = %d, want %d", got, len(h.snap))
	}
}

func joinLines(lines []string) string {
	var b bytes.Buffer
	for i, l := range lines {
		if i > 0 {
			b.WriteString("\n  ")
		}
		b.WriteString(l)
	}
	return b.String()
}

// run interprets ops as a step program, so random tests and the fuzzer share
// one decoder. Sequence numbers are drawn near lastSeq, so stale, repeated and
// newer writes all occur often.
func (h *persisterHarness) run(ops []byte) {
	next := func() byte {
		if len(ops) == 0 {
			return 0
		}
		b := ops[0]
		ops = ops[1:]
		return b
	}
	seq := func() uint64 {
		d := int64(next()%6) - 2 // -2 .. +3
		if s := int64(h.lastSeq) + d; s > 0 {
			return uint64(s)
		}
		return 0
	}
	payload := func(tag string) []byte {
		return []byte(fmt.Sprintf("%s-%d-%s", tag, next(), bytes.Repeat([]byte{'x'}, int(next()%32))))
	}
	for i := 0; len(ops) > 0; i++ {
		switch next() % 10 {
		case 0, 1, 2, 3:
			h.saveRaftState(seq(), payload("state"))
		case 4, 5:
			h.saveStateAndSnapshot(seq(), payload("state"), payload("snap"))
		case 6:
			h.tornWrite(next()%2 == 1, payload("junk")[:int(next())%8])
		case 7:
			h.reopen()
		case 8:
			if next()%4 == 0 { // rarer: everything after it is a no-op until reopen
				h.close()
			}
		case 9:
			h.check()
		}
	}
}

// TestPersisterModel runs many random step programs against the model.
func TestPersisterModel(t *testing.T) {
	seed := rand.Int63()
	r := rand.New(rand.NewSource(seed))
	for i := range 200 {
		ops := make([]byte, 30+r.Intn(60))
		r.Read(ops)
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			defer func() {
				if t.Failed() {
					t.Logf("seed %d, program %d: %v", seed, i, ops)
				}
			}()
			newPersisterHarness(t).run(ops)
		})
	}
}

// FuzzPersister explores step programs beyond the random test:
//
//	go test -run '^$' -fuzz FuzzPersister -fuzztime 60s ./fdraft/
func FuzzPersister(f *testing.F) {
	f.Add([]byte{0, 3, 1, 1, 0, 3, 2, 2})          // newer, then older SaveRaftState
	f.Add([]byte{4, 3, 1, 1, 2, 3, 0, 2, 1, 1})    // snapshot, then stale state write
	f.Add([]byte{0, 3, 1, 1, 6, 0, 1, 1, 7, 7, 9}) // torn raft write, crash, reopen
	f.Add([]byte{0, 3, 1, 1, 8, 0, 0, 3, 2, 2, 7}) // close drops writes, reopen allows them
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 512 {
			return
		}
		newPersisterHarness(t).run(ops)
	})
}

// A crash during a write leaves only the temp file behind: the last complete
// state is what a restarted peer reads, and the next write cleans up.
func TestPersisterTornWriteAndRestart(t *testing.T) {
	h := newPersisterHarness(t)
	h.saveStateAndSnapshot(1, []byte("state-1"), []byte("snap-1"))
	h.tornWrite(false, []byte("sta"))
	h.tornWrite(true, []byte("sn"))
	h.reopen()
	h.saveRaftState(1, []byte("state-1-again")) // seq restarts from zero after a restart
	h.saveStateAndSnapshot(2, []byte("state-2"), []byte("snap-2"))
	for _, p := range []string{h.ps.raftFile, h.ps.snapshotFile} {
		if _, err := os.Stat(p + "-temp"); !os.IsNotExist(err) {
			t.Fatalf("%s-temp left behind after a successful write", filepath.Base(p))
		}
	}
}

// A closed persister still serves reads: Kill closes it while the peer may
// still be reading its state.
func TestPersisterReadsAfterClose(t *testing.T) {
	h := newPersisterHarness(t)
	h.saveStateAndSnapshot(1, []byte("state"), []byte("snap"))
	h.close()
	h.saveRaftState(2, []byte("dropped"))
	h.check()
}
