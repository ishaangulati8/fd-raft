package fdraft

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"testing"
)

// persisterHarness drives a real Persister and a model of what it must recover
// side by side. The steps are the changes Raft makes to its state (new terms,
// appends, conflicts, snapshots), each queued and later flushed, and crashes:
//   - crash loses whatever was queued but not flushed;
//   - a torn crash also leaves part of one more write at the end of the file.
//
// After every crash a fresh Persister opens the same files and must recover
// exactly the last flushed state and snapshot.
type persisterHarness struct {
	t   testing.TB
	ps  *Persister
	log []string // steps so far, printed on failure

	cur           persistentState // Raft's state in memory
	disk          *persistentState
	snap          []byte
	lastQueued    uint64
	nextCommand   int
	sawTornWrites int
}

func newPersisterHarness(t testing.TB) *persisterHarness {
	h := &persisterHarness{t: t, ps: newTestPersister(t, 0)}
	h.cur.Hard.VotedFor = NULL_VALUE
	return h
}

func (h *persisterHarness) step(format string, args ...any) {
	h.log = append(h.log, fmt.Sprintf(format, args...))
}

func (h *persisterHarness) last() int { return h.cur.LastIncludedIndex + len(h.cur.Logs) }

func (h *persisterHarness) append(n int) {
	h.step("append %d", n)
	for range n {
		h.nextCommand++
		h.cur.Logs = append(h.cur.Logs, Log{Term: h.cur.Hard.Term, Index: h.last() + 1, Command: h.nextCommand, Type: CLIENT_OPERATION})
	}
}

// conflict replaces the log from a point on, as a new leader's entries do. It
// writes into the same array, like AppendEntries.
func (h *persisterHarness) conflict(drop, n int) {
	drop = min(drop, len(h.cur.Logs))
	h.step("new term, replace last %d", drop)
	h.cur.Hard.Term++
	h.cur.Hard.VotedFor = NULL_VALUE
	h.cur.Logs = h.cur.Logs[:len(h.cur.Logs)-drop]
	h.append(n)
}

func (h *persisterHarness) enqueue() {
	h.step("enqueue")
	h.lastQueued = h.ps.Enqueue(h.cur)
}

func (h *persisterHarness) saved() {
	c := h.cur
	c.Logs = slices.Clone(c.Logs)
	c.Hard.CommitQuorum = slices.Clone(c.Hard.CommitQuorum)
	h.disk = &c
}

func (h *persisterHarness) save() {
	h.enqueue()
	h.step("flush")
	if !h.ps.Flush(h.lastQueued) {
		h.fail("Flush(%d) reported a dropped write", h.lastQueued)
	}
	h.saved()
}

func (h *persisterHarness) snapshot(through int) {
	if len(h.cur.Logs) == 0 {
		return
	}
	n := 1 + through%len(h.cur.Logs)
	h.step("snapshot of %d entries", n)
	e := h.cur.Logs[n-1]
	h.cur.LastIncludedIndex, h.cur.LastIncludedTerm = e.Index, e.Term
	h.cur.Logs = h.cur.Logs[n:]
	h.snap = fmt.Appendf(nil, "snapshot through %d", e.Index)
	if !h.ps.SaveWithSnapshot(h.cur, h.snap) {
		h.fail("snapshot dropped")
	}
	h.saved()
}

func (h *persisterHarness) crash(torn int) {
	h.step("crash, torn=%d", torn)
	appending := h.ps.log != nil // else this process would start a new file
	h.ps.Close()
	if torn > 0 && appending {
		// Cut a real frame short: what a write that was under way leaves.
		data, err := os.ReadFile(h.ps.walFile())
		if err != nil {
			h.t.Fatal(err)
		}
		w := &wal{seq: lastFrameSeq(h.t, data)}
		frame := encodeFrame(h.t, w, &walRecord{Hard: hardState{Term: 999}, Keep: 0})
		os.WriteFile(h.ps.walFile(), append(data, frame[:torn%len(frame)]...), 0666)
		h.sawTornWrites++
	}
	h.ps = h.ps.Copy()
	h.check()
	if h.disk != nil {
		h.cur = *h.ps.ReadRaftState()
	} else {
		h.cur = persistentState{Hard: hardState{VotedFor: NULL_VALUE}}
	}
}

func (h *persisterHarness) fail(format string, args ...any) {
	h.t.Helper()
	h.t.Fatalf("%s\nsteps:\n%s", fmt.Sprintf(format, args...), joinLines(h.log))
}

func (h *persisterHarness) check() {
	h.t.Helper()
	got := h.ps.ReadRaftState()
	if (got == nil) != (h.disk == nil) || got != nil && !sameState(got, h.disk) {
		h.fail("recovered %+v, want %+v", got, h.disk)
	}
	lastIncluded := 0
	if h.disk != nil {
		lastIncluded = h.disk.LastIncludedIndex
	}
	if got := h.ps.ReadSnapshot(lastIncluded); !bytes.Equal(got, h.snap) {
		h.fail("snapshot %q, want %q", got, h.snap)
	}
}

func sameState(a, b *persistentState) bool {
	return a.Hard.equal(b.Hard) && a.LastIncludedIndex == b.LastIncludedIndex && a.LastIncludedTerm == b.LastIncludedTerm &&
		len(a.Logs) == len(b.Logs) && (len(a.Logs) == 0 || reflect.DeepEqual(a.Logs, b.Logs))
}

func joinLines(lines []string) string {
	var b bytes.Buffer
	for _, l := range lines {
		fmt.Fprintf(&b, "  %s\n", l)
	}
	return b.String()
}

// run interprets ops as a step program, so random tests and the fuzzer share
// one decoder.
func (h *persisterHarness) run(ops []byte) {
	next := func() int {
		if len(ops) == 0 {
			return 0
		}
		b := ops[0]
		ops = ops[1:]
		return int(b)
	}
	for len(ops) > 0 {
		switch next() % 12 {
		case 0, 1, 2:
			h.append(1 + next()%4)
		case 3:
			h.conflict(next()%5, next()%4)
		case 4:
			h.cur.Hard.VotedFor = next() % 5
		case 5:
			h.cur.Hard.CommitQuorum = []int{next() % 5}
			h.cur.Hard.CommitQuorumIndex, h.cur.Hard.CommitQuorumTerm = h.last(), h.cur.Hard.Term
		case 6:
			h.enqueue()
		case 7, 8, 9:
			h.save()
		case 10:
			h.snapshot(next())
		case 11:
			h.crash(next())
		}
	}
	h.save()
	h.crash(0)
}

// TestPersisterModel runs many random step programs against the model.
func TestPersisterModel(t *testing.T) {
	noFsync(t)
	seed := rand.Int63()
	r := rand.New(rand.NewSource(seed))
	torn := 0
	for i := range 300 {
		ops := make([]byte, 30+r.Intn(150))
		r.Read(ops)
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			defer func() {
				if t.Failed() {
					t.Logf("seed %d, program %d: %v", seed, i, ops)
				}
			}()
			h := newPersisterHarness(t)
			h.run(ops)
			torn += h.sawTornWrites
		})
	}
	if torn == 0 {
		t.Error("no program tore a write")
	}
}

// FuzzPersister explores step programs beyond the random test:
//
//	go test -run '^$' -fuzz FuzzPersister -fuzztime 60s ./fdraft/
func FuzzPersister(f *testing.F) {
	prev := syncWrites
	syncWrites = false // many more programs per second; crashes here keep the page cache
	f.Cleanup(func() { syncWrites = prev })
	f.Add([]byte{0, 3, 7, 3, 2, 2, 7, 11, 0})     // append, save, conflict, save, crash
	f.Add([]byte{0, 3, 7, 10, 1, 0, 2, 6, 11, 9}) // snapshot, then a torn crash with a change queued
	f.Add([]byte{0, 3, 6, 3, 2, 2, 6, 10, 0, 11}) // snapshot with older changes still queued
	f.Add([]byte{0, 3, 7, 11, 0, 11, 5, 0, 1, 7}) // two crashes without a write between
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 512 {
			return
		}
		newPersisterHarness(t).run(ops)
	})
}
