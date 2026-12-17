package fdraft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

// encodeFrame returns the bytes w would append for rec, without a real file.
func encodeFrame(t testing.TB, w *wal, rec *walRecord) []byte {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "frame")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w.f = f
	if w.enc == nil {
		w.enc = gob.NewEncoder(&w.buf)
	}
	if err := w.append(rec); err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(w.buf.Bytes())
}

// frameOffsets returns where each frame of a valid file starts, and its end.
func frameOffsets(t testing.TB, data []byte) []int {
	t.Helper()
	off := len(walMagic)
	offs := []int{off}
	for off < len(data) {
		_, n, _, ok := frameHeader(data[off:])
		if !ok {
			t.Fatalf("no frame at %d", off)
		}
		off += frameHeaderLen + n
		offs = append(offs, off)
	}
	return offs
}

// lastFrameSeq returns the number of the last frame in a valid file.
func lastFrameSeq(t testing.TB, data []byte) uint64 {
	return uint64(len(frameOffsets(t, data)) - 1)
}

// sampleWAL returns a file's contents and the state after each of its frames.
func sampleWAL(t *testing.T) (data []byte, after []*persistentState) {
	t.Helper()
	noFsync(t)
	ps := newTestPersister(t, 0)
	h := &persisterHarness{t: t, ps: ps}
	for _, change := range []func(){
		func() { h.cur.Hard = hardState{Term: 1, VotedFor: 2}; h.append(2) },
		func() { h.append(1) },
		func() { h.conflict(2, 2) },
		func() { h.cur.Hard.CommitQuorum = []int{3}; h.cur.Hard.CommitQuorumIndex = 3 },
		func() { h.append(3) },
	} {
		change()
		h.save()
		after = append(after, h.disk)
	}
	data, err := os.ReadFile(ps.walFile())
	if err != nil {
		t.Fatal(err)
	}
	return data, after
}

// A write can be interrupted at any byte. Recovery returns the state after the
// last complete frame, and reports how much it ignored.
func TestReplayWALCutAtEveryByte(t *testing.T) {
	data, after := sampleWAL(t)
	offs := frameOffsets(t, data)
	if len(offs) != len(after)+1 {
		t.Fatalf("%d frames for %d saves", len(offs)-1, len(after))
	}
	for cut := 0; cut <= len(data); cut++ {
		st, dropped, err := replayWAL(data[:cut])
		if cut < offs[1] { // the first frame is renamed into place whole
			if !errors.Is(err, errWALCorrupt) {
				t.Fatalf("cut at %d, inside the first frame: err = %v", cut, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		n := 0 // complete frames
		for n+1 < len(offs) && offs[n+1] <= cut {
			n++
		}
		if !sameState(st, after[n-1]) || dropped != cut-offs[n] {
			t.Fatalf("cut at %d: recovered %+v (dropped %d), want %+v (dropped %d)", cut, st, dropped, after[n-1], cut-offs[n])
		}
	}
}

// Damage before the last frame must stop recovery: that frame was durable, so
// state may have been acknowledged from it. Damage to the last one looks like
// an interrupted write. No flipped bit may ever produce a wrong state.
func TestReplayWALFlippedBits(t *testing.T) {
	data, after := sampleWAL(t)
	offs := frameOffsets(t, data)
	lastFrame := offs[len(offs)-2]
	for i := range data {
		for bit := range 8 {
			bad := slices.Clone(data)
			bad[i] ^= 1 << bit
			st, _, err := replayWAL(bad)
			if i < lastFrame {
				if !errors.Is(err, errWALCorrupt) {
					t.Fatalf("byte %d bit %d: recovered %+v, err %v; want corruption reported", i, bit, st, err)
				}
			} else if err != nil || !sameState(st, after[len(after)-2]) {
				t.Fatalf("byte %d bit %d in the last frame: recovered %+v, err %v", i, bit, st, err)
			}
		}
	}
}

// A filesystem can extend the file before its data arrives, leaving zeros.
func TestReplayWALZeroTail(t *testing.T) {
	data, after := sampleWAL(t)
	st, dropped, err := replayWAL(append(slices.Clone(data), make([]byte, 4096)...))
	if err != nil || dropped != 4096 || !sameState(st, after[len(after)-1]) {
		t.Fatalf("recovered %+v, dropped %d, err %v", st, dropped, err)
	}
}

func TestReplayWALRejectsInconsistentRecords(t *testing.T) {
	noFsync(t)
	first := &walRecord{LastIncludedIndex: 5, LastIncludedTerm: 1, Keep: 5, Entries: makeLogs(6, 8, 1)}
	for name, rec := range map[string]*walRecord{
		"gap in the log":          {LastIncludedIndex: 5, LastIncludedTerm: 1, Keep: 9, Entries: makeLogs(10, 10, 1)},
		"before the snapshot":     {LastIncludedIndex: 5, LastIncludedTerm: 1, Keep: 4, Entries: makeLogs(5, 5, 1)},
		"entries misnumbered":     {LastIncludedIndex: 5, LastIncludedTerm: 1, Keep: 8, Entries: makeLogs(10, 10, 1)},
		"snapshot position moved": {LastIncludedIndex: 6, LastIncludedTerm: 1, Keep: 8},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal")
			w, err := createWAL(path, first)
			if err != nil {
				t.Fatal(err)
			}
			defer w.close()
			if err := w.append(rec); err != nil {
				t.Fatal(err)
			}
			data, _ := os.ReadFile(path)
			if st, _, err := replayWAL(data); !errors.Is(err, errWALCorrupt) {
				t.Fatalf("recovered %+v, err %v", st, err)
			}
		})
	}
}

func legacyState(t *testing.T, withPosition bool) ([]byte, *persistentState) {
	t.Helper()
	st := &persistentState{
		Hard:              hardState{Term: 7, VotedFor: 0, LastKnownLeader: 3, CommitQuorum: []int{2}},
		LastIncludedIndex: 4, LastIncludedTerm: 6, Logs: makeLogs(5, 6, 7),
	}
	fields := []any{st.Hard.VotedFor, st.Hard.Term, st.LastIncludedIndex, st.LastIncludedTerm, st.Hard.LastKnownLeader, st.Hard.CommitQuorum}
	if withPosition {
		st.Hard.CommitQuorumIndex, st.Hard.CommitQuorumTerm = 5, 7
		fields = append(fields, 5, 7)
	}
	var b bytes.Buffer
	enc := gob.NewEncoder(&b)
	for _, f := range append(fields, st.Logs) {
		if err := enc.Encode(f); err != nil {
			t.Fatal(err)
		}
	}
	return b.Bytes(), st
}

// Both earlier state formats are read, then replaced by a WAL on the first
// write; from then on the old file is out of the way.
func TestPersisterConvertsOldStateFile(t *testing.T) {
	for name, withPosition := range map[string]bool{"with quorum position": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			data, want := legacyState(t, withPosition)
			ps := newTestPersister(t, 0)
			os.WriteFile(ps.raftFile, data, 0666)

			got := ps.ReadRaftState()
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("read %+v, want %+v", got, want)
			}
			got.Hard.Term++
			ps.Save(*got)
			if _, err := os.Stat(ps.raftFile); !os.IsNotExist(err) {
				t.Fatal("old state file still in place")
			}
			if again := ps.Copy().ReadRaftState(); !sameState(again, got) {
				t.Fatalf("after conversion read %+v, want %+v", again, got)
			}
		})
	}
	t.Run("damaged", func(t *testing.T) {
		data, _ := legacyState(t, true)
		ps := newTestPersister(t, 0)
		os.WriteFile(ps.raftFile, data[:len(data)-3], 0666)
		mustPanic(t, "reading a damaged old file", func() { ps.ReadRaftState() })
	})
}
