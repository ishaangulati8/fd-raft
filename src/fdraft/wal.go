package fdraft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
)

// The write-ahead log (WAL) holds a peer's Raft state as a file that is only
// ever appended to:
//
//	walMagic | frame 1 | frame 2 | ...
//
// Frame 1 holds the complete state when the file was created; each later frame
// holds only what changed. One frame is one write followed by one fsync, so
// when frame n+1 exists, frame n was already durable. That is what separates
// the two kinds of damage on recovery:
//   - a damaged last frame is a write the crash interrupted. Nothing was
//     acknowledged on the strength of it, so it is dropped;
//   - a damaged frame with another one after it was durable once and has been
//     corrupted since. Acknowledged state is lost, and recovery fails.
//
// Damage to the last frame after it became durable looks exactly like an
// interrupted write, and cannot be told apart from it.
//
// A snapshot, or a restart, starts a new file. It is written beside the old one
// and renamed over it, so frame 1 is always complete.
//
// Frame payloads are consecutive pieces of one gob stream: type descriptions
// are written once per file instead of once per entry.

const (
	walMagic       = "FDRWAL1\n"
	frameMagic     = 0x46445246 // marks a frame header, to find the ones after a damaged frame
	frameHeaderLen = 24         // frameMagic, sequence number, payload length, payload CRC, header CRC
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var errWALCorrupt = errors.New("WAL is corrupt")

// hardState is the persistent Raft state other than the log.
type hardState struct {
	Term, VotedFor, LastKnownLeader     int
	CommitQuorum                        []int
	CommitQuorumIndex, CommitQuorumTerm int
}

func (h hardState) equal(o hardState) bool {
	return h.Term == o.Term && h.VotedFor == o.VotedFor && h.LastKnownLeader == o.LastKnownLeader &&
		slices.Equal(h.CommitQuorum, o.CommitQuorum) &&
		h.CommitQuorumIndex == o.CommitQuorumIndex && h.CommitQuorumTerm == o.CommitQuorumTerm
}

// persistentState is everything a peer recovers after a crash.
type persistentState struct {
	Hard                                hardState
	LastIncludedIndex, LastIncludedTerm int
	Logs                                []Log // entries from LastIncludedIndex+1 on
}

// walRecord is one change: keep the log through index Keep, replace everything
// after it with Entries, and set the rest of the state. The first record of a
// file has Keep == LastIncludedIndex and so carries the whole log.
type walRecord struct {
	Hard                                hardState
	LastIncludedIndex, LastIncludedTerm int
	Keep                                int
	Entries                             []Log
}

// apply updates st, or reports why r cannot follow it.
func (r *walRecord) apply(st *persistentState, first bool) error {
	if first {
		st.LastIncludedIndex, st.LastIncludedTerm = r.LastIncludedIndex, r.LastIncludedTerm
	}
	if r.LastIncludedIndex != st.LastIncludedIndex || r.LastIncludedTerm != st.LastIncludedTerm {
		return fmt.Errorf("%w: snapshot position changed within a file", errWALCorrupt)
	}
	n := r.Keep - st.LastIncludedIndex
	if n < 0 || n > len(st.Logs) {
		return fmt.Errorf("%w: record keeps the log through %d, but it spans %d to %d",
			errWALCorrupt, r.Keep, st.LastIncludedIndex+1, st.LastIncludedIndex+len(st.Logs))
	}
	for i, e := range r.Entries {
		if e.Index != r.Keep+1+i {
			return fmt.Errorf("%w: entry %d found where %d belongs", errWALCorrupt, e.Index, r.Keep+1+i)
		}
	}
	st.Logs = append(st.Logs[:n], r.Entries...)
	st.Hard = r.Hard
	return nil
}

// wal is an open log file. It is not safe for concurrent use.
type wal struct {
	f    *os.File
	size int64
	seq  uint64 // number of the last frame written
	buf  bytes.Buffer
	enc  *gob.Encoder // writes to buf; its stream spans the whole file
}

// createWAL atomically replaces the file at path with a new log holding first.
func createWAL(path string, first *walRecord) (w *wal, err error) {
	tmp := path + "-temp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0666)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	w = &wal{f: f}
	w.enc = gob.NewEncoder(&w.buf)
	if _, err = f.WriteString(walMagic); err != nil {
		return nil, err
	}
	w.size = int64(len(walMagic))
	if err = w.append(first); err != nil { // flushes the data before the rename
		return nil, err
	}
	if err = os.Rename(tmp, path); err != nil {
		return nil, err
	}
	if syncWrites {
		if err = syncDir(filepath.Dir(path)); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// append writes recs as one frame. With syncWrites, they are durable when it
// returns. After an error the file's contents are unknown: do not use w again.
func (w *wal) append(recs ...*walRecord) error {
	w.buf.Reset()
	w.buf.Write(make([]byte, frameHeaderLen)) // filled in below
	for _, r := range recs {
		if err := w.enc.Encode(r); err != nil {
			return err
		}
	}
	frame := w.buf.Bytes()
	payload := frame[frameHeaderLen:]
	if uint64(len(payload)) > 1<<32-1 {
		return fmt.Errorf("WAL frame of %d bytes is too large", len(payload))
	}
	binary.LittleEndian.PutUint32(frame[0:], frameMagic)
	binary.LittleEndian.PutUint64(frame[4:], w.seq+1)
	binary.LittleEndian.PutUint32(frame[12:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[16:], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint32(frame[20:], crc32.Checksum(frame[:20], crcTable))
	if _, err := w.f.Write(frame); err != nil {
		return err
	}
	if syncWrites {
		if err := w.f.Sync(); err != nil {
			return err
		}
	}
	w.seq++
	w.size += int64(len(frame))
	return nil
}

func (w *wal) close() error { return w.f.Close() }

// frameHeader decodes the header at the start of b, if there is an intact one.
func frameHeader(b []byte) (seq uint64, length int, payloadCRC uint32, ok bool) {
	if len(b) < frameHeaderLen || binary.LittleEndian.Uint32(b) != frameMagic ||
		binary.LittleEndian.Uint32(b[20:]) != crc32.Checksum(b[:20], crcTable) {
		return 0, 0, 0, false
	}
	return binary.LittleEndian.Uint64(b[4:]), int(binary.LittleEndian.Uint32(b[12:])), binary.LittleEndian.Uint32(b[16:]), true
}

// laterFrame reports whether b contains the header of a frame after seq.
func laterFrame(b []byte, seq uint64) bool {
	magic := binary.LittleEndian.AppendUint32(nil, frameMagic)
	for {
		i := bytes.Index(b, magic)
		if i < 0 {
			return false
		}
		if s, _, _, ok := frameHeader(b[i:]); ok && s > seq {
			return true
		}
		b = b[i+1:]
	}
}

// replayWAL rebuilds the state from a log file's contents. dropped is the size
// of an interrupted last write that was ignored, normally 0.
func replayWAL(data []byte) (st *persistentState, dropped int, err error) {
	if !bytes.HasPrefix(data, []byte(walMagic)) {
		return nil, 0, fmt.Errorf("%w: not a WAL file, or of an unknown version", errWALCorrupt)
	}
	data = data[len(walMagic):]
	st = &persistentState{}
	var stream bytes.Buffer // an io.ByteReader, so the decoder never reads ahead
	dec := gob.NewDecoder(&stream)
	for want := uint64(1); len(data) > 0 || want == 1; want++ {
		seq, length, crc, ok := frameHeader(data)
		if ok && seq != want {
			return nil, 0, fmt.Errorf("%w: frame %d found where %d belongs", errWALCorrupt, seq, want)
		}
		if !ok || length > len(data)-frameHeaderLen ||
			crc32.Checksum(data[frameHeaderLen:frameHeaderLen+length], crcTable) != crc {
			if want == 1 || laterFrame(data, want) {
				return nil, 0, fmt.Errorf("%w: frame %d is damaged", errWALCorrupt, want)
			}
			return st, len(data), nil
		}
		stream.Write(data[frameHeaderLen : frameHeaderLen+length])
		data = data[frameHeaderLen+length:]
		for first := want == 1; stream.Len() > 0; first = false {
			r := new(walRecord) // fresh: gob leaves fields it does not receive as they were
			if err := dec.Decode(r); err != nil {
				return nil, 0, fmt.Errorf("%w: frame %d: %v", errWALCorrupt, want, err)
			}
			if err := r.apply(st, first); err != nil {
				return nil, 0, fmt.Errorf("frame %d: %w", want, err)
			}
		}
	}
	return st, 0, nil
}

// decodeLegacyState reads the single-file format used before the WAL: the whole
// state as consecutive gob values. Its oldest version lacks the commit quorum's
// log position, which is then left at 0,0 (none), so any position a leader
// sends is fresher.
func decodeLegacyState(data []byte) (*persistentState, error) {
	decode := func(withPosition bool) (*persistentState, error) {
		st := &persistentState{}
		h := &st.Hard
		fields := []any{&h.VotedFor, &h.Term, &st.LastIncludedIndex, &st.LastIncludedTerm, &h.LastKnownLeader, &h.CommitQuorum}
		if withPosition {
			fields = append(fields, &h.CommitQuorumIndex, &h.CommitQuorumTerm)
		}
		fields = append(fields, &st.Logs)
		r := bytes.NewReader(data)
		dec := gob.NewDecoder(r)
		for _, f := range fields {
			if err := dec.Decode(f); err != nil {
				return nil, err
			}
		}
		if err := dec.Decode(new(int)); err != io.EOF {
			return nil, errors.New("unexpected data after the log")
		}
		return st, nil
	}
	st, err := decode(true)
	if err != nil {
		if old, oldErr := decode(false); oldErr == nil {
			return old, nil
		}
	}
	return st, err
}
