package fdraft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// A snapshot file is one header followed by the K/V data:
//
//	magic (8) | last log index covered (8) | data length (8) | CRC of data (4) | CRC of the header after the magic (4)
//
// Files written before the header existed hold only the K/V data. They are
// still read, but nothing tells whether they are intact.
const (
	snapshotMagic     = "FDRSNP1\n"
	snapshotHeaderLen = 32
)

func snapshotHeader(index int, data []byte) []byte {
	h := make([]byte, snapshotHeaderLen)
	copy(h, snapshotMagic)
	binary.LittleEndian.PutUint64(h[8:], uint64(index))
	binary.LittleEndian.PutUint64(h[16:], uint64(len(data)))
	binary.LittleEndian.PutUint32(h[24:], crc32.Checksum(data, crcTable))
	binary.LittleEndian.PutUint32(h[28:], crc32.Checksum(h[8:28], crcTable))
	return h
}

// decodeSnapshot returns the K/V data in a snapshot file and the last log index
// it covers; hasIndex is false for a file without a header.
func decodeSnapshot(file []byte) (data []byte, index int, hasIndex bool, err error) {
	magicOK := bytes.HasPrefix(file, []byte(snapshotMagic))
	headerOK := len(file) >= snapshotHeaderLen &&
		binary.LittleEndian.Uint32(file[28:]) == crc32.Checksum(file[8:28], crcTable)
	switch {
	case len(file) == 0:
		return nil, 0, false, errors.New("the file is empty")
	case !magicOK && !headerOK:
		return file, 0, false, nil // no header
	case !magicOK || !headerOK: // either one alone shows that there was a header
		return nil, 0, false, errors.New("its header is damaged")
	}
	index, data = int(binary.LittleEndian.Uint64(file[8:])), file[snapshotHeaderLen:]
	if want := binary.LittleEndian.Uint64(file[16:]); uint64(len(data)) != want {
		return nil, 0, false, fmt.Errorf("it holds %d bytes of data, not %d", len(data), want)
	}
	if crc32.Checksum(data, crcTable) != binary.LittleEndian.Uint32(file[24:]) {
		return nil, 0, false, errors.New("its data is damaged")
	}
	return data, index, true, nil
}
