package bitcask

import (
	"encoding/binary"
	"hash/crc32"
	"time"
)

// HeaderSize MUST be 20 bytes now!
// 4 bytes CRC + 8 bytes Timestamp + 4 bytes KeySize + 4 bytes ValSize = 20
const HeaderSize = 20

type Entry struct {
	CRC       uint32
	Timestamp uint64
	Key       []byte
	Value     []byte
}

func NewEntry(key, value []byte) *Entry {
	return &Entry{
		Timestamp: uint64(time.Now().UnixMicro()),
		Key:       key,
		Value:     value,
	}
}

func (e *Entry) Encode() []byte {
	keySize := uint32(len(e.Key))
	valSize := uint32(len(e.Value))

	size := HeaderSize + keySize + valSize
	buf := make([]byte, size)

	// SHIFT EVERYTHING BY 4 BYTES to leave room for the CRC at the front!
	binary.LittleEndian.PutUint64(buf[4:12], e.Timestamp)
	binary.LittleEndian.PutUint32(buf[12:16], keySize)
	binary.LittleEndian.PutUint32(buf[16:20], valSize)

	copy(buf[HeaderSize:HeaderSize+keySize], e.Key)
	copy(buf[HeaderSize+keySize:], e.Value)

	// Hash everything from byte 4 to the end
	e.CRC = crc32.ChecksumIEEE(buf[4:])

	// Write CRC into the first 4 bytes
	binary.LittleEndian.PutUint32(buf[0:4], e.CRC)

	return buf
}
