package bitcask

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var ErrKeyNotFound = errors.New("key not found in database")
var ErrDataCorrupted = errors.New("data corruption detected on disk")

const Tombstone = "BITCASK_TOMBSTONE_DELETED"

type DB struct {
	mu     sync.RWMutex
	file   *os.File
	keyDir map[string]int64
	offset int64
}

func Open(path string) (*DB, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}

	db := &DB{
		file:   file,
		keyDir: make(map[string]int64),
	}

	err = db.rebuildKeyDir()

	return db, err
}

func (db *DB) Put(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	entry := NewEntry([]byte(key), []byte(value))
	data := entry.Encode()

	n, err := db.file.Write(data)
	if err != nil {
		return err
	}

	db.file.Sync()

	db.keyDir[key] = db.offset

	db.offset += int64(n)

	return nil
}

func (db *DB) rebuildKeyDir() error {
	var currentOffset int64 = 0

	for {
		header := make([]byte, HeaderSize)
		_, err := db.file.ReadAt(header, currentOffset)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return fmt.Errorf("rebuild: read error at offset %d: %w", currentOffset, err)
		}

		keySize := binary.LittleEndian.Uint32(header[12:16])
		valSize := binary.LittleEndian.Uint32(header[16:20])
		totalSize := int64(HeaderSize) + int64(keySize) + int64(valSize)

		entryBuf := make([]byte, totalSize)
		_, err = db.file.ReadAt(entryBuf, currentOffset)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return fmt.Errorf("rebuild: read payload error at offset %d: %w", currentOffset, err)
		}

		savedCRC := binary.LittleEndian.Uint32(entryBuf[0:4])
		actualCRC := crc32.ChecksumIEEE(entryBuf[4:])

		if savedCRC != actualCRC {
			fmt.Printf("[WARNING] Data corruption detected at offset %d. Truncating file to preserve safe state.\n", currentOffset)
			break
		}

		key := string(entryBuf[HeaderSize : HeaderSize+keySize])
		val := string(entryBuf[HeaderSize+keySize:])

		if valSize == uint32(len(Tombstone)) && val == Tombstone {
			delete(db.keyDir, key)
		} else {
			db.keyDir[key] = currentOffset
		}

		currentOffset += totalSize
	}

	db.file.Close()

	err := os.Truncate(db.file.Name(), currentOffset)
	if err != nil {
		return fmt.Errorf("failed to truncate partial write: %w", err)
	}

	db.file, err = os.OpenFile(db.file.Name(), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		return fmt.Errorf("failed to reopen file after truncate: %w", err)
	}

	db.offset = currentOffset

	return nil
}

func (db *DB) Close() {
	db.file.Close()
}

// Merge acts as a Garbage Collector. It reads only the valid, most recent data
// from the bloated file, writes it to a clean file, and swaps them out.
func (db *DB) Merge() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	fmt.Println("\n[COMPACTION] Starting merge process...")

	mergePath := db.file.Name() + ".merge"
	mergeFile, err := os.OpenFile(mergePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		mergeFile.Close()
		os.Remove(mergePath)
		return fmt.Errorf("merge: write failed: %w", err)
	}

	newKeyDir := make(map[string]int64)
	var currentOffset int64 = 0
	var garbageSaved int64 = 0

	for key, oldOffset := range db.keyDir {
		header := make([]byte, HeaderSize)
		db.file.ReadAt(header, oldOffset)

		keySize := binary.LittleEndian.Uint32(header[12:16])
		valSize := binary.LittleEndian.Uint32(header[16:20])

		totalSize := int64(HeaderSize) + int64(keySize) + int64(valSize)
		entryData := make([]byte, totalSize)

		db.file.ReadAt(entryData, oldOffset)

		n, _ := mergeFile.Write(entryData)

		newKeyDir[key] = currentOffset
		currentOffset += int64(n)
	}

	mergeFile.Sync()

	oldPath := db.file.Name()

	oldFileInfo, _ := db.file.Stat()
	garbageSaved = oldFileInfo.Size() - currentOffset

	db.file.Close()
	mergeFile.Close()

	os.Rename(mergePath, oldPath)

	db.file, _ = os.OpenFile(oldPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	db.keyDir = newKeyDir
	db.offset = currentOffset

	fmt.Printf("[COMPACTION] Complete! Saved %d bytes of garbage disk space.\n\n", garbageSaved)
	return nil
}

func (db *DB) getNoLock(key string) (string, error) {
	offset, exists := db.keyDir[key]
	if !exists {
		return "", ErrKeyNotFound
	}

	header := make([]byte, HeaderSize)
	if _, err := db.file.ReadAt(header, offset); err != nil {
		return "", err
	}
	savedCRC := binary.LittleEndian.Uint32(header[0:4])
	keySize := binary.LittleEndian.Uint32(header[12:16])
	valSize := binary.LittleEndian.Uint32(header[16:20])

	totalSize := int64(HeaderSize) + int64(keySize) + int64(valSize)
	entryBuf := make([]byte, totalSize)
	if _, err := db.file.ReadAt(entryBuf, offset); err != nil {
		return "", err
	}

	if savedCRC != crc32.ChecksumIEEE(entryBuf[4:]) {
		return "", ErrDataCorrupted
	}

	return string(entryBuf[HeaderSize+keySize:]), nil
}

func (db *DB) Get(key string) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.getNoLock(key)
}

func (db *DB) GetAll() map[string]string {
	db.mu.RLock()
	defer db.mu.RUnlock()

	data := make(map[string]string)
	for key := range db.keyDir {
		val, _ := db.getNoLock(key)
		data[key] = val
	}
	return data
}

// Delete appends a tombstone to the disk and removes the key from RAM.
func (db *DB) Delete(key string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if _, exists := db.keyDir[key]; !exists {
		return ErrKeyNotFound
	}

	entry := NewEntry([]byte(key), []byte(Tombstone))
	data := entry.Encode()

	n, err := db.file.Write(data)
	if err != nil {
		return err
	}
	db.file.Sync()

	delete(db.keyDir, key)

	db.offset += int64(n)
	return nil
}
