package db

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type WAL struct {
	file    *os.File
	path    string
	mu      sync.Mutex
	entryID uint64
}

func NewWAL(walDir string) (*WAL, error) {
	if err := os.MkdirAll(walDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	walPath := filepath.Join(walDir, "wal.log")
	file, err := os.OpenFile(walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}

	// A final record without a newline was never fully appended.
	data, err := os.ReadFile(walPath)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if len(data) > 0 && data[len(data)-1] != '\n' {
		end := bytes.LastIndexByte(data, '\n') + 1
		if err := file.Truncate(int64(end)); err != nil {
			_ = file.Close()
			return nil, err
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	wal := &WAL{
		file: file,
		path: walPath,
	}

	entries, err := wal.ReadAll()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to initialize WAL: %w", err)
	}

	if len(entries) > 0 {
		wal.entryID = entries[len(entries)-1].ID + 1
	}

	return wal, nil
}

func entryChecksum(entry *WALEntry) uint32 {
	copy := *entry
	copy.Checksum = 0
	data, _ := json.Marshal(&copy)
	return crc32.ChecksumIEEE(data)
}
func (w *WAL) Append(entry *WALEntry) error { return w.AppendBatch([]*WALEntry{entry}) }
func (w *WAL) AppendBatch(entries []*WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var buffer bytes.Buffer
	for _, entry := range entries {
		entry.ID = w.entryID
		w.entryID++
		entry.Version = 1
		entry.Checksum = entryChecksum(entry)
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		buffer.Write(data)
		buffer.WriteByte('\n')
	}
	if _, err := w.file.Write(buffer.Bytes()); err != nil {
		return err
	}
	return w.file.Sync()
}
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	info, err := w.file.Stat()
	if err != nil {
		return 0
	}
	return info.Size()
}

func (w *WAL) ReadAll() ([]*WALEntry, error) {
	file, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return []*WALEntry{}, nil
		}
		return nil, fmt.Errorf("failed to open WAL for reading: %w", err)
	}
	defer func() { _ = file.Close() }()

	var entries []*WALEntry
	decoder := json.NewDecoder(file)
	for {
		var entry WALEntry
		err := decoder.Decode(&entry)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to decode WAL entry: %w", err)
		}
		if entry.Version < 0 || entry.Version == 0 && entry.Checksum != 0 || entry.Version > 1 || entry.Version == 1 && entry.Checksum != entryChecksum(&entry) {
			return nil, fmt.Errorf("WAL checksum mismatch at entry %d", entry.ID)
		}
		entries = append(entries, &entry)
	}

	return entries, nil
}

func (w *WAL) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.entryID = 0
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.file.Close()
}
