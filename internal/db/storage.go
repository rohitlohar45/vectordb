package db

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v3"
)

type Storage struct {
	db   *badger.DB
	path string
}

func NewStorage(dataDir string) (*Storage, error) { return NewStorageWithConfig(dataDir, Config{}) }
func NewStorageWithConfig(dataDir string, cfg Config) (*Storage, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	opts := badger.DefaultOptions(filepath.Join(dataDir, "badger"))
	if cfg.BlockCacheBytes < 0 || cfg.IndexCacheBytes < 0 || cfg.MemTableBytes < 0 || cfg.ValueLogFileBytes < 0 {
		return nil, fmt.Errorf("invalid storage cache sizes")
	}
	if cfg.BlockCacheBytes == 0 {
		cfg.BlockCacheBytes = 32 << 20
	}
	if cfg.IndexCacheBytes == 0 {
		cfg.IndexCacheBytes = 16 << 20
	}
	if cfg.MemTableBytes == 0 {
		cfg.MemTableBytes = 16 << 20
	}
	if cfg.ValueLogFileBytes == 0 {
		cfg.ValueLogFileBytes = 64 << 20
	}
	opts.BlockCacheSize = cfg.BlockCacheBytes
	opts.IndexCacheSize = cfg.IndexCacheBytes
	opts.MemTableSize = cfg.MemTableBytes
	opts.ValueLogFileSize = cfg.ValueLogFileBytes
	opts.NumMemtables = 3
	opts.Logger = nil
	opts.SyncWrites = true

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open BadgerDB: %w", err)
	}

	return &Storage{
		db:   db,
		path: dataDir,
	}, nil
}

func (s *Storage) Store(vector *Vector) error {

	data, err := json.Marshal(vector)
	if err != nil {
		return fmt.Errorf("failed to marshal vector: %w", err)
	}

	return s.db.Update(func(txn *badger.Txn) error {
		if err := deleteLegacy(txn, vector.ID, vector.Namespace); err != nil {
			return err
		}
		key := []byte(vectorKey(vector.Namespace, vector.ID))
		return txn.Set(key, data)
	})
}

func (s *Storage) Load(id, namespace string) (*Vector, error) {

	var vector *Vector
	key := []byte(vectorKey(namespace, id))

	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err == badger.ErrKeyNotFound {
			item, err = txn.Get([]byte(namespace + ":" + id))
		}
		if err != nil {
			return err
		}

		return item.Value(func(val []byte) error {
			return json.Unmarshal(val, &vector)
		})
	})

	if err != nil {
		return nil, fmt.Errorf("failed to load vector: %w", err)
	}

	if vector == nil || vector.ID != id || vector.Namespace != namespace {
		return nil, fmt.Errorf("vector not found")
	}
	return vector, nil
}

func (s *Storage) LoadAll() ([]*Vector, error) {

	var vectors []*Vector

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()

			err := item.Value(func(val []byte) error {
				var vector Vector
				if err := json.Unmarshal(val, &vector); err != nil {
					return err
				}
				vectors = append(vectors, &vector)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("failed to load all vectors: %w", err)
	}

	return vectors, nil
}

func (s *Storage) Delete(id, namespace string) error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := deleteLegacy(txn, id, namespace); err != nil {
			return err
		}
		return txn.Delete([]byte(vectorKey(namespace, id)))
	})
}

// Legacy keys are removed only when their stored identity matches.
func deleteLegacy(txn *badger.Txn, id, namespace string) error {
	key := []byte(namespace + ":" + id)
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	var v Vector
	if err := item.Value(func(data []byte) error { return json.Unmarshal(data, &v) }); err != nil {
		return err
	}
	if v.ID == id && v.Namespace == namespace {
		return txn.Delete(key)
	}
	return nil
}

func (s *Storage) Close() error {
	return s.db.Close()
}

func (s *Storage) Apply(entries []*WALEntry) error {
	batch := s.db.NewWriteBatch()
	defer batch.Cancel()
	for _, e := range entries {
		v := e.Vector
		// Remove legacy records using the same identity checks as single writes.
		if err := s.db.Update(func(txn *badger.Txn) error { return deleteLegacy(txn, v.ID, v.Namespace) }); err != nil {
			return err
		}
		var err error
		key := []byte(vectorKey(v.Namespace, v.ID))
		if e.Operation == "DELETE" {
			err = batch.Delete(key)
		} else {
			var data []byte
			data, err = json.Marshal(v)
			if err == nil {
				err = batch.Set(key, data)
			}
		}
		if err != nil {
			return err
		}
	}
	return batch.Flush()
}
