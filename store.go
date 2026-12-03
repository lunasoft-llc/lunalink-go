package lunalink

import (
	"encoding/binary"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	bMeta   = []byte("meta")
	bOutbox = []byte("outbox")
	bLatest = []byte("latest")
	bCmds   = []byte("cmds")
	kSeq    = []byte("seq")
)

// Store is the node's durable state in one bbolt file (pure Go): the outbox with its
// NodeSequence counter (spec section 8.1), the latest value of every tag (for resync
// baselines, section 8.4) and the write command results (section 9).
type Store struct{ db *bolt.DB }

// OutboxEntry is one pending TagDelta payload.
type OutboxEntry struct {
	Seq     int64
	Payload []byte
}

// OpenStore opens or creates the state file.
func OpenStore(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bMeta, bOutbox, bLatest, bCmds} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

// Close closes the file.
func (s *Store) Close() error { return s.db.Close() }

func seqKey(seq int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(seq)) }

// Enqueue assigns the next NodeSequence, persists the batch and updates the latest values in one
// transaction. bbolt syncs to disk before Update returns.
func (s *Store) Enqueue(items [][]byte, tagIDs []GUID, batchTsMs int64) (int64, error) {
	var seq int64
	err := s.db.Update(func(tx *bolt.Tx) error {
		m := tx.Bucket(bMeta)
		if v := m.Get(kSeq); v != nil {
			seq = int64(binary.BigEndian.Uint64(v))
		}
		seq++
		if err := m.Put(kSeq, seqKey(seq)); err != nil {
			return err
		}
		l := tx.Bucket(bLatest)
		for i, it := range items {
			if err := l.Put(tagIDs[i].Wire(), it); err != nil {
				return err
			}
		}
		return tx.Bucket(bOutbox).Put(seqKey(seq), EncodeTagDelta(items, batchTsMs, seq, false))
	})
	return seq, err
}

// After returns up to n entries with sequence greater than seq, in ascending order.
func (s *Store) After(seq int64, n int) ([]OutboxEntry, error) {
	var out []OutboxEntry
	err := s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bOutbox).Cursor()
		k, v := c.Seek(seqKey(seq + 1))
		for ; k != nil && len(out) < n; k, v = c.Next() {
			out = append(out, OutboxEntry{int64(binary.BigEndian.Uint64(k)), append([]byte{}, v...)})
		}
		return nil
	})
	return out, err
}

// Has reports whether the outbox holds the sequence.
func (s *Store) Has(seq int64) bool {
	var ok bool
	s.db.View(func(tx *bolt.Tx) error {
		ok = tx.Bucket(bOutbox).Get(seqKey(seq)) != nil
		return nil
	})
	return ok
}

// DeleteUpTo removes every batch with sequence up to and including seq.
func (s *Store) DeleteUpTo(seq int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bOutbox)
		c := b.Cursor()
		for k, _ := c.First(); k != nil && int64(binary.BigEndian.Uint64(k)) <= seq; k, _ = c.First() {
			if err := c.Delete(); err != nil {
				return err
			}
		}
		return nil
	})
}

// Stats returns pending batch count, bytes and the highest sequence in the outbox (0 if empty).
func (s *Store) Stats() (batches, bytes, highest int64) {
	s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bOutbox).Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			batches++
			bytes += int64(len(v))
		}
		if k, _ := c.Last(); k != nil {
			highest = int64(binary.BigEndian.Uint64(k))
		}
		return nil
	})
	return
}

// Latest returns the encoded latest item of every tag.
func (s *Store) Latest() [][]byte {
	var out [][]byte
	s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bLatest).ForEach(func(_, v []byte) error {
			out = append(out, append([]byte{}, v...))
			return nil
		})
	})
	return out
}

// LastSequence returns the highest NodeSequence ever assigned.
func (s *Store) LastSequence() int64 {
	var seq int64
	s.db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket(bMeta).Get(kSeq); v != nil {
			seq = int64(binary.BigEndian.Uint64(v))
		}
		return nil
	})
	return seq
}

// CommandStatus returns the stored status of a write command.
func (s *Store) CommandStatus(id string) (status int, found bool) {
	s.db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket(bCmds).Get([]byte(id)); len(v) == 1 {
			status, found = int(v[0]), true
		}
		return nil
	})
	return
}

// SetCommandStatus persists the status of a write command.
func (s *Store) SetCommandStatus(id string, status int) error {
	if id == "" {
		return errors.New("lunalink: empty command id")
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bCmds).Put([]byte(id), []byte{byte(status)})
	})
}
