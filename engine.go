package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Engine is the log-structured store itself: a memtable in front, immutable
// SSTables behind it, a write-ahead log for durability, and compaction to stop
// the number of files growing for ever.
//
// A read walks the memtable first, then the tables newest to oldest, and the
// first version of a key it finds wins. A delete is a tombstone, which is why a
// read has to keep looking: a tombstone answers "not found" only after the
// newer tables have been checked.
type Engine struct {
	dir              string
	mu               sync.RWMutex
	mem              *Memtable
	wal              *WAL
	tables           []*Reader // newest first
	seq              uint64
	nextTableID      uint64
	flushBytes       int
	compactThreshold int
	stats            Stats
}

// Stats counts what the engine has done, so the CLI can show real numbers.
type Stats struct {
	Puts         int64
	Deletes      int64
	Gets         int64
	Flushes      int64
	Compactions  int64
	BytesFlushed int64
}

const walFileName = "current.wal"

// Open loads an existing store from dir, or creates an empty one.
func Open(dir string, flushBytes, compactThreshold int) (*Engine, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if flushBytes <= 0 {
		flushBytes = 1 << 20
	}
	if compactThreshold <= 0 {
		compactThreshold = 4
	}
	e := &Engine{dir: dir, mem: NewMemtable(), flushBytes: flushBytes, compactThreshold: compactThreshold}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, sstableSuffix) {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimSuffix(name, sstableSuffix), 10, 64)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] > ids[j] }) // newest first
	for _, id := range ids {
		r, err := OpenSSTable(sstableName(dir, id))
		if err != nil {
			return nil, err
		}
		e.tables = append(e.tables, r)
	}
	if len(ids) > 0 {
		e.nextTableID = ids[0] + 1
	}

	wal, err := OpenWAL(filepath.Join(dir, walFileName))
	if err != nil {
		return nil, err
	}
	e.wal = wal
	replayed, err := wal.Replay()
	if err != nil {
		return nil, err
	}
	for _, rec := range replayed {
		if rec.Seq > e.seq {
			e.seq = rec.Seq
		}
		if rec.Deleted {
			e.mem.Delete(rec.Key, rec.Seq)
		} else {
			e.mem.Put(rec.Key, rec.Value, rec.Seq)
		}
	}
	e.seq++
	return e, nil
}

func (e *Engine) nextSeq() uint64 {
	e.seq++
	return e.seq
}

// Put writes a key. The log is written first: if the process dies after the log
// and before the flush, replay brings the write back.
func (e *Engine) Put(key string, value []byte) error {
	if key == "" {
		return fmt.Errorf("key is empty")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	entry := Entry{Key: key, Value: value, Seq: e.nextSeq()}
	if err := e.wal.Append(entry); err != nil {
		return err
	}
	e.mem.Put(key, value, entry.Seq)
	e.stats.Puts++
	if e.mem.Bytes() >= e.flushBytes {
		return e.flushLocked()
	}
	return nil
}

// Delete writes a tombstone.
func (e *Engine) Delete(key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	entry := Entry{Key: key, Deleted: true, Seq: e.nextSeq()}
	if err := e.wal.Append(entry); err != nil {
		return err
	}
	e.mem.Delete(key, entry.Seq)
	e.stats.Deletes++
	if e.mem.Bytes() >= e.flushBytes {
		return e.flushLocked()
	}
	return nil
}

// Get returns the newest visible value for a key.
func (e *Engine) Get(key string) ([]byte, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	e.stats.Gets++
	if entry, ok := e.mem.Get(key); ok {
		if entry.Deleted {
			return nil, false, nil
		}
		return entry.Value, true, nil
	}
	for _, t := range e.tables {
		entry, ok, err := t.Get(key)
		if err != nil {
			return nil, false, err
		}
		if ok {
			if entry.Deleted {
				return nil, false, nil
			}
			return entry.Value, true, nil
		}
	}
	return nil, false, nil
}

// Flush writes the memtable out as a new SSTable and empties the log.
func (e *Engine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.flushLocked()
}

func (e *Engine) flushLocked() error {
	if e.mem.Len() == 0 {
		return nil
	}
	entries := e.mem.Entries()
	id := e.nextTableID
	e.nextTableID++
	path := sstableName(e.dir, id)
	r, err := WriteSSTable(path, entries)
	if err != nil {
		return err
	}
	e.tables = append([]*Reader{r}, e.tables...)
	e.mem = NewMemtable()
	if err := e.wal.Reset(); err != nil {
		return err
	}
	e.stats.Flushes++
	e.stats.BytesFlushed += r.Size()
	if len(e.tables) > e.compactThreshold {
		return e.compactLocked()
	}
	return nil
}

// Compact merges every table into one. Because it merges everything, it can
// drop tombstones: there is no older table left for them to hide.
func (e *Engine) Compact() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.compactLocked()
}

func (e *Engine) compactLocked() error {
	if len(e.tables) < 2 {
		return nil
	}
	sources := make([][]Entry, 0, len(e.tables))
	for _, t := range e.tables {
		var entries []Entry
		if err := t.Scan("", func(entry Entry) bool {
			entries = append(entries, entry)
			return true
		}); err != nil {
			return err
		}
		sources = append(sources, entries)
	}
	merged := mergeSources(sources, true)
	if len(merged) == 0 {
		// Everything was deleted: drop the tables entirely.
		for _, t := range e.tables {
			t.Close()
			os.Remove(t.path)
		}
		e.tables = nil
		e.stats.Compactions++
		return nil
	}
	id := e.nextTableID
	e.nextTableID++
	path := sstableName(e.dir, id)
	r, err := WriteSSTable(path, merged)
	if err != nil {
		return err
	}
	old := e.tables
	e.tables = []*Reader{r}
	for _, t := range old {
		t.Close()
		if err := os.Remove(t.path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	e.stats.Compactions++
	return nil
}

// mergeSources merges sorted entry lists where source 0 is the newest. For a
// key that appears in several sources only the newest version is kept, and if
// dropTombstones is set, deleted keys are left out of the result.
func mergeSources(sources [][]Entry, dropTombstones bool) []Entry {
	positions := make([]int, len(sources))
	var out []Entry
	for {
		bestKey := ""
		bestSource := -1
		for i, src := range sources {
			if positions[i] >= len(src) {
				continue
			}
			key := src[positions[i]].Key
			if bestSource == -1 || key < bestKey {
				bestKey, bestSource = key, i
			}
		}
		if bestSource == -1 {
			return out
		}
		newest := sources[bestSource][positions[bestSource]]
		// Advance every source sitting on this key; only the newest counts.
		for i, src := range sources {
			if positions[i] < len(src) && src[positions[i]].Key == bestKey {
				positions[i]++
			}
		}
		if newest.Deleted && dropTombstones {
			continue
		}
		out = append(out, newest)
	}
}

// Scan returns up to limit visible entries with key >= from, in order.
func (e *Engine) Scan(from string, limit int) ([]Entry, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	sources := make([][]Entry, 0, len(e.tables)+1)
	sources = append(sources, e.mem.Entries())
	for _, t := range e.tables {
		var entries []Entry
		if err := t.Scan(from, func(entry Entry) bool {
			entries = append(entries, entry)
			return true
		}); err != nil {
			return nil, err
		}
		sources = append(sources, entries)
	}
	merged := mergeSources(sources, true)
	var out []Entry
	for _, entry := range merged {
		if entry.Key < from {
			continue
		}
		out = append(out, entry)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var firstErr error
	for _, t := range e.tables {
		if err := t.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := e.wal.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// Summary describes the store for the CLI.
func (e *Engine) Summary() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var b strings.Builder
	fmt.Fprintf(&b, "dir          %s\n", e.dir)
	fmt.Fprintf(&b, "memtable     %d entries, %d bytes\n", e.mem.Len(), e.mem.Bytes())
	fmt.Fprintf(&b, "wal          %d bytes\n", e.wal.Size())
	fmt.Fprintf(&b, "tables       %d\n", len(e.tables))
	for _, t := range e.tables {
		fmt.Fprintf(&b, "  %s\n", t.String())
	}
	fmt.Fprintf(&b, "puts %d, deletes %d, gets %d, flushes %d, compactions %d, bytes flushed %d\n",
		e.stats.Puts, e.stats.Deletes, e.stats.Gets, e.stats.Flushes, e.stats.Compactions, e.stats.BytesFlushed)
	return b.String()
}
