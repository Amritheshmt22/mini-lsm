package main

import (
	"sort"
	"sync"
)

// Entry is one key and the value written for it. Deleted marks a tombstone: a
// delete has to be recorded as a value of its own, because a later compaction
// must know the key was removed rather than never written.
type Entry struct {
	Key     string
	Value   []byte
	Deleted bool
	Seq     uint64
}

// Memtable is the in-memory write buffer. Writes land here first and in the
// write-ahead log; reads check it before any file on disk. It is a map plus a
// sort on demand: the log is small enough between flushes that this stays
// cheap, and it keeps the code honest about what a memtable actually is.
type Memtable struct {
	mu      sync.RWMutex
	entries map[string]Entry
	bytes   int
}

func NewMemtable() *Memtable {
	return &Memtable{entries: make(map[string]Entry)}
}

func (m *Memtable) Put(key string, value []byte, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, existed := m.entries[key]
	m.entries[key] = Entry{Key: key, Value: value, Seq: seq}
	m.bytes += len(key) + len(value) + 16
	if existed {
		m.bytes -= len(old.Value)
	}
}

func (m *Memtable) Delete(key string, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[key] = Entry{Key: key, Deleted: true, Seq: seq}
	m.bytes += len(key) + 16
}

func (m *Memtable) Get(key string) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.entries[key]
	return e, ok
}

// Entries returns every entry sorted by key, which is the order an SSTable must
// be written in.
func (m *Memtable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Entry, 0, len(m.entries))
	for _, e := range m.entries {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (m *Memtable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

func (m *Memtable) Bytes() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}
