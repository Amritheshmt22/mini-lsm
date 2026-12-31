package main

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestMemtablePutGetDelete(t *testing.T) {
	m := NewMemtable()
	m.Put("b", []byte("two"), 1)
	m.Put("a", []byte("one"), 2)
	m.Delete("b", 3)
	if e, ok := m.Get("a"); !ok || string(e.Value) != "one" {
		t.Fatalf("a = %+v, %v", e, ok)
	}
	if e, ok := m.Get("b"); !ok || !e.Deleted {
		t.Fatalf("b should be a tombstone, got %+v", e)
	}
	entries := m.Entries()
	if len(entries) != 2 || entries[0].Key != "a" || entries[1].Key != "b" {
		t.Fatalf("entries are not sorted: %+v", entries)
	}
}

func TestWALReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	w.Append(Entry{Key: "a", Value: []byte("1"), Seq: 1})
	w.Append(Entry{Key: "b", Deleted: true, Seq: 2})
	w.Close()

	w2, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()
	entries, err := w2.Replay()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("replayed %d entries, want 2", len(entries))
	}
	if entries[0].Key != "a" || string(entries[0].Value) != "1" {
		t.Errorf("first entry = %+v", entries[0])
	}
	if !entries[1].Deleted {
		t.Error("the tombstone did not survive replay")
	}
}

// A crash during a write leaves a partial record. Replay must drop it and keep
// everything before it.
func TestWALTornTailIsDropped(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	w, _ := OpenWAL(path)
	for i := 0; i < 5; i++ {
		w.Append(Entry{Key: fmt.Sprintf("k%d", i), Value: []byte("v"), Seq: uint64(i + 1)})
	}
	w.Close()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	f.Write([]byte{0x01, 0x02, 0x03})
	f.Close()

	w2, _ := OpenWAL(path)
	defer w2.Close()
	entries, err := w2.Replay()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(entries) != 5 {
		t.Fatalf("replayed %d entries, want the 5 intact ones", len(entries))
	}
	if w2.Size() == 0 {
		t.Error("the torn tail was not truncated")
	}
}

func TestSSTableRoundTrip(t *testing.T) {
	dir := t.TempDir()
	var entries []Entry
	for i := 0; i < 500; i++ {
		entries = append(entries, Entry{Key: fmt.Sprintf("key-%04d", i), Value: []byte(fmt.Sprintf("value-%d", i))})
	}
	path := filepath.Join(dir, "t.sst")
	r, err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	defer r.Close()
	if r.Count() != 500 {
		t.Errorf("count = %d, want 500", r.Count())
	}
	for _, i := range []int{0, 1, 250, 499} {
		e, ok, err := r.Get(fmt.Sprintf("key-%04d", i))
		if err != nil || !ok {
			t.Fatalf("get key-%04d: %v %v", i, ok, err)
		}
		if string(e.Value) != fmt.Sprintf("value-%d", i) {
			t.Errorf("key-%04d = %q", i, e.Value)
		}
	}
	if _, ok, _ := r.Get("nope"); ok {
		t.Error("found a key that was never written")
	}

	var scanned []string
	if err := r.Scan("key-0100", func(e Entry) bool {
		scanned = append(scanned, e.Key)
		return true
	}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(scanned) != 400 {
		t.Errorf("scan from key-0100 returned %d keys, want 400", len(scanned))
	}
	if scanned[0] != "key-0100" {
		t.Errorf("scan started at %q", scanned[0])
	}
}

func TestSSTableRequiresSortedInput(t *testing.T) {
	dir := t.TempDir()
	_, err := WriteSSTable(filepath.Join(dir, "bad.sst"), []Entry{
		{Key: "b", Value: []byte("1")},
		{Key: "a", Value: []byte("2")},
	})
	if err == nil {
		t.Error("an unsorted table was written")
	}
}

// The bloom filter may say yes for a key that is not there (a false positive),
// but it must never say no for a key that is.
func TestBloomFilterNoFalseNegatives(t *testing.T) {
	var keys []string
	for i := 0; i < 1000; i++ {
		keys = append(keys, fmt.Sprintf("present-%d", i))
	}
	bf := newBloom(keys)
	for _, k := range keys {
		if !bf.mayContain(k) {
			t.Fatalf("bloom filter said no for a key that is in the table: %s", k)
		}
	}
	falsePositives := 0
	for i := 0; i < 1000; i++ {
		if bf.mayContain(fmt.Sprintf("absent-%d", i)) {
			falsePositives++
		}
	}
	if falsePositives > 100 {
		t.Errorf("%d false positives in 1000 absent keys, the filter is not doing its job", falsePositives)
	}
}

func TestEnginePutGetDelete(t *testing.T) {
	e, err := Open(t.TempDir(), 1<<20, 4)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer e.Close()
	e.Put("a", []byte("1"))
	e.Put("b", []byte("2"))
	e.Put("a", []byte("1-updated"))
	if v, ok, _ := e.Get("a"); !ok || string(v) != "1-updated" {
		t.Errorf("a = %q, %v", v, ok)
	}
	e.Delete("b")
	if _, ok, _ := e.Get("b"); ok {
		t.Error("a deleted key was still found")
	}
	if _, ok, _ := e.Get("never"); ok {
		t.Error("a key that was never written was found")
	}
}

func TestEngineFlushAndReopen(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(dir, 1<<20, 4)
	for i := 0; i < 100; i++ {
		e.Put(fmt.Sprintf("k%03d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	e.Delete("k050")
	if err := e.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	e.Close()

	e2, err := Open(dir, 1<<20, 4)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer e2.Close()
	if len(e2.tables) != 1 {
		t.Errorf("%d tables after reopen, want 1", len(e2.tables))
	}
	if v, ok, _ := e2.Get("k099"); !ok || string(v) != "v99" {
		t.Errorf("k099 = %q, %v", v, ok)
	}
	if _, ok, _ := e2.Get("k050"); ok {
		t.Error("the tombstone did not survive the reopen")
	}
}

// Writes that were only in the log when the process stopped must come back.
func TestEngineRecoversFromWALAfterCrash(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(dir, 1<<20, 4)
	e.Put("flushed", []byte("yes"))
	e.Flush()
	e.Put("unflushed", []byte("still here"))
	e.Delete("flushed")
	// No Close: this is what a crash looks like, the files are simply left.
	e.wal.file.Sync()

	e2, err := Open(dir, 1<<20, 4)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer e2.Close()
	if v, ok, _ := e2.Get("unflushed"); !ok || string(v) != "still here" {
		t.Errorf("unflushed = %q, %v: the log did not bring it back", v, ok)
	}
	if _, ok, _ := e2.Get("flushed"); ok {
		t.Error("the delete that was only in the log did not come back")
	}
}

func TestCompactionKeepsNewestValueAndDropsTombstones(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(dir, 1<<20, 100) // high threshold so flushes do not auto-compact
	defer e.Close()
	for round := 0; round < 5; round++ {
		for i := 0; i < 20; i++ {
			e.Put(fmt.Sprintf("k%02d", i), []byte(fmt.Sprintf("round-%d", round)))
		}
		e.Flush()
	}
	// Delete in the newest table only. The values live in older tables, so the
	// tombstone is the only thing standing between a read and a stale value.
	for i := 0; i < 5; i++ {
		e.Delete(fmt.Sprintf("k%02d", i))
	}
	e.Flush()
	if len(e.tables) != 6 {
		t.Fatalf("%d tables before compaction, want 6", len(e.tables))
	}
	if err := e.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if len(e.tables) != 1 {
		t.Fatalf("%d tables after compaction, want 1", len(e.tables))
	}
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k%02d", i)
		v, ok, err := e.Get(key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if i < 5 {
			if ok {
				t.Errorf("%s was deleted but came back as %q", key, v)
			}
			continue
		}
		if !ok || string(v) != "round-4" {
			t.Errorf("%s = %q, %v; want the newest round", key, v, ok)
		}
	}
}

func TestScanIsOrderedAndSkipsDeleted(t *testing.T) {
	e, _ := Open(t.TempDir(), 1<<20, 4)
	defer e.Close()
	for _, k := range []string{"a", "c", "e", "g"} {
		e.Put(k, []byte("v"+k))
	}
	e.Delete("c")
	e.Flush()
	e.Put("b", []byte("vb"))

	rows, err := e.Scan("", 0)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	var keys []string
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	want := []string{"a", "b", "e", "g"}
	if len(keys) != len(want) {
		t.Fatalf("scan returned %v, want %v", keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("scan returned %v, want %v", keys, want)
		}
	}

	limited, _ := e.Scan("b", 2)
	if len(limited) != 2 || limited[0].Key != "b" {
		t.Errorf("limited scan = %v", limited)
	}
}

// The test that matters most: thousands of random operations against a plain
// map, with flushes and compactions in the middle, then every key compared.
func TestRandomOperationsMatchAMap(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, 2048, 3) // small threshold, so flushes and compactions happen constantly
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	model := map[string]string{}
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 4000; i++ {
		key := fmt.Sprintf("key-%03d", rng.Intn(200))
		if rng.Intn(4) == 0 {
			if err := e.Delete(key); err != nil {
				t.Fatalf("delete: %v", err)
			}
			delete(model, key)
			continue
		}
		value := fmt.Sprintf("value-%d", i)
		if err := e.Put(key, []byte(value)); err != nil {
			t.Fatalf("put: %v", err)
		}
		model[key] = value
	}
	e.Close()

	// Reopen from disk: every value must match the model.
	e2, err := Open(dir, 2048, 3)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer e2.Close()
	for key, want := range model {
		got, ok, err := e2.Get(key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if !ok {
			t.Fatalf("%s is missing after reopen", key)
		}
		if string(got) != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}
	rows, err := e2.Scan("", 0)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != len(model) {
		t.Fatalf("scan returned %d keys, model has %d", len(rows), len(model))
	}
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Key >= rows[i].Key {
			t.Fatalf("scan is not sorted at %q then %q", rows[i-1].Key, rows[i].Key)
		}
	}
}
