package main

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"sort"
	"strings"
)

// An SSTable is a sorted, immutable file of key/value entries with three parts:
// data blocks, a block index, and a bloom filter. Reads never touch the whole
// file: the bloom filter rules out keys that are not there, the index finds the
// one block that could hold the key, and only that block is read.
//
//	[block][block]...[block][index][bloom][footer]
//
// Each block entry is: flags(1) keylen(2) key vallen(4) value.
// The footer is 32 bytes and sits at the end so a reader can open the file by
// reading backwards from EOF.

const (
	sstableMagic     = "LSM1"
	footerBytes      = 32
	blockTargetBytes = 4096
	bloomHashCount   = 7
	bloomBitsPerKey  = 10
	sstableSuffix    = ".sst"
)

// bloom is a fixed size bitset with k hashes per key. It can only answer
// "definitely not here" or "maybe": a false positive costs one wasted block
// read, which is the trade a bloom filter makes.
type bloom struct {
	bits []byte
	m    uint32
	k    int
}

func newBloom(keys []string) *bloom {
	m := uint32(len(keys) * bloomBitsPerKey)
	if m < 64 {
		m = 64
	}
	// Round up to a whole number of bytes. The reader rebuilds the filter from
	// the byte length alone, so a bit count that is not a multiple of eight
	// would give the two sides different hash positions and the filter would
	// start saying no for keys that are in the table.
	m = (m + 7) / 8 * 8
	b := &bloom{bits: make([]byte, (m+7)/8), m: m, k: bloomHashCount}
	for _, key := range keys {
		h1, h2 := bloomHashes(key)
		for i := 0; i < b.k; i++ {
			pos := (h1 + uint32(i)*h2) % b.m
			b.bits[pos/8] |= 1 << (pos % 8)
		}
	}
	return b
}

func bloomHashes(key string) (uint32, uint32) {
	h := fnv.New64a()
	h.Write([]byte(key))
	h1 := uint32(h.Sum64())
	h2 := uint32(h.Sum64() >> 32)
	h.Reset()
	h.Write([]byte("salt" + key))
	h2 ^= uint32(h.Sum64())
	if h2 == 0 {
		h2 = 1
	}
	return h1, h2
}

func (b *bloom) mayContain(key string) bool {
	if b == nil || b.m == 0 {
		return true
	}
	h1, h2 := bloomHashes(key)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint32(i)*h2) % b.m
		if b.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

type blockRef struct {
	firstKey string
	offset   int64
	length   int32
}

// Reader is an open SSTable.
type Reader struct {
	path   string
	file   *os.File
	index  []blockRef
	bloom  *bloom
	count  int
	size   int64
	minKey string
	maxKey string
}

func sstableName(dir string, n uint64) string {
	return fmt.Sprintf("%s/%020d%s", dir, n, sstableSuffix)
}

// WriteSSTable writes entries, which must be sorted by key, to a new file.
func WriteSSTable(path string, entries []Entry) (*Reader, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("refusing to write an empty sstable")
	}
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			return nil, fmt.Errorf("entries are not sorted: %q then %q", entries[i-1].Key, entries[i].Key)
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var (
		offset   int64
		index    []blockRef
		block    []byte
		blockKey string
		blockAt  int64
	)
	flushBlock := func() error {
		if len(block) == 0 {
			return nil
		}
		if _, err := f.Write(block); err != nil {
			return err
		}
		index = append(index, blockRef{firstKey: blockKey, offset: blockAt, length: int32(len(block))})
		offset += int64(len(block))
		block = block[:0]
		return nil
	}
	for _, e := range entries {
		if len(block) == 0 {
			blockKey = e.Key
			blockAt = offset
		}
		var flags byte
		if e.Deleted {
			flags = 1
		}
		var head [3]byte
		head[0] = flags
		binary.BigEndian.PutUint16(head[1:], uint16(len(e.Key)))
		block = append(block, head[:]...)
		block = append(block, e.Key...)
		var valLen [4]byte
		binary.BigEndian.PutUint32(valLen[:], uint32(len(e.Value)))
		block = append(block, valLen[:]...)
		block = append(block, e.Value...)
		if len(block) >= blockTargetBytes {
			if err := flushBlock(); err != nil {
				return nil, err
			}
		}
	}
	if err := flushBlock(); err != nil {
		return nil, err
	}

	// Index block.
	indexOffset := offset
	var indexBuf []byte
	for _, ref := range index {
		var head [2]byte
		binary.BigEndian.PutUint16(head[:], uint16(len(ref.firstKey)))
		indexBuf = append(indexBuf, head[:]...)
		indexBuf = append(indexBuf, ref.firstKey...)
		var off [8]byte
		binary.BigEndian.PutUint64(off[:], uint64(ref.offset))
		indexBuf = append(indexBuf, off[:]...)
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(ref.length))
		indexBuf = append(indexBuf, length[:]...)
	}
	if _, err := f.Write(indexBuf); err != nil {
		return nil, err
	}
	offset += int64(len(indexBuf))

	// Bloom filter over every key.
	keys := make([]string, len(entries))
	for i, e := range entries {
		keys[i] = e.Key
	}
	bf := newBloom(keys)
	bloomOffset := offset
	if _, err := f.Write(bf.bits); err != nil {
		return nil, err
	}
	offset += int64(len(bf.bits))

	footer := make([]byte, footerBytes)
	copy(footer[0:4], sstableMagic)
	binary.BigEndian.PutUint64(footer[4:12], uint64(indexOffset))
	binary.BigEndian.PutUint32(footer[12:16], uint32(len(indexBuf)))
	binary.BigEndian.PutUint64(footer[16:24], uint64(bloomOffset))
	binary.BigEndian.PutUint32(footer[24:28], uint32(len(bf.bits)))
	binary.BigEndian.PutUint32(footer[28:32], uint32(len(entries)))
	if _, err := f.Write(footer); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return OpenSSTable(path)
}

// OpenSSTable opens a table by reading its footer and index.
func OpenSSTable(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if info.Size() < footerBytes {
		f.Close()
		return nil, fmt.Errorf("%s is too small to be an sstable", path)
	}
	footer := make([]byte, footerBytes)
	if _, err := f.ReadAt(footer, info.Size()-footerBytes); err != nil {
		f.Close()
		return nil, err
	}
	if string(footer[0:4]) != sstableMagic {
		f.Close()
		return nil, fmt.Errorf("%s is not an sstable", path)
	}
	indexOffset := int64(binary.BigEndian.Uint64(footer[4:12]))
	indexLen := int32(binary.BigEndian.Uint32(footer[12:16]))
	bloomOffset := int64(binary.BigEndian.Uint64(footer[16:24]))
	bloomLen := int32(binary.BigEndian.Uint32(footer[24:28]))
	count := int(binary.BigEndian.Uint32(footer[28:32]))

	indexBuf := make([]byte, indexLen)
	if _, err := f.ReadAt(indexBuf, indexOffset); err != nil {
		f.Close()
		return nil, err
	}
	var index []blockRef
	for pos := 0; pos < len(indexBuf); {
		if pos+2 > len(indexBuf) {
			f.Close()
			return nil, fmt.Errorf("%s: truncated index", path)
		}
		keyLen := int(binary.BigEndian.Uint16(indexBuf[pos : pos+2]))
		pos += 2
		if pos+keyLen+12 > len(indexBuf) {
			f.Close()
			return nil, fmt.Errorf("%s: truncated index entry", path)
		}
		key := string(indexBuf[pos : pos+keyLen])
		pos += keyLen
		off := int64(binary.BigEndian.Uint64(indexBuf[pos : pos+8]))
		pos += 8
		length := int32(binary.BigEndian.Uint32(indexBuf[pos : pos+4]))
		pos += 4
		index = append(index, blockRef{firstKey: key, offset: off, length: length})
	}
	bloomBits := make([]byte, bloomLen)
	if bloomLen > 0 {
		if _, err := f.ReadAt(bloomBits, bloomOffset); err != nil {
			f.Close()
			return nil, err
		}
	}
	r := &Reader{
		path:  path,
		file:  f,
		index: index,
		bloom: &bloom{bits: bloomBits, m: uint32(bloomLen * 8), k: bloomHashCount},
		count: count,
		size:  info.Size(),
	}
	if len(index) > 0 {
		r.minKey = index[0].firstKey
		last, err := r.readBlock(index[len(index)-1])
		if err == nil && len(last) > 0 {
			r.maxKey = last[len(last)-1].Key
		}
	}
	return r, nil
}

func (r *Reader) Close() error { return r.file.Close() }

func (r *Reader) Count() int  { return r.count }
func (r *Reader) Size() int64 { return r.size }

func (r *Reader) readBlock(ref blockRef) ([]Entry, error) {
	buf := make([]byte, ref.length)
	if _, err := r.file.ReadAt(buf, ref.offset); err != nil && err != io.EOF {
		return nil, err
	}
	var out []Entry
	for pos := 0; pos < len(buf); {
		if pos+3 > len(buf) {
			return nil, fmt.Errorf("%s: truncated block", r.path)
		}
		flags := buf[pos]
		keyLen := int(binary.BigEndian.Uint16(buf[pos+1 : pos+3]))
		pos += 3
		if pos+keyLen+4 > len(buf) {
			return nil, fmt.Errorf("%s: truncated block entry", r.path)
		}
		key := string(buf[pos : pos+keyLen])
		pos += keyLen
		valLen := int(binary.BigEndian.Uint32(buf[pos : pos+4]))
		pos += 4
		if pos+valLen > len(buf) {
			return nil, fmt.Errorf("%s: truncated value", r.path)
		}
		value := append([]byte(nil), buf[pos:pos+valLen]...)
		pos += valLen
		out = append(out, Entry{Key: key, Value: value, Deleted: flags&1 != 0})
	}
	return out, nil
}

// Get looks one key up: bloom first, then the index, then a single block.
func (r *Reader) Get(key string) (Entry, bool, error) {
	if !r.bloom.mayContain(key) {
		return Entry{}, false, nil
	}
	if key < r.minKey || (r.maxKey != "" && key > r.maxKey) {
		return Entry{}, false, nil
	}
	pos := sort.Search(len(r.index), func(i int) bool { return r.index[i].firstKey > key }) - 1
	if pos < 0 {
		return Entry{}, false, nil
	}
	entries, err := r.readBlock(r.index[pos])
	if err != nil {
		return Entry{}, false, err
	}
	i := sort.Search(len(entries), func(i int) bool { return entries[i].Key >= key })
	if i < len(entries) && entries[i].Key == key {
		return entries[i], true, nil
	}
	return Entry{}, false, nil
}

// Scan calls fn for every entry with key >= from, in order, until fn returns
// false.
func (r *Reader) Scan(from string, fn func(Entry) bool) error {
	start := sort.Search(len(r.index), func(i int) bool {
		// The block whose first key is <= from, or the one after it.
		return r.index[i].firstKey > from
	}) - 1
	if start < 0 {
		start = 0
	}
	for i := start; i < len(r.index); i++ {
		entries, err := r.readBlock(r.index[i])
		if err != nil {
			return err
		}
		for _, e := range entries {
			if e.Key < from {
				continue
			}
			if !fn(e) {
				return nil
			}
		}
	}
	return nil
}

// String summarises a table for the CLI.
func (r *Reader) String() string {
	return fmt.Sprintf("%s: %d entries, %d blocks, %d bytes, keys %q..%q",
		r.path[strings.LastIndex(r.path, "/")+1:], r.count, len(r.index), r.size, r.minKey, r.maxKey)
}
