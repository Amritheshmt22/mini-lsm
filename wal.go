package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

// The write-ahead log is what makes a write durable before it reaches an
// SSTable. Every record is framed and checksummed, so a crash halfway through
// a write leaves a partial record at the end that replay can recognise and drop.

const walHeaderBytes = 4 + 8 + 1 + 2 + 4 // crc, seq, flags, keylen, vallen

const (
	walFlagDelete byte = 1
	walSuffix          = ".wal"
)

type WAL struct {
	path string
	file *os.File
	size int64
}

func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &WAL{path: path, file: f, size: info.Size()}, nil
}

// Append writes one entry and syncs it. Syncing on every write is slow and
// honest: a database that says a write succeeded should survive a power cut.
func (w *WAL) Append(e Entry) error {
	buf := make([]byte, walHeaderBytes+len(e.Key)+len(e.Value))
	binary.BigEndian.PutUint64(buf[4:12], e.Seq)
	if e.Deleted {
		buf[12] = walFlagDelete
	}
	binary.BigEndian.PutUint16(buf[13:15], uint16(len(e.Key)))
	binary.BigEndian.PutUint32(buf[15:19], uint32(len(e.Value)))
	copy(buf[walHeaderBytes:], e.Key)
	copy(buf[walHeaderBytes+len(e.Key):], e.Value)
	sum := crc32.NewIEEE()
	sum.Write(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], sum.Sum32())
	if _, err := w.file.Write(buf); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.size += int64(len(buf))
	return nil
}

// Replay reads every valid record back. It stops at the first record that does
// not check out and truncates the file there, which is the only safe reading of
// a torn tail.
func (w *WAL) Replay() ([]Entry, error) {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var out []Entry
	var valid int64
	header := make([]byte, walHeaderBytes)
	for {
		if _, err := io.ReadFull(w.file, header); err != nil {
			break
		}
		crc := binary.BigEndian.Uint32(header[0:4])
		seq := binary.BigEndian.Uint64(header[4:12])
		flags := header[12]
		keyLen := int(binary.BigEndian.Uint16(header[13:15]))
		valLen := int(binary.BigEndian.Uint32(header[15:19]))
		if keyLen == 0 || valLen < 0 || keyLen+valLen > 64<<20 {
			break
		}
		body := make([]byte, keyLen+valLen)
		if _, err := io.ReadFull(w.file, body); err != nil {
			break
		}
		sum := crc32.NewIEEE()
		sum.Write(header[4:])
		sum.Write(body)
		if sum.Sum32() != crc {
			break
		}
		e := Entry{Key: string(body[:keyLen]), Seq: seq}
		if flags&walFlagDelete != 0 {
			e.Deleted = true
		} else {
			e.Value = append([]byte(nil), body[keyLen:]...)
		}
		out = append(out, e)
		valid += int64(walHeaderBytes + keyLen + valLen)
	}
	if valid != w.size {
		if err := w.file.Truncate(valid); err != nil {
			return out, err
		}
		if err := w.file.Sync(); err != nil {
			return out, err
		}
		w.size = valid
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return out, err
	}
	return out, nil
}

// Reset empties the log, which happens once its contents are safely in an
// SSTable and the log is no longer needed.
func (w *WAL) Reset() error {
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.size = 0
	return nil
}

func (w *WAL) Close() error { return w.file.Close() }

func (w *WAL) Size() int64 { return w.size }

var errCorruptWAL = errors.New("write-ahead log is corrupt")

func walName(dir string, n uint64) string {
	return fmt.Sprintf("%s/%020d%s", dir, n, walSuffix)
}
