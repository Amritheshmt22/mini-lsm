// mini-lsm is a log-structured merge store: writes go to a write-ahead log and
// a sorted in-memory table, which is flushed to immutable sorted files on disk.
// Reads check memory first, then the files newest to oldest. Compaction merges
// the files so lookups do not have to open more and more of them.
package main

import (
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"time"
)

const usage = `mini-lsm - a log-structured merge store

usage:
  mini-lsm put   -dir ./data -key k -value v
  mini-lsm get   -dir ./data -key k
  mini-lsm del   -dir ./data -key k
  mini-lsm scan  -dir ./data [-from prefix] [-limit 20]
  mini-lsm stats -dir ./data
  mini-lsm bench -dir ./data [-n 100000]
  mini-lsm demo  -dir ./demo-data

flags:
  -dir       data directory (default ./data)
  -key       key
  -value     value
  -from      scan start key
  -limit     maximum rows to return (0 means all)
  -n         number of operations for bench
  -flush     flush the memtable after this many bytes (default 1 MiB)
  -compact   compact when there are more than this many tables (default 4)
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	switch cmd {
	case "put", "get", "del", "scan", "stats", "bench", "demo":
		run(cmd, args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "mini-lsm: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
}

func run(cmd string, args []string) {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	dir := fs.String("dir", "./data", "data directory")
	key := fs.String("key", "", "key")
	value := fs.String("value", "", "value")
	from := fs.String("from", "", "scan start key")
	limit := fs.Int("limit", 0, "maximum rows")
	n := fs.Int("n", 100000, "operations for bench")
	flush := fs.Int("flush", 1<<20, "flush threshold in bytes")
	compact := fs.Int("compact", 4, "compact above this many tables")
	fs.Parse(args)

	if cmd == "bench" {
		runBench(*dir, *n, *flush, *compact)
		return
	}
	if cmd == "demo" {
		runDemo(*dir, *flush, *compact)
		return
	}

	e, err := Open(*dir, *flush, *compact)
	if err != nil {
		fail(err)
	}
	defer e.Close()

	switch cmd {
	case "put":
		if *key == "" {
			fail(errors.New("put needs -key"))
		}
		if err := e.Put(*key, []byte(*value)); err != nil {
			fail(err)
		}
		fmt.Printf("stored %q (%d bytes)\n", *key, len(*value))
	case "get":
		val, ok, err := e.Get(*key)
		if err != nil {
			fail(err)
		}
		if !ok {
			fmt.Printf("%q not found\n", *key)
			os.Exit(1)
		}
		fmt.Printf("%s\n", val)
	case "del":
		if err := e.Delete(*key); err != nil {
			fail(err)
		}
		fmt.Printf("deleted %q\n", *key)
	case "scan":
		rows, err := e.Scan(*from, *limit)
		if err != nil {
			fail(err)
		}
		for _, row := range rows {
			fmt.Printf("%s\t%s\n", row.Key, row.Value)
		}
		fmt.Printf("%d row(s)\n", len(rows))
	case "stats":
		fmt.Print(e.Summary())
	}
}

// runBench writes a lot of keys, reads them back, and reports the rates. It is
// the only honest way to know what the design costs.
func runBench(dir string, n, flush, compact int) {
	os.RemoveAll(dir)
	e, err := Open(dir, flush, compact)
	if err != nil {
		fail(err)
	}
	defer e.Close()
	value := []byte("value-0123456789-abcdefghij")

	start := time.Now()
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%08d", i)
		if err := e.Put(key, value); err != nil {
			fail(err)
		}
	}
	writeTime := time.Since(start)

	start = time.Now()
	found := 0
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%08d", i)
		if _, ok, err := e.Get(key); err != nil {
			fail(err)
		} else if ok {
			found++
		}
	}
	readTime := time.Since(start)

	// Half the keys deleted, to force tombstones through a compaction.
	start = time.Now()
	for i := 0; i < n; i += 2 {
		if err := e.Delete(fmt.Sprintf("key-%08d", i)); err != nil {
			fail(err)
		}
	}
	deleteTime := time.Since(start)

	fmt.Printf("wrote %d keys in %s (%.0f/s)\n", n, writeTime.Round(time.Millisecond), float64(n)/writeTime.Seconds())
	fmt.Printf("read %d keys in %s (%.0f/s), %d found\n", n, readTime.Round(time.Millisecond), float64(n)/readTime.Seconds(), found)
	fmt.Printf("deleted %d keys in %s (%.0f/s)\n", n/2, deleteTime.Round(time.Millisecond), float64(n/2)/deleteTime.Seconds())
	fmt.Print(e.Summary())
}

// runDemo shows the parts worth seeing: a write that survives a restart, a
// delete that has to be a tombstone, and a flush that moves data from memory to
// a file on disk.
func runDemo(dir string, flush, compact int) {
	os.RemoveAll(dir)
	e, err := Open(dir, flush, compact)
	if err != nil {
		fail(err)
	}
	fmt.Printf("store in %s, flush after %d bytes\n\n", dir, flush)

	for _, kv := range [][2]string{
		{"user:1", "alice"}, {"user:2", "bob"}, {"user:3", "carol"}, {"user:1", "alice (updated)"},
	} {
		if err := e.Put(kv[0], []byte(kv[1])); err != nil {
			fail(err)
		}
		fmt.Printf("put %-8s = %s\n", kv[0], kv[1])
	}
	if err := e.Delete("user:2"); err != nil {
		fail(err)
	}
	fmt.Printf("del user:2\n\n")

	for _, key := range []string{"user:1", "user:2", "user:3"} {
		val, ok, err := e.Get(key)
		if err != nil {
			fail(err)
		}
		if ok {
			fmt.Printf("get %-8s -> %s\n", key, val)
		} else {
			fmt.Printf("get %-8s -> not found\n", key)
		}
	}

	fmt.Print("\nbefore flush:\n")
	fmt.Print(e.Summary())

	if err := e.Flush(); err != nil {
		fail(err)
	}
	fmt.Print("\nafter flush (the data is now in a file, the log is empty):\n")
	fmt.Print(e.Summary())

	if err := e.Close(); err != nil {
		fail(err)
	}
	// Reopen: everything must still be there, including the tombstone.
	e2, err := Open(dir, flush, compact)
	if err != nil {
		fail(err)
	}
	defer e2.Close()
	fmt.Print("\nafter reopening the store:\n")
	for _, key := range []string{"user:1", "user:2", "user:3"} {
		val, ok, err := e2.Get(key)
		if err != nil {
			fail(err)
		}
		if ok {
			fmt.Printf("get %-8s -> %s\n", key, val)
		} else {
			fmt.Printf("get %-8s -> not found\n", key)
		}
	}

	fmt.Print("\nscan from user:1:\n")
	rows, err := e2.Scan("user:1", 10)
	if err != nil {
		fail(err)
	}
	for _, row := range rows {
		fmt.Printf("  %s = %s\n", row.Key, row.Value)
	}
	fmt.Print("\n")
	fmt.Print(e2.Summary())
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "mini-lsm: %v\n", err)
	os.Exit(1)
}

var _ = rand.Int
var _ = strconv.Itoa
