# mini-lsm

A log-structured merge store in Go, standard library only. Writes go to a
write-ahead log and a sorted in-memory table; that table is flushed to an
immutable sorted file on disk; reads check memory first and then the files,
newest to oldest; compaction merges the files so a read does not have to open
more and more of them.

This is the storage design behind LevelDB, RocksDB, Cassandra and most of the
databases people use every day, built small enough to read in one sitting.

```
$ ./mini-lsm demo -dir /tmp/lsm
store in /tmp/lsm, flush after 1048576 bytes

put user:1   = alice
put user:2   = bob
put user:3   = carol
put user:1   = alice (updated)
del user:2

get user:1   -> alice (updated)
get user:2   -> not found
get user:3   -> carol

before flush:
memtable     3 entries, 133 bytes
wal          153 bytes
tables       0

after flush (the data is now in a file, the log is empty):
memtable     0 entries, 0 bytes
wal          0 bytes
tables       1
  00000000000000000000.sst: 3 entries, 1 blocks, 119 bytes, keys "user:1".."user:3"

after reopening the store:
get user:1   -> alice (updated)
get user:2   -> not found
get user:3   -> carol
```

## What it does

* **Durable writes.** Every write is appended to a checksummed write-ahead log
  and synced before it is acknowledged. A crash loses nothing that was
  acknowledged, and a half-written record at the end of the log is recognised
  and dropped on replay.
* **Sorted in-memory table.** Writes collect in a memtable and are written out
  in key order when it fills up.
* **Immutable sorted files (SSTables).** Each file has data blocks, a block
  index and a bloom filter. A lookup checks the bloom filter, binary searches
  the index, and reads exactly one block.
* **Tombstones.** A delete writes a marker instead of removing anything, because
  an older version of the key may still sit in an older file. Compaction is what
  eventually removes both.
* **Compaction.** When the number of files passes a threshold they are merged
  into one, keeping only the newest version of each key and dropping tombstones.
* **Ordered scan.** A scan merges the memtable and every file and returns keys
  in order, skipping deleted ones.

## How it works

**A write** gets a sequence number, goes to the log (framed and checksummed,
then synced), and then into the memtable. When the memtable passes its size
threshold it is written out as a new SSTable and the log is emptied, in that
order, so a crash between the two only costs a replay of writes already on disk.

**A read** asks the memtable first. If the key is not there it asks each file
from newest to oldest, and the first file that knows the key decides: a value
answers, a tombstone answers "not found", and no file at all means the key was
never written.

**An SSTable** is written as sorted blocks of about 4 KB. Alongside the data it
stores a block index (the first key of every block and where the block starts)
and a bloom filter over every key, then a 32 byte footer at the end with the
offsets of both. Opening a file reads the footer, then the index, then the
filter; it never reads the data until a key is asked for.

**The bloom filter** is 10 bits per key with 7 hashes, using two hashes and
`h1 + i*h2` for the rest. It can say "definitely not here", which skips the
block read entirely, or "maybe", which costs one block read. In the tests, 1000
absent keys produce well under 100 false positives.

**Compaction** reads every file, merges them with the newest first, keeps the
newest version of each key, drops tombstones (safe here because every older file
is being merged at the same time), writes one new file, and deletes the old
ones. That keeps the read path short.

**Recovery** loads the SSTables by name (the number in the filename is the order
they were written), then replays the log on top of them.

## Key files

| file | what is in it |
| --- | --- |
| `memtable.go` | the sorted in-memory write buffer |
| `wal.go` | the checksummed write-ahead log and its replay |
| `sstable.go` | the on-disk file: blocks, index, bloom filter, footer |
| `engine.go` | put, get, delete, flush, compaction, scan |
| `main.go` | `put`, `get`, `del`, `scan`, `stats`, `bench`, `demo` |
| `lsm_test.go` | 12 tests, including a 4000 operation comparison against a map |

## How to run

```sh
go build -o mini-lsm .

./mini-lsm put   -dir ./data -key user:1 -value alice
./mini-lsm get   -dir ./data -key user:1
./mini-lsm del   -dir ./data -key user:1
./mini-lsm scan  -dir ./data -from user: -limit 10
./mini-lsm stats -dir ./data
./mini-lsm bench -dir /tmp/bench -n 100000
./mini-lsm demo  -dir /tmp/lsm
```

Tests:

```sh
go test ./...        # 12 tests, no network needed
go test -race ./...
```

## What the tests check

12 tests. The ones that matter:

* **Crash recovery.** `TestEngineRecoversFromWALAfterCrash` leaves writes and a
  delete in the log without closing the store, then reopens it and requires them
  to be back, including the delete.
* **Torn log tail.** `TestWALTornTailIsDropped` appends three stray bytes to a
  log and requires replay to keep the five valid records and truncate the rest.
* **Tombstones across files.** `TestCompactionKeepsNewestValueAndDropsTombstones`
  writes five versions of twenty keys into five files, deletes five keys in a
  sixth, then compacts: the deleted keys must stay deleted, the rest must hold
  the newest value.
* **Ordering.** `TestScanIsOrderedAndSkipsDeleted` puts keys across a flush,
  deletes one, and requires the scan to come back sorted without the deleted key.
* **The model test.** `TestRandomOperationsMatchAMap` runs 4000 random puts and
  deletes against a flush threshold of 2 KB and a compaction threshold of 3, so
  flushing and compaction happen constantly, then reopens the store from disk and
  compares every key and the whole scan against a plain Go map.
* **Bloom filter.** `TestBloomFilterNoFalseNegatives` requires the filter never
  to reject a key that is present, and measures false positives on absent keys.

Measured with `./mini-lsm bench -n 100000` on one machine, 27 byte values:

| operation | rate |
| --- | --- |
| write 100,000 keys | 23.5 s (4,264/s) |
| read 100,000 keys | 1.2 s (82,956/s) |
| delete 50,000 keys | 11.7 s (4,275/s) |

Writes are slow on purpose: every write is synced to the log before it returns,
so the rate is the disk's, not the CPU's. Reads are about twenty times faster
because they touch memory or one block of one file.

## The bug this project found

The bloom filter was built with a bit count of `keys * 10`, but the reader
rebuilt the filter from the file using only the byte length it found in the
footer. When the bit count was not a multiple of eight, the writer and the
reader disagreed about how many bits there were, and therefore about where each
key hashed to. The filter then started answering "definitely not here" for keys
that were in the file.

The consequence is the worst kind: reads that return "not found" for data that
was written and synced. Nothing errored, nothing crashed. It showed up in the
compaction test, where twenty keys came back missing after a merge wrote a
slightly larger file.

The fix is one line: round the bit count up to a whole number of bytes when the
filter is built, so the byte length is enough to reconstruct it exactly. The
lesson is worth keeping: a filter that sits in front of a read path has to be
provably safe in one direction only, "no false negatives", and any disagreement
between writer and reader about its layout breaks exactly that.

Two of my own test expectations were wrong as well, and both were wrong in the
same way: I expected a key deleted in an early round to stay deleted after a
later round wrote it again. It should not, and it did not. The tests now delete
in the newest table and check the tombstone shadows the older values, which is
the case that actually matters.

## Limits, honestly

* **One level of files, size-tiered compaction.** Real LSMs use several levels
  with non-overlapping key ranges per level, so a read opens one file per level
  rather than checking every file. This merges everything into one file instead,
  which is correct but does more work per compaction and gets slower as the data
  grows.
* **Compaction is stop-the-world.** It holds the write lock while it merges, so
  writes pause. A real engine compacts in the background.
* **The memtable is a map.** Flushing sorts it, which is fine at these sizes but
  a real memtable is a skiplist so it stays sorted as it fills.
* **No block compression, no checksums on SSTable blocks** (only the log is
  checksummed). A corrupt SSTable block is not detected.
* **One process.** No locking against a second process opening the same
  directory.
* **Scan materialises each source in memory** rather than streaming a merge
  iterator, so a scan over a large store costs memory proportional to the store.

## What I learned

The design is a chain of small decisions that each exist to make one thing
cheap: sorted files make reads logarithmic, immutability makes concurrent reads
safe without locks, the log makes writes durable before they are sorted, and
tombstones make deletes expressible in an append-only world. Remove any one and
the rest stop working.

The bloom filter bug taught me the sharper lesson. A filter is an optimisation
that is allowed to be wrong in exactly one direction, and the safety argument is
only as good as the agreement between the code that writes the filter and the
code that reads it. Two functions computing the same number in different ways is
a silent data-loss bug waiting to happen, and no amount of testing the filter in
isolation would have found it.

## AI assistance

Built with an AI assistant (Claude, through Instinct) doing the implementation,
the tests and this README, working from a request for a bigger interview-worthy
project. The design, the bug and the limits are described above; read it as
assisted work rather than hand-written code.
