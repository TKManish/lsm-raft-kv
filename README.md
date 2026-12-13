# lsm-raft-kv

A replicated key-value store written from scratch in Go: an LSM-tree storage engine, its own Raft implementation, exactly-once client commands, consistent-hash sharding across Raft groups, and a linearizability checker used to test the whole thing under crashes and partitions.

The only dependencies are the Go standard library. (`bench/` is a separate module that pulls in bbolt and badger for comparison.)

It is a learning-and-engineering project, not a production database. The [limitations](#limitations) section lists what is missing.

## What is in here

```
                 clients (HTTP, kvctl, kvbench)
                              |
                      httpapi  (PUT/GET/DELETE /kv/{key}, POST /append/{key}, GET /status)
                              |
        replica  -- command -> Raft log -> apply -> engine, exactly-once per client
          |                       |
          |                     raft  (elections, log replication, persistence, TCP transport)
          |                       |
          +------------------> engine  (WAL + memtable + SSTables + compaction)
                                  |
                  skiplist  wal  bloom  sstable  merge

  ring + Router: consistent-hash ring that maps a key to one of several Raft groups
  linear: Wing-Gong-Lowe style linearizability checker used by the tests
```

| Package | What it does |
|---|---|
| `skiplist` | Sorted in-memory table used as the memtable |
| `wal` | Write-ahead log: crc32c records, torn-tail truncation on open, atomic multi-record batches |
| `bloom` | Bloom filter, 1% false-positive rate by default |
| `sstable` | Immutable sorted files: 4 KiB blocks, index, bloom filter |
| `merge` | Merging iterator over several sorted sources |
| `engine` | The LSM engine: Put/Get/Delete/Scan, atomic `Write` batches, background flush and size-tiered compaction, group commit |
| `raft` | Raft consensus written from scratch, with a simulated network for tests and a real TCP transport |
| `replica` | A state machine on top of Raft and the engine: exactly-once commands, `Clerk` client, `Router` over shards |
| `ring` | Consistent hashing with virtual nodes |
| `linear` | Linearizability checker and history recorder |
| `httpapi`, `cmd/*` | HTTP server, the `lsmkv` node binary, `kvctl` CLI, `kvbench` load generator, `fsyncprobe` |
| `e2e` | Tests that start real processes and `kill -9` them |
| `bench` | Separate module comparing the engine with bbolt and badger |

## Try it

Requires Go 1.22 or newer.

```
go build ./...
bash scripts/demo.sh
```

The demo starts three separate `lsmkv` processes (each with its own data directory), writes 30 keys, `kill -9`s the leader, waits for a new leader, checks that every acknowledged write is still there, keeps writing, restarts the killed node, and checks that it catches up. It ends with `DEMO OK` or `DEMO FAILED`.

Run a node by hand:

```
lsmkv -id 0 -raft 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 \
      -http 127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002 -dir ./data0
```

Talk to it:

```
kvctl -nodes http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002 put hello world
kvctl -nodes ... get hello
kvctl -nodes ... append journal "entry;"
kvctl -nodes ... status
```

To split the keys over several Raft groups, start every node with the same `-shards N` (default 1) and give `kvctl` and `kvbench` the same number. Every node then holds one replica of each shard, each shard has its own leader, log and engine, and all shards share the node's Raft port and HTTP port:

```
lsmkv -id 0 -raft ... -http ... -dir ./data0 -shards 3
kvctl -nodes ... -shards 3 put hello world
kvctl -nodes ... -shards 3 status
```

HTTP API: `PUT /kv/{key}`, `GET /kv/{key}`, `DELETE /kv/{key}`, `POST /append/{key}`, `GET /status`. A node that is not the leader answers `503` with an `X-Leader` header pointing at the leader. `504` means the command timed out (it may or may not have been applied). Requests can carry `X-Client-Id` and `X-Sequence` headers; a retry with the same pair is executed once. Without them the server gives each request a fresh identity, so a retried request is a new command.

`-sync=false` turns fsync off (for benchmarks and process-crash tests). `-sync-raft` and `-sync-engine` control the two logs separately.

## How it is tested

About 170 test functions, roughly 6,900 lines of tests next to 4,900 lines of code. Everything below is run by `go test ./...` unless noted.

| Claim | Evidence |
|---|---|
| The WAL never replays a torn or corrupted record | Truncating the log at every byte length and flipping bytes (`TestTornTailAtEveryLength`, `TestFlippedByteStopsReplay`); batches are all-or-nothing at every cut (`TestBatchIsAllOrNothingAtEveryCut`) |
| The engine matches a simple map model | Randomised operation sequences with flushes, compactions and reopens (`TestModelWith*`, `TestScanMatches*`) |
| Crash recovery of the engine | A child process is killed mid-workload with and without fsync (`TestCrashRecovery*`); compaction is checked on the on-disk state after every step (`TestCompactionIsCrashSafeAtEveryStep`) |
| Raft safety rules | Unit tests for voting and log matching, including the "only count replicas for entries of the current term" rule from the Raft paper's Figure 8 (`TestLeaderDoesNotCommitEarlierTermEntriesByCounting`); cluster tests with partitions, dropped and delayed messages, leader crashes and whole-cluster restarts, and randomised failures (`TestRandomFailuresNeverBreakAgreement`) |
| Raft state survives a crash at any byte | `TestStorageSurvivesCutAtEveryByte` |
| A leader never counts its own copy before it is on disk | A test blocks the leader's fsync and checks that nothing commits (`TestLeaderCommitsOnlyAfterItsOwnLogIsDurable`); a follower syncs entries it already holds before acknowledging them (`TestFollowerSyncsEntriesItAlreadyHasBeforeAcknowledging`) |
| Reads are linearizable without writing to the log | The leader confirms a majority before it answers: a leader cut off from the majority cannot serve a read, a deposed leader's pending read fails, and 200 reads add no log entries (`TestLeaderCutOffFromTheMajorityCannotConfirmARead`, `TestReadPendingOnADeposedLeaderFailsInsteadOfAnswering`, `TestIsolatedLeaderDoesNotServeAStaleRead`, `TestReadsDoNotAddEntriesToTheLog`) |
| Commands run exactly once, even when replies are lost or leaders change | `TestAppendRunsOnceWhenTheReplyIsLost`, `TestLeaderCrashDuringAppendsLosesNothingAndDuplicatesNothing`, `TestChaosKeepsEveryAcknowledgedAppendExactlyOnce` |
| The cluster is linearizable under chaos | Histories recorded under partitions and crashes are fed to the checker (`TestHistoryUnderPartitionsAndCrashesIsLinearizable`, `TestShardedHistoryUnderChaosInEveryGroupIsLinearizable`) |
| The checker itself can fail | It is checked against a brute-force search on random histories, and deliberately broken stores must be rejected: stale reads from a lagging replica (`TestCheckerFlagsStaleReadsFromALaggingReplica`) and duplicate execution when retries are not recognised (`TestCheckerFlagsDuplicateExecutionWhenRetriesAreNotRecognised`) |
| Real processes survive `kill -9` | `e2e` starts three `lsmkv` processes, runs a workload, kills processes at least six times, restarts them, and checks the recorded history (`TestKillingProcessesWithSigkillNeverBreaksLinearizability`) |
| Sharding | Keys only move to a newly added shard, removing a shard only moves its own keys, plain modulo hashing is shown to move almost everything, and losing one Raft group leaves the others serving |
| Sharding works in the real server | Three `lsmkv` processes with three shards each: every shard gets its own leader and log, keys reach their owning shard, a killed node comes back and every key is still there, and a client built with a different shard count is refused instead of misplacing keys (`TestEveryShardHasItsOwnLeaderAndLogAndKeysGoToTheirOwner`, `TestShardedClusterKeepsEveryKeyWhenANodeIsKilledAndComesBack`, `TestClientWithADifferentShardCountIsRefusedInsteadOfMisplacingKeys`) |

Beyond the tests, I injected bugs by hand into the engine, Raft, the checker and the ring (one small change at a time, each of which should make some test fail). The ones that no test caught led to new tests; a few turned out to be changes that do not alter behaviour and were left out.

Also run: `go test -race` on the engine, Raft and replica packages, and the Raft and replica suites a second time with `RAFT_TEST_SYNC=1`, which makes the Raft log really fsync.

What these tests do **not** prove: `kill -9` leaves the OS page cache intact, so process-crash tests cannot show that data survives a power loss. The fsync calls are in the right places by design and the fsync-blocking tests above check the ordering, but there is no power-loss test. The `e2e` kill test runs with `-sync=false` for speed.

## Performance

Measured on one laptop: Ryzen 5 5500U, 5.6 GB RAM, Ubuntu, Intel NVMe on ext4, CPU governor `powersave`. Values are 100 bytes. In the cluster benchmarks all three nodes run on that one machine and share one disk. Numbers are medians of repeated runs; the raw `min`/`max` are printed by the tools.

The disk itself is not steady: `cmd/fsyncprobe` shows about 1,440 fsyncs/s with a 0.64 ms median, with slowdowns of roughly ten seconds to about 350-490 fsyncs/s. For that reason a before/after comparison is only meaningful when both sides are run interleaved (`scripts/compare.sh`).

### Group commit, 3-node cluster, fsync on, 32 clients

| | median ops/s | min - max over 6 interleaved rounds |
|---|---|---|
| before | 676 | 252 - 783 |
| after | 3,716 | 1,592 - 3,763 |

"After" batches the applier's engine writes into one fsync, and moves the Raft leader's fsync out of the node lock so that concurrent proposals share it. With fsync off the same cluster does about 24,000 ops/s at 32 clients and about 31,600 at 128 (p50 about 1.2 ms at 32 clients), which is the speed of the software path without durability.

### Engine against bbolt and badger (single node, 32 workers, 3 runs x 5 s)

| | ours | bbolt | bbolt with batching | badger |
|---|---|---|---|---|
| write, fsync on, 1 worker | 975 | 888 | 421 | 1,239 |
| write, fsync on, 32 workers | 13,443 | 912 | 7,718 | see note |
| write, fsync off, 32 workers | 81,866 | 17,304 | 14,320 | 83,371 |
| read, 32 workers | 548,554 | 427,371 | 385,713 | 371,364 |

- Before engine group commit, our 32-worker durable write number was 998 ops/s. Every durable write used to take the engine lock and fsync on its own.
- Badger with fsync on and 32 workers measured 1,601 ops/s in one session and 180 in the next with the same settings, so no number is quoted for it.
- The read test uses 100,000 keys of 100 bytes (about 13 MB), which fits in the page cache. It compares in-memory read paths, not disk reads, and the data was loaded differently for each store.
- A single durable writer manages about 1 ms per write on every store, which is the disk's fsync.
- The stores are designed differently: this engine appends to a sequential log, bbolt updates copy-on-write pages. Only these workloads were measured.

Reproduce: `bash scripts/bench.sh` (cluster, with fsync on and off), `bash scripts/fsync_split.sh`, `bash scripts/compare.sh BEFORE_BINARY AFTER_BINARY`, `bash bench/run.sh` (needs `cd bench && go mod tidy` once).

## Limitations

- **Reads are served by the leader only.** They use ReadIndex (a heartbeat round to a majority, no log entry), so a read costs one round trip. Followers do not serve reads, and leader leases are not implemented.
- **No snapshots or log compaction.** The Raft log only grows, and a node that rejoins replays it from the start.
- **No membership changes**, and no live resharding: the ring can be changed in the library, but data does not move.
- **The number of shards is fixed when the cluster is created.** Nodes, `kvctl` and `kvbench` must be started with the same `-shards`; a client that disagrees is refused, but changing the count of a running cluster is not supported. There are no cross-shard operations.
- **Scan is not replicated:** it reads one node's engine directly.
- **Client dedup records are never garbage collected.**
- **No pre-vote**, so a node that was cut off and comes back with a higher term can force an election.
- **Power-loss durability is argued, not tested** (see above).
- Benchmarks are from one laptop with three nodes on one disk.

See [DESIGN.md](DESIGN.md) for how the pieces fit together and why they are built the way they are.
