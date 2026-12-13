# Design notes

How the pieces fit together, why they are built this way, and which test covers each claim. Test names are in `code font`.

## 1. The write path, end to end

```
client -> httpapi -> Replica.Execute -> Raft.Propose -> append to the leader's log
                                                     -> send to followers (in parallel with the leader's own fsync)
         followers: fsync the entries, then acknowledge
         leader: entry is committed once a majority has it on disk (the leader counts itself only after its fsync)
         every node: applier takes committed entries, runs them, writes ONE engine batch per command
         leader: the waiting client call returns after the engine log is fsynced
```

Two logs are fsynced, and each fsync has a reason:

1. **Raft log** (`raft/storage.go`): an entry must be on disk on a majority before it counts as committed.
2. **Engine WAL** (`wal`): the state machine's own data. It is synced before the client gets its answer.

The applied index and the client record are written in the same atomic batch as the command's data, so there is no point at which a command is half applied.

## 2. Storage engine

**Layout.** Writes go to the WAL, then into a skiplist memtable (4 MiB by default). When the memtable is full it is frozen, a new log starts, and a background goroutine writes the frozen table out as an SSTable (4 KiB blocks, an index, a 1% bloom filter). Reads check the memtable, the frozen memtable, then tables from newest to oldest; the bloom filter skips tables that cannot contain the key.

**Atomic batches.** The WAL has a batch record type: several puts and deletes in one checksummed record, applied all or nothing on replay (`TestBatchIsAllOrNothingAtEveryCut`). The replica needs this: see section 4.

**Compaction.** Size-tiered: when several tables of similar size exist (default trigger: 4), they are merged into one. A tombstone is only dropped when the oldest table takes part in the merge, otherwise an older value in a table outside the merge would come back (`TestTombstonesAreDroppedOnlyWhenTheOldestTableTakesPart`). The merged table is written to a temporary file and then renamed over the oldest input (an atomic replace that keeps the oldest input's file number); the other inputs are deleted one by one afterwards. At any crash point the directory holds either the old tables, or the merged table plus some leftover inputs that only repeat data the merged table already has (`TestCompactionIsCrashSafeAtEveryStep` reopens the on-disk state after each step and compares it with a model).

**Group commit.** With fsync on, `Put`, `Delete` and `Write` join a queue. The writer at the front takes everything waiting (up to 256), appends it all to the log, calls fsync once, and only then applies it to the memtable and wakes the others. Consequences worth knowing:
- A write becomes visible to readers only once it is durable.
- If one write in a group is rejected (for example it is too large), the others in the group are not affected (`TestOneTooLargeWriteDoesNotFailItsGroup`).
- Log rotation fsyncs the old log before it is frozen. Without this, a write that was acknowledged after a batched fsync of the new log could still sit unsynced in the old one.
- With fsync off, the old direct path is used so there is no queueing cost.

The replica uses a different path (`WriteUnsynced` followed by one `SyncLog` per batch of applied commands) because it batches at its own layer.

## 3. Raft

Written from the paper (Ongaro and Ousterhout) with these specifics.

- **Persistence.** `currentTerm` and `votedFor` are saved and fsynced before replying to a vote or adopting a new term (`TestVoteIsRememberedAcrossRestart`). The log lives in the same WAL, with a delete record meaning "truncate from here" (`TestStorageSurvivesCutAtEveryByte`).
- **Elections.** Heartbeat 50 ms, election timeout random in 300-600 ms. A new leader appends a no-op entry so it can commit entries from earlier terms (`TestNewLeaderCommitsEarlierEntriesOnItsOwn`).
- **Commit rule.** A leader only advances the commit index by counting replicas for an entry of its own term; older entries are committed indirectly (`TestLeaderDoesNotCommitEarlierTermEntriesByCounting`, `TestCurrentTermEntryOnMajorityCommitsEverythingBeforeIt`).
- **Replication.** Per-follower `nextIndex`/`matchIndex`, batches of up to 256 entries, and on a mismatch the follower returns a conflict hint (index and term) so the leader backs up by term instead of one entry at a time.
- **Leader fsync.** The leader appends to its log and starts replicating immediately. A separate goroutine fsyncs the log (one fsync covers every entry appended while the previous fsync was running) and only then sets the leader's own `matchIndex` and re-evaluates the commit index. The effect is a group commit for proposals, and the node lock is not held during the fsync, so heartbeats are not blocked by a slow disk. `syncedIndex` tracks how much of the log is known to be on disk; `becomeLeader` starts from it rather than from the end of the log. A test blocks the fsync and checks that nothing commits (`TestLeaderCommitsOnlyAfterItsOwnLogIsDurable`).
- **Follower fsync.** A follower fsyncs before it replies success. This includes the case where every entry in the request is already in its log: if some of them are not yet synced (a former leader's tail), it syncs them first (`TestFollowerSyncsEntriesItAlreadyHasBeforeAcknowledging`). This was found while writing the leader change above.
- **Transport.** An interface with two implementations: a simulated network that can partition, drop and delay messages (used by most tests), and `net/rpc` over TCP with per-call timeouts and reconnects (`TestElectionAndReplicationOverRealSockets`, `TestKilledNodeRejoinsOverSocketsAndCatchesUp`).

## 4. Exactly-once commands

A client that times out cannot know whether its command ran. So each command carries a client id and a sequence number. The state machine stores, per client, the last sequence number and its result, in the same engine batch as the command's effects. When a command arrives:

- sequence equal to the stored one: return the stored result without running it again;
- sequence lower: it is an old duplicate, ignore it;
- otherwise run it, and write data, client record and applied index in one batch.

Because it is one atomic batch, a crash cannot leave the data changed but the client record not updated. Originally these were three separate engine writes, and reasoning about a crash between them showed an `Append` could be applied twice after restart; that is why the WAL batch record exists (`TestAppendRunsOnceWhenTheReplyIsLost`, `TestRestartedClusterDoesNotApplyOldEntriesAgain`).

A client call waits on the log index it was given. If a different command is committed at that index (the leader was replaced), the call returns "not leader" rather than reporting success (`TestIsolatedLeaderNeverReportsSuccessForAnOverwrittenCommand`). The `Clerk` retries across nodes with the same identity.

## 5. Reads

Reads use ReadIndex and do not touch the log. A `Get` on the leader goes through these steps (`Node.ReadIndex`, then `Replica.read`):

1. The leader refuses unless it has committed an entry of its own term (the no-op it appends on election). Before that, its commit index can be behind what the previous leader already committed.
2. It gives the read a sequence number and makes sure every follower receives an AppendEntries that was built after that number was taken. A reply from a follower, even a "log does not match" reply, proves the follower still accepted this leader in this term. Replies to requests built before the read do not count.
3. Once a majority (the leader counts itself) has answered, the leader takes its commit index as the read index.
4. The replica waits until its state machine has applied up to the read index, then reads its own engine.

If the node hears about a higher term while a read is waiting, the read fails with "not leader" and the client retries elsewhere. A leader that is cut off from the majority never gets its confirmations, so its reads time out instead of returning stale data (`TestLeaderCutOffFromTheMajorityCannotConfirmARead`, `TestIsolatedLeaderDoesNotServeAStaleRead`, `TestReadPendingOnADeposedLeaderFailsInsteadOfAnswering`). Reads that arrive while a heartbeat round is in flight share the next round, so many concurrent reads cost a few heartbeats, not one fsync each (`TestReadsDoNotAddEntriesToTheLog`).

Leader leases are not used: they need bounded clock drift, and ReadIndex does not. A read still costs one network round trip to a majority. Reads are no longer recorded in the per-client table, because repeating a read is harmless.

Not covered by a test of its own: the rule in step 1 (the term's first commit) and the rule that replies to older requests do not count. The linearizability tests under partitions and crashes now run their reads through this path, but I have not built a test that fails when either rule is removed.

## 6. Sharding

`ring` is an immutable consistent-hash ring with virtual nodes (FNV-1a with a finalizer to spread keys evenly). `Router` maps a key to a shard; each shard is its own Raft group, and the router sends the command to the group that owns the key through that group's `Clerk`. Tests check that adding a shard only moves keys to the new shard, removing a shard only moves its own keys, plain `hash % n` moves almost everything, and that losing a whole group leaves the other groups serving. 

In the server, `lsmkv -shards N` starts N replicas per node, one per shard name (`shard-0` to `shard-N-1`, built by `ring.Standard(N)`). Each shard has its own Raft log, engine and data directory (`<dir>/shard-K`). All shards of a node share one Raft TCP port: the RPC service name is the shard name, so a message for `shard-2` reaches that shard's Raft node and no other (`TestOneListenerKeepsGroupsApart`). They also share one HTTP port: the handler hashes the key, finds the owning shard and runs the command on the local replica of that shard. A node that is not the leader of that shard answers 503 with the leader address of that shard.

The client side builds the same ring and keeps one `Clerk` per shard, so each shard has its own leader hint. This matters because the leaders of different shards sit on different nodes, and one shared hint would bounce between them. Every request carries the shard the client chose in `X-Shard`. If the server's ring disagrees (different `-shards`), it answers 421 and the client stops with `ErrWrongShard` instead of retrying, so a misconfigured client cannot put keys on the wrong shard (`TestClientWithADifferentShardCountIsRefusedInsteadOfMisplacingKeys`). `/status?shard=NAME` reports one shard; without the parameter it reports `shard-0`.

Not done: changing the number of shards of a running cluster (data would have to move between groups), and operations that span shards. The effect of more shards on throughput on one machine with one disk is inconclusive: `scripts/shards.sh` showed three shards ahead in one session and behind in another, because the disk's fsync speed changed between runs.

## 7. How correctness is checked

The `linear` package records a history (each operation's call time, return time, arguments and result) and searches for an order of operations that is consistent with real time and with a sequential model of the store. It follows Wing and Gong, with Lowe's memoisation, and checks each key independently, which is valid because operations on different keys do not interact. An operation that never returned may or may not have taken effect, and the search allows both.

A checker that always says yes proves nothing, so:
- it is compared with a brute-force search on random histories (`TestFastCheckerAgreesWithBruteForceOnRandomHistories`);
- it has hand-written histories it must accept or reject (`TestReadOfAnOldValueAfterANewWriteFinishedIsRejected` and others);
- two deliberately broken stores must be rejected: one that serves reads from a lagging replica, and one that does not recognise retries and so runs commands twice.

The same checker then runs on histories from the real cluster under partitions, crashes and restarts, and from the real processes killed with `SIGKILL`.

## 8. Failure scenarios

| Situation | Behaviour | Test |
|---|---|---|
| Leader crashes | A new leader is elected; the old one catches up when it returns | `TestLeaderCrashElectsNewLeaderAndOldOneCatchesUp` |
| Leader loses its majority | It cannot commit; after the partition heals the cluster agrees | `TestLeaderCutOffFromMajorityCannotCommit`, `TestNoProgressWithoutMajorityThenRecovers` |
| Reply to the client is lost | Retry returns the stored result, the command ran once | `TestAppendRunsOnceWhenTheReplyIsLost` |
| Messages dropped or delayed | Logs still agree | `TestUnreliableNetworkStillAgrees` |
| Whole cluster restarts | Committed entries are still there | `TestWholeClusterRestartKeepsCommittedEntries` |
| Process killed with SIGKILL | History stays linearizable | `TestKillingProcessesWithSigkillNeverBreaksLinearizability` |
| Torn write at the end of a log | The partial record is dropped, earlier records are intact | `TestTornTailAtEveryLength`, `TestEngineStateIsConsistentAfterACrashAtAnyByte` |
| Crash during compaction | Either the old or the new set of tables is read | `TestCompactionIsCrashSafeAtEveryStep` |
| A whole shard is lost | Other shards keep working | `TestLosingAGroupLeavesTheOtherGroupsWorking` |
| Power loss | Not tested, see below | |

## 9. Problems found by testing and measuring

These changed the code and are worth being able to explain.

1. **Three engine writes per command** (data, client record, applied index) could leave an `Append` applied twice after a crash in between. Fixed with the atomic WAL batch.
2. **Test bugs that looked like product bugs:** reusing a client id reset its sequence and made the dedup logic return stale results; an assertion assumed an old leader's proposal could not commit later, but it can. Both were fixed in the tests, and the second is a reminder that "acknowledged to nobody" does not mean "never applied".
3. **A data race in the TCP transport** reading a reply after a timeout. The call now returns a zero value on error.
4. **The Raft `Sync` ignored the sync setting.** With fsync "off", the Raft log still fsynced on every entry, and in fsync-on mode the WAL also fsynced on each append and again on the explicit sync. Found because a profile of an "fsync off" cluster showed `Fsync` on the follower. Fixing it changed the no-fsync throughput of the cluster from about 950 to about 24,000 ops/s.
5. **The leader held its lock during fsync.** Moved to a separate goroutine (section 3), which also showed the follower hole described there.
6. **Batching without per-write fsync needs a sync at log rotation** (section 2).
7. **The disk is a noisy instrument.** Early benchmark runs differed by 3x for the same code. `fsyncprobe` showed the disk's own fsync rate dropping for ten-second stretches. Benchmarks now use repeated runs, medians and interleaved comparisons.

## 10. Power loss, and what is not done

The ordering of fsyncs follows the rules above, and tests block an fsync to check that a leader does not commit ahead of its own disk. But there is no test that cuts power, and a process kill does not drop the page cache, so durability across power loss is a design argument here, not a measured fact.

Not done, in the order I would do them: snapshots and Raft log compaction, moving data when the number of shards changes, membership changes, pre-vote, garbage collection of client records, and a block cache for the engine.
