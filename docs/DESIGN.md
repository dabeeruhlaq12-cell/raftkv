# Design

## Shape of the code

```
            ┌───────────────────────── KvServer (server.rs) ─────────────────────────┐
 client ──► │ requests → propose / read_index        applied entries → responses     │
            │            ┌──────────────── RaftNode<KvStore> (raft.rs) ───────────┐  │
 tick ────► │            │ tick / step / propose / read_index                     │  │
 peer msg ─►│            │   → WriteOps ──► Storage::persist (fsync) ──► messages │──┼──► peers
            │            │   → Outputs (Applied, ReadReady, ...)                  │  │
            │            └────────────────────────────────────────────────────────┘  │
            └─────────────────────────────────────────────────────────────────────────┘
                  driven by the simulator (sim/) or by the TCP runtime (net.rs)
```

The Raft core does no I/O and owns no threads or timers. Each input call (`tick`, `step`, `propose`, `read_index`) mutates in-memory state, records the durable changes as a batch of `WriteOp`s, and stages outgoing messages. Before it returns, it calls `Storage::persist` on the batch and only then moves the staged messages to the outbox. That ordering is the whole crash-safety story: a vote or an acknowledgement can only leave the node after the state it depends on is on disk. A storage error panics the node (fail-stop), because continuing after a failed fsync risks acknowledging state that no longer exists.

Because the core is deterministic and I/O-free, the simulator and the TCP server drive the same code, and tests can drive a single node by injecting exact messages.

## Messages

| message | purpose |
|---|---|
| `PreVote` / `PreVoteResp` | ask "would you vote for me in term T+1?" without changing anyone's term (thesis §9.6) |
| `RequestVote` / `RequestVoteResp` | the real election |
| `Append` | entries, heartbeat and commit index; carries a heartbeat `round` |
| `AppendResp` | success with the matched index, or a rejection with a retry hint and the rejected `prev_index` |
| `InstallSnapshot` / `InstallSnapshotResp` | ship the leader's snapshot to a follower whose next entry was compacted away |

All messages carry a term. A higher term makes the receiver step down, except for pre-votes (which never change terms) and vote requests that arrive while the receiver is in a leader's lease (see below). A lower-term `Append` or `InstallSnapshot` gets a rejection carrying the newer term so the stale leader steps down.

## Elections

* **Randomized timeouts:** uniform in `[election_ticks, election_ticks + jitter)`; defaults 10 and 10 ticks, heartbeats every 2 ticks.
* **Pre-vote:** a node that times out first asks for pre-votes with its log position. Only if a majority would vote does it increment its term and campaign. A partitioned node therefore cannot inflate its term and disrupt the cluster when it returns.
* **Check-quorum:** a leader that has not heard from a majority within an election timeout steps down, so clients stop talking to it. With check-quorum on, a follower that has heard from a leader within the minimum election timeout ignores vote requests and pre-votes; this is what makes leader leases sound.
* **The timer resets only when** a node hears from its leader or grants a vote, never merely because the term changed (see bug 3 in [TESTING.md](TESTING.md#bugs-found-during-development)).
* **Vote rules:** at most one vote per term, made durable before the reply; only for candidates whose log is at least as up to date (§5.4.1).

A new leader appends a **no-op entry** in its own term. Committing it commits every earlier entry indirectly, and gives ReadIndex a current-term commit point.

## Replication

Each follower has a `Progress`: `next`, `matched`, whether a batch is in flight, the last index in that batch, when it was sent, and the highest heartbeat round acknowledged.

* At most one Append carrying entries is in flight per follower. The next batch is released by the acknowledgement that covers the current one; a batch with no answer after two heartbeat intervals is resent. Heartbeats in the meantime are empty Appends.
* A rejection carries a hint: the follower's last index + 1 if it is too short, or the first index of the conflicting term so the leader skips a whole term per round trip. The leader acts on a rejection only if it rejects its current probe point (`rejected == next - 1`), so duplicated or stale rejections cannot start parallel probe streams. The new `next` is clamped to `[matched + 1, last + 1]`.
* **Commitment:** the leader takes the majority-matched index and commits it only if that entry is from the current term (Figure 8).
* **Follower commit:** `min(leader_commit, index of the last entry in this Append)`. Using the follower's own last index instead is a classic bug (and one of the planted ones): the follower may hold stale entries beyond what the leader has vouched for.
* Followers assert that they never truncate a committed entry and that a committed entry never conflicts with the leader; the simulator turns those assertions into reported safety failures.

## Snapshots and compaction

When `applied` is `snapshot_threshold` entries past the last snapshot, the node serializes the state machine, persists the snapshot and compacts the log up to `applied`. A follower whose `next` falls at or below the leader's snapshot index gets `InstallSnapshot`. If the follower already has the snapshot's last entry with the same term, it keeps the suffix after it; otherwise it discards its log. Either way it restores the state machine and sets `commit = applied = snapshot index`. The snapshot is resent if unanswered for an election timeout.

On restart, a node loads the snapshot (if any) into the state machine and replays nothing: the log after the snapshot is reapplied as the commit index is relearned from the leader.

## Reads

* **ReadIndex (default):** the leader records its commit index, starts a new heartbeat round, and waits until a majority (counting itself) has acknowledged that round. Then it waits until it has applied up to the recorded index and serves the read locally. If the leader has not yet committed an entry in its term, reads wait for its no-op. If it loses leadership, pending reads fail with `NotLeader`.
* **Lease (optional):** when a majority acknowledges a heartbeat round, the leader holds a lease until `sent_at + lease_ticks` in its own ticks (`lease_ticks < election_ticks`), during which reads skip the round. This is sound only if no node's clock runs fast enough, relative to the leader's, to time out and elect a new leader before the lease ends, and if the leader is never paused. The simulator shows the pause case breaking it ([README](../README.md#leader-leases-versus-readindex)).
* **Through the log:** `ReadPath::Log` proposes reads as log entries. Slow, simple, used in 15% of simulation runs as a cross-check.

## Client sessions

A client first commits `Register`; the index of that entry is its client id. Writes carry `(client, seq)` and the client sends one at a time. The state machine stores the last `seq` and reply per client:

* `seq` equal to the last one: return the stored reply without applying again;
* `seq` lower: the client has moved on; reply `Stale`;
* unknown client (never registered or evicted): reply `SessionExpired`, and the client must treat its last write as having an unknown outcome.

Sessions are evicted least-recently-used by log index when there are more than `max_sessions`, which is deterministic across replicas because it depends only on the log. Reads do not need sessions.

## Storage format

`FileStorage` keeps two files:

* `wal.log`: frames of `[u32 length][u32 CRC-32][payload]`, each payload one `WriteOp` (hard state, append entries, truncate). A batch is written with one `write` and one `fdatasync`.
* `snapshot.bin`: one frame holding the snapshot, replaced atomically (write a temporary file, fsync, rename, fsync the directory).

Taking a snapshot writes the snapshot file and then rewrites the WAL to hold only the hard state and the entries after the snapshot, again via an atomic rename. Recovery reads the snapshot, replays WAL frames up to the first bad CRC or short frame, drops entries the snapshot covers, checks contiguity, and truncates the torn tail. A crash between the snapshot write and the WAL rewrite recovers correctly because recovery normalizes against the snapshot. Tests cut the WAL at every byte offset and simulate that crash.

## Wire format

Hand-written and dependency-free: LEB128 varints, length-prefixed byte strings, one-byte enum tags. Decoding is bounds-checked and rejects trailing bytes, overlong varints and lengths beyond the buffer or 256 MiB; a fuzz-style test feeds it 20,000 mutated and random inputs. The simulator round-trips every message through the codec.

## The TCP runtime

One event-loop thread owns the `KvServer`. A ticker thread, an accept thread, a reader thread per connection and a writer thread per peer feed it through one channel. Connections start with a hello frame saying "peer N" or "client". Peer writers connect lazily, back off for 100 ms after a failed connect, and drop messages when their queue is full rather than block the event loop; Raft tolerates the loss. The client library follows `NotLeader` hints, rotates through servers on errors, and retries writes with the same sequence number.
