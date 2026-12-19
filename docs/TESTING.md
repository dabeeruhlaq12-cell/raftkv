# Testing raftkv

This document describes how raftkv is tested, what the tests check, what they found, and where they stop. The headline numbers are in the [README](../README.md#results).

## Layers

| layer | where | what it covers |
|---|---|---|
| Unit tests | `src/*.rs` | codec round trips and fuzzing (20,000 mutated or random frames must decode or fail cleanly, never panic), varint edge cases, CRC, the log, the WAL (every truncation offset of a torn tail), crash between snapshot write and WAL rewrite, session deduplication and eviction, snapshot round trips, the checker against hand-built histories and against brute force on 4,000 random histories |
| Protocol scenarios | `tests/raft_scenarios.rs` | single rules pinned down by injecting exact messages: vote durability across restarts, Figure 8, the up-to-date check, commit bounded by the last new entry, follower truncation; small in-memory clusters for snapshot catch-up, check-quorum step-down with failing reads, pre-vote non-disruption, lease reads, full-cluster restart from disk |
| Simulation | `tests/sim.rs`, `raftkv-sim` | randomized fault schedules over whole clusters, with invariants, liveness and linearizability checks |
| Real processes | `tests/cluster.rs` | three `raftkv-server` processes over TCP with file storage: kill the leader, keep writing, restart it, check it catches up by snapshot and that every acknowledged write is there |

## The simulator

### Determinism

A run is a function of its `SimConfig`, and `SimConfig::from_seed(seed)` derives everything from one `u64`. All randomness flows from one xoshiro256** generator; nodes get forked streams for election timeouts. Events sit in a `BTreeMap<(time, sequence), Event>`, so ties break by insertion order. No `HashMap` is iterated anywhere on the simulated path. `tests/sim.rs` asserts that two runs of the same seed have the same event hash and the same client history, and that different seeds differ.

### What runs

* **Servers:** the production `KvServer` (Raft core + key-value state machine + request handling) over `MemStorage`, an in-memory disk whose contents survive crashes.
* **Network:** every message gets a delay of 0.2–3 ms, with optional spikes of 5–150 ms (which reorders messages), loss, and duplication. Every message is encoded and decoded through the real wire codec on the way. Partitions are a directed `blocked[a][b]` matrix, checked both at send and at delivery. Client links lose and delay messages but are never partitioned, so clients can keep talking to a deposed leader, which is what exposes stale reads.
* **Clocks:** each node ticks every `tick / rate` of real time; the nemesis changes per-node rates.
* **Clients:** each registers a session, then loops: pick a key and an operation (40% get, 20% put, 25% append, 5% delete, 10% CAS), send it to the node it believes is leader, follow `NotLeader` hints, and on timeout or `Retry` resend *the same request with the same sequence number* to another node until it gets an answer. Values are unique (`"<client>.<counter>;"`), so appends make duplicated or lost writes visible.

### The nemesis

Actions are chosen at random every 75–1,200 ms during the chaos phase (5–20 s):

| fault | variants |
|---|---|
| crash | random node, the current leader; volatile state is lost, the disk is kept |
| restart | bring back a random crashed node |
| bounce | crash and restart within 30 ms, sometimes followed by another action shortly after |
| crash points | right after a node changes its durable term or vote, crash it with 10% probability and restart it 1 µs–20 ms later, often before its in-flight messages arrive |
| partition | random split, isolate the leader, "bridge" (two halves that only meet at one node), one-way link loss, heal |
| network | loss 0–30%, duplication 0–5%, delay spikes 0–20% of messages |
| pause | stop a node (often the leader) for 50 ms – 2 s; its events queue up and are delivered when it resumes; it does not tick while paused |
| clock drift | set a node's clock rate within ±`max_drift` (default ±10%) |

Each seed also varies the configuration: 3 or 5 nodes, pre-vote on or off, check-quorum on or off, Append batches of 1, 3 or 32 entries, election-timeout randomization of 2, 3 or 10 ticks, snapshot thresholds of 8, 25, 100, 400 entries or never, a tight session table in 20% of runs, and reads through the log instead of ReadIndex in 15% of runs.

After the chaos phase every fault is healed (partitions removed, network clean, pauses ended, crashed nodes restarted) and the run continues for 6 s.

### What is checked

On every event:

* **Election safety:** at most one leader per term, across the whole run.
* **State-machine safety:** if two nodes apply an entry at the same index, it is the same entry (same term and content digest). Snapshot installs are checked against the entries already applied at that index.
* **Apply order:** each node applies indexes contiguously (restarting from its snapshot after a crash).
* **The core's own assertions:** never truncate a committed entry, never see a committed entry conflict with the leader, never accept a second leader in one term. A panic is caught and reported as a safety failure with its seed.
* **Event storms:** more than 3 million events or 500,000 queued events in one run is reported as a liveness failure.

After healing:

* **Liveness:** something must complete after the heal, and no client operation may stay pending for more than 4 s after it.

At the end:

* **Linearizability** of the full client history, per key, with a budget of 20 million search steps per key. An inconclusive search counts as a failure, so the checker can never pass a run by giving up.

### The linearizability checker

`check.rs` implements the Wing & Gong backtracking search with Lowe's memoization of `(set of linearized operations, state)`, the algorithm used by Porcupine and Knossos. Histories are split by key, since linearizability is compositional. The model is a single register with get, put, append, delete and CAS.

* Every history event gets a unique timestamp from a global counter, so real-time order is exact.
* Operations whose outcome is unknown get an infinite return time, so they may take effect at any point after their invocation or not at all. Unknown reads constrain nothing and are dropped. Unknown CAS is modelled deterministically: wherever it is placed, it succeeds if and only if the value matches.
* When a history is not linearizable, the report shows the longest valid linearization found and the operations that could not be placed, with the overlapping operations for context.
* A unit test generates 4,000 random histories of up to 7 operations, half of them linearizable, and checks that the search agrees with an exhaustive brute-force checker on every one.

## Planted bugs

`Mutation` (in the Raft core) and `Bug` (in the simulator) switch on seven known classes of bug. They exist only to show that the tests can fail. `raftkv-sim --mutations --seeds 0..1000` produced the table in the README. Notes on how each was caught:

* **`no-session-dedup`:** a retried append applies twice, and a later read shows the value twice. Caught by the checker in 77% of runs.
* **`no-up-to-date-check`:** a node missing committed entries wins an election and overwrites them on a follower; the follower's assertion fires.
* **`follower-commit-past-last-new`:** a follower uses its own last index instead of the last entry the leader sent when advancing its commit index, so it can commit and apply an entry from a stale term that the leader then overwrites. Caught by state-machine safety.
* **`lying-fsync`:** the disk persists only every third batch. After a crash, a node has forgotten votes or entries it acknowledged. Caught either as two different entries applied at one index, or as an endless replication loop: the leader believes the follower has entries the follower no longer has.
* **`read-without-quorum`:** the leader answers reads without a heartbeat round. Caught by the checker when an isolated old leader serves a read after a new leader accepted a write.
* **`vote-not-persisted`:** caught only about once in 500 runs, and only after the nemesis gained crash points and narrow timeout randomization. The direct test in `tests/raft_scenarios.rs` catches it every time.
* **`commit-prior-term-by-count`:** not caught by random simulation in any of 1,000+ runs. The no-op a new leader appends almost always gets acknowledged together with the old entries, so the buggy rule never applies, and even when it does, the old entry must later be overwritten. The scenario test sets up exactly that state and checks the commit decision.

## Bugs found during development

These are the real defects the simulator found in this code. Each was found by a seed sweep, replayed with `--seed N --trace`, fixed, and the seed kept passing afterwards.

### 1. Crash on a rejected pre-vote with a higher term (seed 0)

A pre-vote rejection carries the responder's term. When that term was higher than ours, the generic handler stepped down to it, then fell through to a `match` arm marked `unreachable!()` for pre-vote messages. The panic surfaced as a safety failure in the first seed of the first sweep. Fix: after stepping down, a rejected pre-vote response needs no further handling.

### 2. Replication storm (seed 60, with `vote-not-persisted` on)

Symptom: a run stalled; a stack sample showed the event queue growing. The trace showed the same 1-entry Appends and acknowledgements repeating thousands of times within a millisecond. Cause: every success response, including stale and duplicated ones, cleared the per-peer "Append in flight" flag and released another Append; every rejection did the same; and every heartbeat resent the in-flight batch. With 1-entry batches, a follower far behind, and duplicated messages, each heartbeat added a new self-sustaining stream. The run reached 3 million events in 14 simulated seconds.

Fix: each peer tracks the last index of the batch in flight and when it was sent. Only an acknowledgement covering that batch releases the next one; rejections carry the `prev_index` they rejected, and the leader ignores any that do not refer to its current probe point; heartbeats send an empty Append while a batch is in flight, and the batch is resent only after two heartbeat intervals without an answer. The simulator also gained an explicit event-storm check so this class of bug fails fast instead of hanging.

### 3. Election livelock under clock drift (seed 431, leases on, drift ±30%)

Symptom: no operation completed in the 6 s after healing. The trace showed term numbers climbing past 150 with every vote rejected. Cause: `become_follower` reset the election timer whenever a node stepped down to a higher term, including when it stepped down because of a vote request it then *rejected*. One node had a stale log and a clock running 24% fast. It always timed out first, so it kept starting elections it could never win, and each of its vote requests reset everyone else's timer, so no one who could win ever stood. Pre-vote masks this (the doomed candidate never gets past the pre-vote), which is why it surfaced only in a seed with pre-vote off.

Fix: follow Figure 2 exactly. The timer resets only when hearing from the current leader or granting a vote, never just because the term changed.

### 4. Checker blow-up from session thrash (seeds 256, 292, 340)

This one was in the test harness. A "tight session table" profile used 4 sessions for up to 7 clients, so registrations constantly evicted each other's sessions, and up to 733 operations per run ended with unknown outcomes. Unknown appends can be placed anywhere, and the search ran out of budget after 3 GB of memory. The fix was to size the tight table at the number of clients, which still exercises eviction (retried registrations create extra sessions) without making most outcomes unknowable. The rule that an inconclusive check counts as a failure stayed, so the harness can never pass a run by giving up.

### A known property, reproduced

With election-timeout randomization switched off (`election_jitter = 1`), seed 892 livelocked: all nodes timed out in lockstep, split the vote, and repeated, for 206 terms. This is exactly why Raft randomizes timeouts (§5.2). The sweep now always keeps some randomization (2, 3 or 10 ticks), but it deliberately includes very narrow ranges because they make split votes, and therefore election bugs, much more likely.

## Reproducing a failure

```console
$ raftkv-sim --seed 104 --lease --drift 0.02
seed    104  FAIL  Linearizability: NOT linearizable on key "k0":
  the longest valid linearization covers 698 of 2734 operations; these could not be placed (earliest first):
    client   7  [    1386,     1391]  get => "3.88;5.86;"
    ...
$ raftkv-sim --seed 104 --lease --drift 0.02 --trace > trace.txt   # last 20,000 events
```

The trace starts with the run's configuration and logs every nemesis action, leader election, message delivery and client request and response with its simulated time.

## What these tests do not show

* **Absence of bugs.** 10,000 passing seeds is strong evidence against common failure modes under the modelled faults, and the planted-bug table shows that it is also blind to some bugs (Figure 8 above).
* **Faults outside the model:** disk corruption other than torn WAL tails, partial writes inside a batch, misdirected writes, clock jumps (as opposed to rate drift), asymmetric client partitions, Byzantine nodes.
* **The TCP runtime** is covered by one end-to-end test, not by the simulator. The simulator drives `KvServer` directly, so connection handling, framing over real sockets and the peer queues in `net.rs` are not fault-tested.
* **Performance under load.** Nothing here measures throughput under faults.
