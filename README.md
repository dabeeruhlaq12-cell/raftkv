# raftkv

[![CI](https://github.com/dabeeruhlaq12-cell/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/dabeeruhlaq12-cell/raftkv/actions/workflows/ci.yml)

A replicated key-value store built on Raft, written in Rust with no dependencies, and tested the way distributed systems should be: a **deterministic simulator** that runs whole clusters through crashes, partitions, message loss and reordering, process pauses and clock drift, plus a **linearizability checker** that verifies every client-observed result.

It is a learning-grade but carefully engineered implementation (about 6,000 lines plus tests). The interesting part is less the Raft code than the evidence around it: what was tested, what the tests found, and what they would have missed.

```console
$ raftkv-sim --seeds 0..10000 --quiet
10000 of 10000 seeds passed, 23831172 client ops checked, 71.5s
```

## What's in it

| | |
|---|---|
| **Consensus** ([`src/raft.rs`](src/raft.rs)) | Leader election with randomized timeouts, **pre-vote** and **check-quorum**; log replication with conflict-term back-off and per-peer flow control; commitment restricted to current-term entries (Figure 8); **snapshots**, log compaction and InstallSnapshot; **ReadIndex** reads and optional **leader leases**. Sans-IO: a pure state machine driven by `tick`, `step`, `propose`, `read_index`. |
| **Storage** ([`src/storage.rs`](src/storage.rs)) | CRC-framed write-ahead log with fsync before any message leaves the node, atomic snapshot replacement, and torn-tail recovery (tested by cutting the WAL at every byte offset). |
| **Key-value layer** ([`src/kv.rs`](src/kv.rs), [`src/server.rs`](src/server.rs)) | Get, put, append, delete and compare-and-set. **Client sessions** (Raft thesis §6.3) give exactly-once writes across retries and leader changes, with deterministic session eviction. |
| **Simulator** ([`src/sim/`](src/sim/mod.rs)) | One thread, one seed, a virtual clock, and a nemesis that injects faults while clients run a random workload. Safety invariants are checked on every event; liveness is checked after faults heal; the whole history is checked for linearizability. Any failure replays exactly from its seed. |
| **Checker** ([`src/check.rs`](src/check.rs)) | Wing & Gong search with Lowe's memoization (the Porcupine / Knossos algorithm), per-key decomposition, and correct handling of operations whose outcome the client never learned. Cross-checked against a brute-force checker on 4,000 random histories. |
| **Runtime** ([`src/net.rs`](src/net.rs)) | A threaded TCP server (`raftkv-server`) and client (`raftkv`) that run the exact same `KvServer` code the simulator tests. |

## Quick start

```console
$ cargo build --release
$ C=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
$ for i in 1 2 3; do ./target/release/raftkv-server --id $i --cluster $C --data data$i & done

$ ./target/release/raftkv --cluster $C put greeting hello
OK
$ ./target/release/raftkv --cluster $C append greeting " world"
OK
$ ./target/release/raftkv --cluster $C get greeting
hello world
$ ./target/release/raftkv --cluster $C cas greeting x y
FAILED (current: hello world)
$ ./target/release/raftkv --cluster $C status
node 1: Follower term 1 leader Some(2) commit 6 applied 6 last 7 snapshot 0
node 2: Leader term 1 leader Some(2) commit 7 applied 7 last 7 snapshot 0
node 3: Follower term 1 leader Some(2) commit 6 applied 6 last 7 snapshot 0
```

Kill the leader and the cluster keeps going; restart it and it catches up from its disk and the new leader (by snapshot if it is far behind). [`tests/cluster.rs`](tests/cluster.rs) does exactly this with three real processes.

Run the simulator:

```console
$ cargo run --release --bin raftkv-sim -- --seeds 0..1000           # sweep seeds
$ cargo run --release --bin raftkv-sim -- --seed 104 --lease --drift 0.02 --trace  # replay a stale lease read
$ cargo run --release --bin raftkv-sim -- --mutations --seeds 0..1000 # how many planted bugs are caught
```

## Results

All numbers come from the commands shown, on a 4-vCPU Linux container. Runs are deterministic, so the same seed range gives the same result anywhere.

### The simulator, on the shipped code

`raftkv-sim --seeds 0..10000`: **10,000 of 10,000 seeds pass**, covering 23.8 million client operations, each checked for linearizability. Each seed draws its own cluster size (3 or 5), workload (3–7 clients, 1–5 keys), fault schedule, snapshot threshold (or none), Append batch size (1, 3 or 32), election-timeout randomization, and whether pre-vote and check-quorum are on. A typical run has 5–15 elections, a handful each of crashes, partitions and pauses, dozens of snapshot installs and 10,000–50,000 messages, of which a few percent are dropped or duplicated.

### Does it catch bugs? Planted-bug ("mutation") testing

A test suite that passes proves little unless it can fail. Seven known Raft bugs can be switched on in the code; this table is `raftkv-sim --mutations --seeds 0..1000`:

| planted bug | what it breaks | caught in 1,000 seeds | first seed | caught by |
|---|---|---|---|---|
| `no-session-dedup` | retried writes apply twice | 768 (76.8%) | 0 | linearizability checker |
| `no-up-to-date-check` | votes go to candidates missing committed entries | 529 (52.9%) | 4 | safety assertion: committed entry conflicts with leader |
| `follower-commit-past-last-new` | follower commits entries the leader never vouched for | 233 (23.3%) | 10 | state-machine safety: two nodes applied different entries at one index |
| `lying-fsync` | disk acknowledges writes it then loses on crash | 158 (15.8%) | 5 | state-machine safety, or an endless replication loop with a follower that "forgot" acknowledged entries |
| `read-without-quorum` | leader serves reads without confirming it is still leader | 69 (6.9%) | 1 | linearizability checker (stale read) |
| `vote-not-persisted` | a node can vote twice in one term after a restart | 2 (0.2%) | 369 | election safety: two leaders in term 1 |
| `commit-prior-term-by-count` | Raft Figure 8: commit an old-term entry by counting replicas | 0 | – | not by random simulation; by `tests/raft_scenarios.rs` |

How to read it: a high rate means almost any fault schedule exposes the bug; a low rate means it needs a specific interleaving, and the deterministic seed lets you replay one. Two bugs deserve a comment:

* **Unpersisted votes** only break safety if a node votes, crashes and restarts within the same election, while a second candidate is still asking. Random faults almost never line that up; the simulator found it only after gaining *crash points* (crash a node right after it makes a term or vote durable, sometimes restarting before in-flight messages land) and narrow election-timeout randomization (to make split votes common). Even then it is about 1 seed in 500, so it is also pinned by a direct test in [`tests/raft_scenarios.rs`](tests/raft_scenarios.rs).
* **Committing earlier-term entries by counting replicas** (Raft's Figure 8) was not caught in any random run. Because each new leader immediately appends a no-op in its own term, the buggy rule only fires when the leader learns that a majority holds an old entry *before* learning about the no-op, and then the old entry must also be overwritten later. The bug is real (the scenario test shows the leader committing the old entry), but random testing is the wrong tool for it. This is the honest limit of the approach.

### Leader leases versus ReadIndex

Reads default to **ReadIndex**: before answering, the leader confirms with a quorum heartbeat that it is still the leader. **Leases** skip that round trip by trusting clocks. The simulator shows exactly when that trust is misplaced:

| read mode | faults | seeds | failures |
|---|---|---|---|
| ReadIndex | all faults (incl. pauses, ±10% drift) | 10,000 | **0** |
| Lease | clock drift ±10%, no pauses | 2,000 | 0 |
| Lease | clock drift ±80%, no pauses | 2,000 | 0 |
| Lease | **process pauses**, ±2% drift | 2,000 | **32 (1.6%) stale reads** |

A paused leader does not tick, so when it wakes its lease still looks valid even though a new leader has been elected and has accepted writes; the checker flags the resulting stale reads (`raftkv-sim --lease --drift 0.02 --seed 104` replays one). Drift alone did not produce a violation in these runs, even at ±80%: the unsafe window needs a slow-clocked leader isolated right after a heartbeat *and* a fast-clocked majority electing a new leader within the remaining lease. That window exists in theory, which is why ReadIndex is the default.

### Bugs the simulator found in this code

These were real defects found during development, each reproduced from a seed, fixed, and then kept as regression seeds. Details in [docs/TESTING.md](docs/TESTING.md#bugs-found-during-development).

1. **Crash on a rejected pre-vote carrying a higher term.** The handler stepped down to the new term and then hit an `unreachable!()`. Found by the very first seed.
2. **Replication storm.** Every acknowledgement, including stale and duplicated ones, released another Append, and every heartbeat started a new stream. With 1-entry batches and duplicated messages, one run reached 3 million events in 14 simulated seconds. Fixed with per-peer in-flight tracking and by ignoring rejections that don't refer to the current probe point.
3. **Election livelock under clock drift.** Stepping down to a higher term reset the election timer. A node with a stale log and a fast clock kept timing out first, bumping the term and resetting everyone else's timer, so nobody else ever stood for election: over 150 terms and no leader for the last 6 simulated seconds. Raft's Figure 2 only resets the timer when hearing from a leader or granting a vote; the code now does exactly that.
4. **A harness bug, not a Raft bug:** with a session table smaller than the number of clients, sessions thrashed, hundreds of operations ended with unknown outcomes, and the linearizability search blew up to 3 GB. The fix was a saner workload; the policy that an inconclusive check counts as a failure stayed.

The simulator also reproduced a known Raft property: with election-timeout randomization switched off, elections livelock forever (seed 892 of an early sweep: 206 terms, no leader). The sweep now keeps some randomization in every run.

## How the testing works

```
           seed ──► Rng ──┬──► nemesis: crash / restart / bounce / crash points
                          │             partitions (split, isolate leader, bridge, one-way)
                          │             loss, duplication, delay spikes (reordering)
                          │             process pauses, per-node clock rates
                          ├──► network: delays, drops, duplicates; every message round-trips the codec
                          ├──► clients: register, then random get / put / append / delete / CAS,
                          │             retrying with the same sequence number until answered
                          └──► nodes:   KvServer = RaftNode + KvStore over a simulated disk
                                          │
     on every event:  election safety, state-machine safety, apply order, Raft's own assertions
     after healing:   every pending operation must finish within 4s (liveness)
     at the end:      the whole client history must be linearizable
```

* **Determinism.** Everything runs on one thread against a virtual clock with a single seeded RNG, and the code avoids hash-ordered iteration. A test asserts that the same seed produces the same event hash and history. `--trace` prints the last 20,000 events of a run.
* **Faults are applied to the real code.** The simulator drives the same `KvServer` that the TCP server runs, with an in-memory disk that survives crashes (or, as a planted bug, lies about fsync).
* **Linearizability is checked on what clients saw**, not on internal state. Writes carry a session and sequence number and are retried until answered, so a write applied twice (or zero times after reporting success) shows up as an impossible history. Values are unique strings, and appends make any duplicate visible.
* **Operations with unknown outcomes** (session expired, or still pending at the end) are given an infinite completion time, so the checker may place them anywhere after they started, including "never happened".

See [docs/TESTING.md](docs/TESTING.md) for the invariants, the fault model and the full method, and [docs/DESIGN.md](docs/DESIGN.md) for the protocol details.

## Performance

Not the goal, but for scale: on loopback with three local processes, the CLI's `bench 500` does about 2,000 sequential, fsync'd puts per second with a median latency of 0.44 ms and a p99 of 1.7 ms. Numbers depend heavily on the disk's fsync latency. The simulator runs about 140 seeds per second on 4 cores.

## Known limits

* **No membership changes.** The cluster is fixed at startup. Joint consensus or single-server changes are the obvious next step.
* **Snapshots are sent in one message** and built synchronously from the whole state machine; fine for small data sets, not for large ones.
* **No leadership transfer, no batching of client requests beyond the Append batch, no pipelining:** one Append with entries is in flight per follower.
* **The TCP runtime is minimal:** no TLS or authentication, thread-per-connection, and peer messages are dropped when a peer's queue is full (Raft tolerates loss, but this is not tuned).
* **The simulator models crash-stop faults and an honest disk.** It does not model disk corruption beyond torn WAL tails (tested separately), Byzantine behaviour, or bugs in the operating system. Passing 10,000 seeds is evidence, not proof: the Figure 8 result above shows that some bugs need targeted tests.
* **Reads in lease mode are unsafe under process pauses**, as measured above. They are off by default.

## Repository layout

```
src/
  raft.rs        consensus core (sans-IO)
  log.rs         in-memory log with snapshot boundary
  storage.rs     WAL + snapshot files, in-memory disk for the simulator
  kv.rs          key-value state machine with client sessions
  server.rs      request handling shared by the simulator and the TCP server
  codec.rs       binary wire/WAL format (fuzzed in tests)
  check.rs       linearizability checker
  sim/mod.rs     deterministic simulator and nemesis
  net.rs         TCP runtime and client
  bin/           raftkv-server, raftkv (CLI), raftkv-sim
tests/
  raft_scenarios.rs  targeted protocol scenarios (Figure 8, vote durability, ...)
  sim.rs             seed sweep, determinism, planted bugs
  cluster.rs         three real processes, leader kill and recovery
docs/
  DESIGN.md, TESTING.md
```

## References

* Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014), and Ongaro's PhD thesis *Consensus: Bridging Theory and Practice* (2014): pre-vote, check-quorum, ReadIndex, leases, client sessions.
* Maurice Herlihy and Jeannette Wing, *Linearizability: A Correctness Condition for Concurrent Objects* (1990).
* Jeannette Wing and Chun Gong, *Testing and Verifying Concurrent Objects* (1993); Gavin Lowe, *Testing for Linearizability* (2017); [Porcupine](https://github.com/anishathalye/porcupine).
* FoundationDB's deterministic simulation testing, and [Jepsen](https://jepsen.io) for the fault vocabulary (partitions, bridges, pauses, clock faults).

## License

MIT, see [LICENSE](LICENSE).
