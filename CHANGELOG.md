# Changelog

## 0.1.0 (2026-12-19)

First release.

- Raft core: pre-vote, check-quorum, log replication with per-peer flow control, snapshots and InstallSnapshot, ReadIndex and lease reads.
- Key-value state machine with client sessions for exactly-once writes.
- Write-ahead log with CRC framing, atomic snapshots and torn-tail recovery.
- Deterministic simulator with crashes, crash points, partitions, loss, duplication, reordering, pauses and clock drift; safety, liveness and linearizability checks; seven planted bugs to measure detection.
- Linearizability checker (Wing & Gong with memoization).
- TCP server, CLI client and an end-to-end test with real processes.
