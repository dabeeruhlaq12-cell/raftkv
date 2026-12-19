//! # raftkv
//!
//! A Raft-replicated key-value store built to be tested, not just run:
//!
//! * [`raft`] — a sans-IO Raft core (election with pre-vote and check-quorum,
//!   replication, snapshots, ReadIndex and lease reads).
//! * [`kv`] / [`server`] — the replicated key-value state machine with client
//!   sessions for exactly-once writes, and the request plumbing around it.
//! * [`storage`] — a CRC-framed write-ahead log with torn-write recovery.
//! * [`sim`] — a deterministic, seeded, single-threaded simulator that injects
//!   crashes, partitions, message loss/duplication/reordering, process pauses
//!   and clock drift, and checks safety invariants on every step.
//! * [`check`] — a linearizability checker (Wing & Gong search with Lowe's
//!   memoization, as in Porcupine) for recorded client histories.
//! * [`net`] — a small threaded TCP runtime for running real clusters.

pub mod check;
pub mod codec;
pub mod kv;
pub mod log;
pub mod net;
pub mod raft;
pub mod rng;
pub mod server;
pub mod sim;
pub mod storage;
pub mod types;

pub use kv::{KvStore, Op, Reply};
pub use raft::{Config, RaftNode, ReadMode};
pub use server::{ClientRequest, ClientResponse, KvServer};
pub use types::*;
