//! The simulator as a test suite: a seed sweep, determinism, and proof that
//! planted bugs are caught.

use raftkv::sim::{self, Bug, FailureKind, SimConfig};

#[test]
fn seed_sweep_passes() {
    // CI runs thousands more via `raftkv-sim`; this keeps `cargo test` honest.
    for seed in 0..40 {
        let (r, _) = sim::run(SimConfig::from_seed(seed));
        assert!(r.ok(), "seed {seed}: {:?}", r.failure);
        assert!(r.stats.ops_ok > 100, "seed {seed} did too little work");
    }
}

#[test]
fn same_seed_same_execution() {
    for seed in [3, 17, 99] {
        let (a, _) = sim::run(SimConfig::from_seed(seed));
        let (b, _) = sim::run(SimConfig::from_seed(seed));
        assert_eq!(a.trace_hash, b.trace_hash);
        assert_eq!(a.history, b.history);
        let (c, _) = sim::run(SimConfig::from_seed(seed + 1000));
        assert_ne!(a.trace_hash, c.trace_hash);
    }
}

fn caught(bug: Bug, seeds: std::ops::Range<u64>) -> Option<(u64, FailureKind)> {
    seeds.into_iter().find_map(|seed| {
        let mut cfg = SimConfig::from_seed(seed);
        cfg.bug = Some(bug);
        let (r, _) = sim::run(cfg);
        r.failure.map(|f| (seed, f.kind))
    })
}

#[test]
fn missing_session_dedup_breaks_linearizability() {
    let (_, kind) = caught(Bug::NoDedup, 0..10).expect("dedup bug not caught");
    assert_eq!(kind, FailureKind::Linearizability);
}

#[test]
fn lying_fsync_is_caught() {
    assert!(caught(Bug::LyingDisk, 0..30).is_some());
}

#[test]
fn unpersisted_vote_gives_two_leaders() {
    // Rare in random runs (about 1 seed in 500); seed 369 is one of them, and
    // because runs are deterministic it stays one.
    let (_, kind) = caught(
        Bug::Raft(raftkv::raft::Mutation::VoteNotPersisted),
        369..370,
    )
    .expect("vote bug not caught");
    assert_eq!(kind, FailureKind::Safety);
}
