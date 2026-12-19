//! Hand-written scenarios for the Raft core. Most drive a single node by
//! injecting exact messages, which pins down one rule at a time; a few run a
//! small in-memory cluster.

use raftkv::codec::Wire;
use raftkv::kv::{Command, KvStore, Op, Reply};
use raftkv::raft::{Config, Mutation, Output, RaftNode, ReadMode, StateMachine};
use raftkv::storage::{MemDisk, MemStorage};
use raftkv::types::*;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

type Node = RaftNode<KvStore>;

fn cfg(id: NodeId, n: u64) -> Config {
    let mut c = Config::new(id, (1..=n).collect());
    c.pre_vote = false;
    c.check_quorum = false;
    c.snapshot_threshold = 0;
    c
}

fn node(c: Config, disk: &Rc<RefCell<MemDisk>>) -> Node {
    RaftNode::new(
        c,
        Box::new(MemStorage::new(disk.clone())),
        KvStore::default(),
    )
    .unwrap()
}

fn inject(n: &mut Node, from: NodeId, msg: Message) -> Vec<Envelope> {
    let to = n.id();
    n.step(Envelope { from, to, msg });
    n.take_messages()
}

fn tick_until(n: &mut Node, role: Role) {
    for _ in 0..1000 {
        if n.role() == role {
            return;
        }
        n.tick();
    }
    panic!("node never became {role:?}");
}

fn put(k: &str, v: &str) -> Vec<u8> {
    Command::Op {
        client: 0,
        seq: 0,
        op: Op::Put {
            key: k.into(),
            value: v.into(),
        },
    }
    .to_bytes()
}

/// Make a 5-node `n` leader by injecting votes.
fn win_election(n: &mut Node) {
    tick_until(n, Role::Candidate);
    let term = n.term();
    for p in [2, 3] {
        inject(
            n,
            p,
            Message::RequestVoteResp {
                term,
                granted: true,
            },
        );
    }
    assert_eq!(n.role(), Role::Leader);
    n.take_messages();
}

#[test]
fn single_node_commits_and_reads() {
    let disk = MemDisk::new();
    let mut n = node(cfg(1, 1), &disk);
    tick_until(&mut n, Role::Leader);
    let (idx, _) = n.propose(put("a", "1")).unwrap();
    assert!(n.commit_index() >= idx);
    n.read_index(7).unwrap();
    let outs = n.take_outputs();
    assert!(outs.contains(&Output::ReadReady { ctx: 7 }));
    assert_eq!(n.state_machine().get(b"a").unwrap(), b"1");
}

/// A vote must be durable before it is sent: after a restart the node must not
/// vote for a different candidate in the same term.
fn vote_survives_restart(mutation: Option<Mutation>) -> bool {
    let disk = MemDisk::new();
    let mut c = cfg(2, 3);
    c.mutation = mutation;
    let mut n = node(c.clone(), &disk);
    let rv = Message::RequestVote {
        term: 1,
        last_index: 0,
        last_term: 0,
    };
    let out = inject(&mut n, 1, rv.clone());
    assert!(matches!(
        out[0].msg,
        Message::RequestVoteResp { granted: true, .. }
    ));
    drop(n);
    disk.borrow_mut().crash();
    let mut n = node(c, &disk);
    let out = inject(&mut n, 3, rv);
    matches!(out[0].msg, Message::RequestVoteResp { granted: false, .. })
}

#[test]
fn vote_is_persisted_before_reply() {
    assert!(vote_survives_restart(None));
    // The planted bug really does break this rule.
    assert!(!vote_survives_restart(Some(Mutation::VoteNotPersisted)));
}

/// Raft Figure 8: a leader must not commit an entry from an earlier term just
/// because a majority stores it.
fn commits_prior_term_entry_by_counting(mutation: Option<Mutation>) -> bool {
    let disk = MemDisk::new();
    let mut c = cfg(1, 5);
    c.mutation = mutation;
    let mut n = node(c, &disk);
    win_election(&mut n); // term 1, no-op at index 1
    let (i, t1) = n.propose(put("x", "old")).unwrap(); // index 2, term 1: never acked
    assert_eq!((i, t1), (2, 1));
    // A newer term appears (someone else campaigned); we step down...
    inject(
        &mut n,
        5,
        Message::RequestVote {
            term: 2,
            last_index: 0,
            last_term: 0,
        },
    );
    assert_eq!(n.role(), Role::Follower);
    // ...and later win term 3, appending our no-op at index 3.
    win_election(&mut n);
    let term = n.term();
    assert_eq!(n.status().last_index, 3);
    // Node 2 has everything; node 3 has only up to index 2 (term 1).
    for (from, index) in [(2, 3), (3, 2)] {
        inject(
            &mut n,
            from,
            Message::AppendResp {
                term,
                success: true,
                index,
                rejected: 0,
                round: 0,
            },
        );
    }
    // Index 2 is on a majority (1, 2, 3) but is from term 1.
    n.commit_index() >= 2
}

#[test]
fn figure_8_prior_term_entries_commit_only_indirectly() {
    assert!(!commits_prior_term_entry_by_counting(None));
    assert!(commits_prior_term_entry_by_counting(Some(
        Mutation::CommitPriorTermByCount
    )));
}

#[test]
fn rejects_vote_for_stale_log() {
    let disk = MemDisk::new();
    let mut n = node(cfg(1, 3), &disk);
    tick_until(&mut n, Role::Candidate);
    // Make our log [1: term 1] via an Append from a leader in term 5.
    inject(
        &mut n,
        2,
        Message::Append {
            term: 5,
            prev_index: 0,
            prev_term: 0,
            entries: vec![Entry {
                term: 5,
                index: 1,
                payload: Payload::Noop,
            }],
            commit: 0,
            round: 0,
        },
    );
    let out = inject(
        &mut n,
        3,
        Message::RequestVote {
            term: 6,
            last_index: 10,
            last_term: 4,
        },
    );
    assert!(matches!(
        out[0].msg,
        Message::RequestVoteResp { granted: false, .. }
    ));
}

#[test]
fn follower_never_truncates_committed_entries_and_bounds_commit() {
    let disk = MemDisk::new();
    let mut n = node(cfg(2, 3), &disk);
    let e = |t, i| Entry {
        term: t,
        index: i,
        payload: Payload::Noop,
    };
    // Leader 1, term 1, sends entries 1..=3 and says commit is 10.
    inject(
        &mut n,
        1,
        Message::Append {
            term: 1,
            prev_index: 0,
            prev_term: 0,
            entries: vec![e(1, 1), e(1, 2), e(1, 3)],
            commit: 1,
            round: 0,
        },
    );
    assert_eq!(n.commit_index(), 1);
    // A heartbeat that only vouches for index 1 must not commit 2 or 3,
    // even though the leader's commit index is higher.
    inject(
        &mut n,
        1,
        Message::Append {
            term: 1,
            prev_index: 1,
            prev_term: 1,
            entries: vec![],
            commit: 10,
            round: 0,
        },
    );
    assert_eq!(n.commit_index(), 1);
    // A new leader overwrites the uncommitted suffix.
    let out = inject(
        &mut n,
        3,
        Message::Append {
            term: 2,
            prev_index: 1,
            prev_term: 1,
            entries: vec![e(2, 2)],
            commit: 2,
            round: 0,
        },
    );
    assert!(matches!(
        out[0].msg,
        Message::AppendResp {
            success: true,
            index: 2,
            ..
        }
    ));
    assert_eq!(n.status().last_index, 2);
    assert_eq!(n.commit_index(), 2);
}

// ----- a tiny in-memory cluster ---------------------------------------------

struct Cluster {
    nodes: BTreeMap<NodeId, Option<Node>>,
    disks: BTreeMap<NodeId, Rc<RefCell<MemDisk>>>,
    cfgs: BTreeMap<NodeId, Config>,
    net: VecDeque<Envelope>,
    cut: BTreeSet<NodeId>,
}

impl Cluster {
    fn new(n: u64, tweak: impl Fn(&mut Config)) -> Self {
        let mut c = Cluster {
            nodes: BTreeMap::new(),
            disks: BTreeMap::new(),
            cfgs: BTreeMap::new(),
            net: VecDeque::new(),
            cut: BTreeSet::new(),
        };
        for id in 1..=n {
            let mut cf = Config::new(id, (1..=n).collect());
            tweak(&mut cf);
            let disk = MemDisk::new();
            c.nodes.insert(id, Some(node(cf.clone(), &disk)));
            c.disks.insert(id, disk);
            c.cfgs.insert(id, cf);
        }
        c
    }

    fn n(&mut self, id: NodeId) -> &mut Node {
        self.nodes.get_mut(&id).unwrap().as_mut().unwrap()
    }

    fn collect(&mut self) {
        for n in self.nodes.values_mut().flatten() {
            self.net.extend(n.take_messages());
        }
    }

    /// Deliver messages until the network is quiet, then tick everyone once.
    fn round(&mut self) {
        for n in self.nodes.values_mut().flatten() {
            n.tick();
        }
        self.collect();
        let mut budget = 100_000;
        while let Some(env) = self.net.pop_front() {
            budget -= 1;
            assert!(budget > 0, "message storm");
            if self.cut.contains(&env.from) || self.cut.contains(&env.to) {
                continue;
            }
            if let Some(Some(n)) = self.nodes.get_mut(&env.to) {
                n.step(env);
                self.net.extend(n.take_messages());
            }
        }
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .flatten()
            .filter(|n| n.is_leader() && !self.cut.contains(&n.id()))
            .max_by_key(|n| n.term())
            .map(|n| n.id())
    }

    fn settle(&mut self) -> NodeId {
        for _ in 0..500 {
            self.round();
            if let Some(l) = self.leader() {
                return l;
            }
        }
        panic!("no leader");
    }

    fn crash(&mut self, id: NodeId) {
        self.nodes.insert(id, None);
        self.disks[&id].borrow_mut().crash();
    }

    fn restart(&mut self, id: NodeId) {
        let n = node(self.cfgs[&id].clone(), &self.disks[&id]);
        self.nodes.insert(id, Some(n));
    }
}

#[test]
fn cluster_replicates_and_lagging_node_catches_up_by_snapshot() {
    let mut c = Cluster::new(3, |cf| cf.snapshot_threshold = 10);
    let l = c.settle();
    let lagger = (1..=3).find(|&x| x != l).unwrap();
    c.crash(lagger);
    for i in 0..50 {
        c.n(l)
            .propose(put(&format!("k{i}"), &i.to_string()))
            .unwrap();
        c.round();
    }
    assert!(
        c.n(l).status().snapshot_index >= 40,
        "leader compacted its log"
    );
    c.restart(lagger);
    for _ in 0..50 {
        c.round();
    }
    let lead = c.n(l).state_machine().snapshot();
    let lead_commit = c.n(l).commit_index();
    let lag = c.n(lagger);
    assert_eq!(lag.commit_index(), lead_commit);
    assert_eq!(lag.state_machine().snapshot(), lead);
    assert_eq!(lag.state_machine().get(b"k49").unwrap(), b"49");
}

#[test]
fn isolated_leader_steps_down_with_check_quorum_and_reads_fail() {
    let mut c = Cluster::new(3, |cf| {
        cf.check_quorum = true;
        cf.pre_vote = true;
    });
    let l = c.settle();
    c.n(l).read_index(1).unwrap();
    c.round();
    assert!(c
        .n(l)
        .take_outputs()
        .contains(&Output::ReadReady { ctx: 1 }));
    c.cut.insert(l);
    c.n(l).read_index(2).unwrap();
    for _ in 0..40 {
        c.round();
    }
    assert!(!c.n(l).is_leader(), "isolated leader must step down");
    let outs = c.n(l).take_outputs();
    assert!(outs.contains(&Output::ReadFailed { ctx: 2 }));
    assert!(!outs.contains(&Output::ReadReady { ctx: 2 }));
    c.cut.clear();
    let l2 = c.settle();
    assert_ne!(l2, 0);
}

#[test]
fn pre_vote_keeps_a_partitioned_node_from_disrupting_the_leader() {
    let mut c = Cluster::new(3, |cf| {
        cf.pre_vote = true;
        cf.check_quorum = true;
    });
    let l = c.settle();
    let term = c.n(l).term();
    let other = (1..=3).find(|&x| x != l).unwrap();
    c.cut.insert(other);
    for _ in 0..100 {
        c.round();
    }
    assert_eq!(c.n(other).term(), term, "pre-vote must not bump the term");
    c.cut.clear();
    for _ in 0..20 {
        c.round();
    }
    assert_eq!(c.leader(), Some(l));
    assert_eq!(c.n(l).term(), term);
}

#[test]
fn lease_reads_skip_the_heartbeat_round() {
    let mut c = Cluster::new(3, |cf| {
        cf.check_quorum = true;
        cf.read_mode = ReadMode::Lease;
    });
    let l = c.settle();
    for _ in 0..3 {
        c.round();
    }
    c.n(l).read_index(9).unwrap();
    // Served without delivering any message.
    assert!(c
        .n(l)
        .take_outputs()
        .contains(&Output::ReadReady { ctx: 9 }));
}

#[test]
fn restart_recovers_state_from_disk() {
    let mut c = Cluster::new(3, |cf| cf.snapshot_threshold = 7);
    let l = c.settle();
    for i in 0..20 {
        c.n(l).propose(put("k", &i.to_string())).unwrap();
        c.round();
    }
    for id in 1..=3 {
        c.crash(id);
    }
    for id in 1..=3 {
        c.restart(id);
    }
    let l = c.settle();
    // The new leader commits its no-op, which commits everything before it.
    for _ in 0..5 {
        c.round();
    }
    assert_eq!(c.n(l).state_machine().get(b"k").unwrap(), b"19");
    let r = c.n(l).propose(put("k", "20"));
    assert!(r.is_ok());
    c.round();
    let outs = c.n(l).take_outputs();
    let applied: Vec<_> = outs
        .iter()
        .filter_map(|o| match o {
            Output::Applied {
                result: Some(r), ..
            } => Some(Reply::from_bytes(r).unwrap()),
            _ => None,
        })
        .collect();
    assert!(applied.contains(&Reply::Ok));
}
