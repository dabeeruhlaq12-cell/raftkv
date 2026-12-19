//! The Raft consensus core.
//!
//! [`RaftNode`] is a deterministic, single-threaded state machine with no I/O
//! of its own ("sans-IO"). A driver feeds it three kinds of input:
//!
//! * [`RaftNode::tick`] — a logical clock tick;
//! * [`RaftNode::step`] — a message from a peer;
//! * [`RaftNode::propose`] / [`RaftNode::read_index`] — client work.
//!
//! and drains two kinds of output: messages for peers
//! ([`RaftNode::take_messages`]) and [`Output`]s for the application.
//!
//! Every input call ends by persisting the batch of durable changes it made
//! through the node's [`Storage`], and only then releases the messages it
//! produced. That single rule ("persist before you speak") is what makes
//! votes and acknowledgements survive crashes.
//!
//! Implemented: leader election with randomized timeouts, pre-vote and
//! check-quorum; log replication with conflict-term back-off; commitment
//! restricted to current-term entries (Figure 8); snapshots and log
//! compaction with InstallSnapshot; linearizable reads via ReadIndex, and
//! optional leader leases. Not implemented: membership changes, leadership
//! transfer, chunked snapshot transfer.

use crate::log::RaftLog;
use crate::rng::Rng;
use crate::storage::{Storage, WriteOp};
use crate::types::*;
use std::collections::{BTreeMap, VecDeque};

/// The replicated application.
pub trait StateMachine {
    /// Apply a committed command. Must be deterministic.
    fn apply(&mut self, index: Index, command: &[u8]) -> Vec<u8>;
    /// Serialize the full state.
    fn snapshot(&self) -> Vec<u8>;
    /// Replace the full state with a snapshot.
    fn restore(&mut self, snapshot: &[u8]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadMode {
    /// Confirm leadership with a heartbeat round for every read (safe under
    /// any clock behaviour).
    ReadIndex,
    /// Serve reads locally while a lease is held. Safe only if clocks drift by
    /// less than the gap between `lease_ticks` and `election_ticks`.
    Lease,
}

/// Deliberately injected bugs. These exist only so the simulator and the
/// linearizability checker can be shown to catch real classes of Raft bugs
/// (see `raftkv-sim mutations`). Never set outside tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    /// Grant votes without making `voted_for` durable.
    VoteNotPersisted,
    /// Commit entries from earlier terms by counting replicas (Figure 8).
    CommitPriorTermByCount,
    /// Serve ReadIndex reads without confirming leadership.
    ReadWithoutQuorum,
    /// Grant votes without the "candidate log is up to date" check.
    NoUpToDateCheck,
    /// Follower advances its commit index past the entries the leader
    /// actually sent (uses its own last index instead of the last new entry).
    FollowerCommitPastLastNew,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// All cluster members, including `id`.
    pub members: Vec<NodeId>,
    /// Minimum election timeout; the actual timeout is uniform in
    /// `[election_ticks, election_ticks + election_jitter)`.
    pub election_ticks: u32,
    /// Randomization range for election timeouts. Raft recommends a range as
    /// wide as the minimum; a narrow one makes split votes common.
    pub election_jitter: u32,
    pub heartbeat_ticks: u32,
    /// Max entries in one Append.
    pub max_append_entries: usize,
    /// Take a snapshot once this many applied entries are not in one (0 = never).
    pub snapshot_threshold: u64,
    pub pre_vote: bool,
    pub check_quorum: bool,
    pub read_mode: ReadMode,
    /// Lease length for `ReadMode::Lease`, measured from when the confirming
    /// heartbeat was *sent*. Must be < `election_ticks`.
    pub lease_ticks: u32,
    pub mutation: Option<Mutation>,
    /// Seed for election timeout randomization.
    pub seed: u64,
}

impl Config {
    pub fn new(id: NodeId, members: Vec<NodeId>) -> Self {
        Config {
            id,
            members,
            election_ticks: 10,
            election_jitter: 10,
            heartbeat_ticks: 2,
            max_append_entries: 64,
            snapshot_threshold: 1000,
            pre_vote: true,
            check_quorum: true,
            read_mode: ReadMode::ReadIndex,
            lease_ticks: 8,
            mutation: None,
            seed: id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    /// An entry was applied. `result` is `None` for no-op entries.
    /// `digest` identifies the entry content (used by the simulator's
    /// state-machine-safety check).
    Applied {
        index: Index,
        term: Term,
        digest: u64,
        result: Option<Vec<u8>>,
    },
    /// A read registered with `read_index(ctx)` may now be served from the
    /// local state machine.
    ReadReady { ctx: u64 },
    /// The read could not be confirmed (leadership lost); retry elsewhere.
    ReadFailed { ctx: u64 },
    /// The state machine was replaced by a snapshot from the leader.
    SnapshotRestored { index: Index, term: Term },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotLeader {
    pub leader: Option<NodeId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub id: NodeId,
    pub role: Role,
    pub term: Term,
    pub leader: Option<NodeId>,
    pub commit: Index,
    pub applied: Index,
    pub last_index: Index,
    pub snapshot_index: Index,
}

#[derive(Clone, Debug, Default)]
struct Progress {
    next: Index,
    matched: Index,
    /// An Append (or snapshot) is outstanding; don't send another until it is
    /// answered or it has been outstanding for `resend_ticks`.
    pending: bool,
    /// Last index carried by the outstanding Append.
    inflight_last: Index,
    /// Tick at which the outstanding Append or snapshot was sent.
    pending_since: u64,
    snapshot_pending: bool,
    /// Highest heartbeat round this peer has acknowledged in this term.
    acked_round: u64,
    /// Heard from this peer since the last check-quorum window.
    active: bool,
}

#[derive(Clone, Copy, Debug)]
struct PendingRead {
    ctx: u64,
    index: Index,
    round: u64,
}

pub struct RaftNode<SM: StateMachine> {
    cfg: Config,
    peers: Vec<NodeId>,
    storage: Box<dyn Storage>,
    sm: SM,
    rng: Rng,

    // Durable.
    term: Term,
    voted_for: Option<NodeId>,
    log: RaftLog,
    snapshot: Option<Snapshot>,

    // Volatile.
    role: Role,
    leader: Option<NodeId>,
    commit: Index,
    applied: Index,
    ticks: u64,
    election_elapsed: u32,
    election_timeout: u32,
    heartbeat_elapsed: u32,
    votes: BTreeMap<NodeId, bool>,

    // Leader only.
    progress: BTreeMap<NodeId, Progress>,
    round: u64,
    round_sent_at: VecDeque<(u64, u64)>,
    lease_until: u64,
    reads_confirming: VecDeque<PendingRead>,
    reads_applying: VecDeque<PendingRead>,
    reads_deferred: Vec<u64>,

    // Pending I/O for the current input.
    writes: Vec<WriteOp>,
    staged: Vec<Envelope>,
    outbox: Vec<Envelope>,
    outputs: Vec<Output>,
}

pub fn digest(e: &Entry) -> u64 {
    // FNV-1a over term and payload.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |b: u8| {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    };
    for b in e.term.to_le_bytes() {
        feed(b);
    }
    match &e.payload {
        Payload::Noop => feed(0),
        Payload::Command(c) => {
            feed(1);
            for &b in c {
                feed(b);
            }
        }
    }
    h
}

impl<SM: StateMachine> RaftNode<SM> {
    /// Create a node, recovering any durable state from `storage`.
    pub fn new(cfg: Config, mut storage: Box<dyn Storage>, mut sm: SM) -> std::io::Result<Self> {
        assert!(cfg.members.contains(&cfg.id), "members must include self");
        assert!(cfg.heartbeat_ticks < cfg.election_ticks);
        assert!(cfg.lease_ticks < cfg.election_ticks);
        let st = storage.load()?;
        let snap_meta = st.snapshot_meta();
        if let Some(s) = &st.snapshot {
            sm.restore(&s.data);
        }
        let peers: Vec<NodeId> = cfg
            .members
            .iter()
            .copied()
            .filter(|&m| m != cfg.id)
            .collect();
        assert!(cfg.election_jitter >= 1);
        let mut rng = Rng::new(cfg.seed ^ cfg.id.rotate_left(17));
        let n = cfg.election_ticks as u64;
        let election_timeout = rng.range(n, n + cfg.election_jitter as u64 - 1) as u32;
        Ok(RaftNode {
            peers,
            storage,
            sm,
            rng,
            term: st.hard_state.term,
            voted_for: st.hard_state.voted_for,
            log: RaftLog::new(snap_meta, st.entries),
            snapshot: st.snapshot,
            role: Role::Follower,
            leader: None,
            commit: snap_meta.index,
            applied: snap_meta.index,
            ticks: 0,
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            votes: BTreeMap::new(),
            progress: BTreeMap::new(),
            round: 0,
            round_sent_at: VecDeque::new(),
            lease_until: 0,
            reads_confirming: VecDeque::new(),
            reads_applying: VecDeque::new(),
            reads_deferred: Vec::new(),
            writes: Vec::new(),
            staged: Vec::new(),
            outbox: Vec::new(),
            outputs: Vec::new(),
            cfg,
        })
    }

    // ----- accessors -----------------------------------------------------

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> Term {
        self.term
    }
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
    pub fn commit_index(&self) -> Index {
        self.commit
    }
    pub fn applied_index(&self) -> Index {
        self.applied
    }
    pub fn state_machine(&self) -> &SM {
        &self.sm
    }
    pub fn config(&self) -> &Config {
        &self.cfg
    }
    pub fn status(&self) -> Status {
        Status {
            id: self.cfg.id,
            role: self.role,
            term: self.term,
            leader: self.leader,
            commit: self.commit,
            applied: self.applied,
            last_index: self.log.last_index(),
            snapshot_index: self.log.snapshot_index(),
        }
    }

    pub fn take_messages(&mut self) -> Vec<Envelope> {
        std::mem::take(&mut self.outbox)
    }

    pub fn take_outputs(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.outputs)
    }

    // ----- inputs --------------------------------------------------------

    pub fn tick(&mut self) {
        self.ticks += 1;
        if self.role == Role::Leader {
            self.tick_leader();
        } else {
            self.election_elapsed += 1;
            if self.election_elapsed >= self.election_timeout {
                self.campaign();
            }
        }
        self.flush();
    }

    pub fn step(&mut self, env: Envelope) {
        debug_assert_eq!(env.to, self.cfg.id);
        if self.cfg.members.contains(&env.from) && env.from != self.cfg.id {
            self.handle(env.from, env.msg);
        }
        self.flush();
    }

    /// Append a command to the log. Returns the (index, term) it will occupy
    /// if it commits; the application learns the outcome from
    /// [`Output::Applied`] at that index with that term.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<(Index, Term), NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            });
        }
        let index = self.log.last_index() + 1;
        let e = Entry {
            term: self.term,
            index,
            payload: Payload::Command(command),
        };
        self.append_local(e);
        self.broadcast_append(false);
        self.maybe_commit();
        self.flush();
        Ok((index, self.term))
    }

    /// Register a linearizable read. When it is safe to serve the read from
    /// the local state machine the node emits `Output::ReadReady { ctx }`.
    pub fn read_index(&mut self, ctx: u64) -> Result<(), NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            });
        }
        self.start_read(ctx);
        self.flush();
        Ok(())
    }

    // ----- persistence and output plumbing -------------------------------

    fn flush(&mut self) {
        if !self.writes.is_empty() {
            let ops = std::mem::take(&mut self.writes);
            if let Err(e) = self.storage.persist(&ops) {
                // Fail-stop: continuing after a failed fsync risks acknowledging
                // state we no longer have.
                panic!("node {}: storage failure: {e}", self.cfg.id);
            }
        }
        self.outbox.append(&mut self.staged);
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.staged.push(Envelope {
            from: self.cfg.id,
            to,
            msg,
        });
    }

    fn persist_hard_state(&mut self) {
        let voted_for = if self.cfg.mutation == Some(Mutation::VoteNotPersisted) {
            None
        } else {
            self.voted_for
        };
        self.writes.push(WriteOp::HardState(HardState {
            term: self.term,
            voted_for,
        }));
    }

    fn append_local(&mut self, e: Entry) {
        self.writes.push(WriteOp::Append(vec![e.clone()]));
        self.log.append(e);
    }

    fn quorum(&self) -> usize {
        self.cfg.members.len() / 2 + 1
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        let n = self.cfg.election_ticks as u64;
        self.election_timeout = self.rng.range(n, n + self.cfg.election_jitter as u64 - 1) as u32;
    }

    // ----- role transitions ----------------------------------------------

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.persist_hard_state();
        }
        if self.role == Role::Leader {
            self.fail_reads();
            self.progress.clear();
        }
        if self.role == Role::Leader {
            // The leader's timer counted check-quorum windows, not silence.
            self.reset_election_timer();
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        // Deliberately *not* resetting the election timer: only hearing from a
        // leader or granting a vote does that (Figure 2). Resetting on every
        // higher term lets a node that can never win (stale log, fast clock)
        // keep everyone else from ever timing out — a livelock the simulator
        // found under clock drift.
    }

    fn campaign(&mut self) {
        self.reset_election_timer();
        self.leader = None;
        if self.cfg.pre_vote {
            self.role = Role::PreCandidate;
            self.votes.clear();
            self.votes.insert(self.cfg.id, true);
            if self.tally() {
                self.start_election();
                return;
            }
            let (li, lt) = (self.log.last_index(), self.log.last_term());
            for p in self.peers.clone() {
                self.send(
                    p,
                    Message::PreVote {
                        term: self.term + 1,
                        last_index: li,
                        last_term: lt,
                    },
                );
            }
        } else {
            self.start_election();
        }
    }

    fn start_election(&mut self) {
        self.term += 1;
        self.voted_for = Some(self.cfg.id);
        self.persist_hard_state();
        self.role = Role::Candidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id, true);
        self.reset_election_timer();
        if self.tally() {
            self.become_leader();
            return;
        }
        let (li, lt) = (self.log.last_index(), self.log.last_term());
        for p in self.peers.clone() {
            self.send(
                p,
                Message::RequestVote {
                    term: self.term,
                    last_index: li,
                    last_term: lt,
                },
            );
        }
    }

    /// True if granted votes reach a quorum.
    fn tally(&self) -> bool {
        self.votes.values().filter(|&&g| g).count() >= self.quorum()
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.cfg.id);
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.round = 0;
        self.round_sent_at.clear();
        self.lease_until = 0;
        let next = self.log.last_index() + 1;
        self.progress = self
            .peers
            .iter()
            .map(|&p| {
                (
                    p,
                    Progress {
                        next,
                        ..Default::default()
                    },
                )
            })
            .collect();
        // Commit a no-op in our own term so earlier entries become committed
        // and ReadIndex has a current-term commit point.
        let e = Entry {
            term: self.term,
            index: next,
            payload: Payload::Noop,
        };
        self.append_local(e);
        self.broadcast_append(true);
        self.maybe_commit();
    }

    // ----- leader --------------------------------------------------------

    fn tick_leader(&mut self) {
        self.heartbeat_elapsed += 1;
        if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
            self.heartbeat_elapsed = 0;
            self.new_round();
            self.broadcast_append(true);
        }
        if self.cfg.check_quorum {
            self.election_elapsed += 1;
            if self.election_elapsed >= self.cfg.election_ticks {
                self.election_elapsed = 0;
                let active = 1 + self.progress.values().filter(|p| p.active).count();
                for p in self.progress.values_mut() {
                    p.active = false;
                }
                if active < self.quorum() {
                    // We can no longer reach a majority: stop accepting work so
                    // clients go find the new leader.
                    let term = self.term;
                    self.become_follower(term, None);
                }
            }
        }
    }

    fn new_round(&mut self) {
        self.round += 1;
        self.round_sent_at.push_back((self.round, self.ticks));
        while self.round_sent_at.len() > 64 {
            self.round_sent_at.pop_front();
        }
    }

    fn committed_in_term(&self) -> bool {
        self.log.term(self.commit) == Some(self.term)
    }

    /// `force`: also send to peers with an outstanding append (heartbeat).
    fn broadcast_append(&mut self, force: bool) {
        for p in self.peers.clone() {
            self.send_append(p, force);
        }
    }

    /// Send the next Append (or snapshot) to `peer`. At most one carrying
    /// entries is outstanding per peer; it is resent if unanswered after a
    /// couple of heartbeats. `force` (heartbeats) also sends an empty Append
    /// so the follower's election timer is reset and leadership is confirmed.
    fn send_append(&mut self, peer: NodeId, force: bool) {
        let snap_index = self.log.snapshot_index();
        let last = self.log.last_index();
        let (term, commit, round, ticks) = (self.term, self.commit, self.round, self.ticks);
        let resend_after = 2 * self.cfg.heartbeat_ticks as u64;
        let snapshot_resend_after = self.cfg.election_ticks as u64;
        let pr = self.progress.get_mut(&peer).expect("unknown peer");
        if pr.next <= snap_index {
            if pr.snapshot_pending && ticks < pr.pending_since + snapshot_resend_after {
                return;
            }
            pr.snapshot_pending = true;
            pr.pending_since = ticks;
            let snapshot = self
                .snapshot
                .clone()
                .expect("compacted log without a snapshot");
            self.send(
                peer,
                Message::InstallSnapshot {
                    term,
                    snapshot,
                    round,
                },
            );
            return;
        }
        let prev_index = pr.next - 1;
        let prev_term = self.log.term(prev_index).expect("prev entry must exist");
        let has_new = pr.next <= last;
        let entries = if has_new && pr.pending && ticks < pr.pending_since + resend_after {
            if !force {
                return;
            }
            Vec::new() // heartbeat only; the batch in flight is not due for resend
        } else {
            self.log.slice(pr.next, last, self.cfg.max_append_entries)
        };
        if let Some(e) = entries.last() {
            pr.pending = true;
            pr.inflight_last = e.index;
            pr.pending_since = ticks;
        }
        self.send(
            peer,
            Message::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit: commit.min(last),
                round,
            },
        );
    }

    fn maybe_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let mut matched: Vec<Index> = self.progress.values().map(|p| p.matched).collect();
        matched.push(self.log.last_index());
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let q = matched[self.quorum() - 1];
        if q <= self.commit {
            return;
        }
        // Only entries from the current term are committed by counting
        // replicas; earlier ones commit indirectly (Raft §5.4.2).
        let current_term_ok = self.log.term(q) == Some(self.term);
        if current_term_ok || self.cfg.mutation == Some(Mutation::CommitPriorTermByCount) {
            self.commit = q;
            self.apply_committed();
            if self.committed_in_term() && !self.reads_deferred.is_empty() {
                for ctx in std::mem::take(&mut self.reads_deferred) {
                    self.start_read(ctx);
                }
            }
        }
    }

    fn handle_ack(&mut self, from: NodeId, round: u64) {
        if let Some(pr) = self.progress.get_mut(&from) {
            pr.active = true;
            pr.acked_round = pr.acked_round.max(round);
        }
        self.advance_reads();
    }

    // ----- reads ---------------------------------------------------------

    fn start_read(&mut self, ctx: u64) {
        if !self.committed_in_term() {
            // The commit index may be stale until our no-op commits.
            self.reads_deferred.push(ctx);
            return;
        }
        let lease_ok = self.cfg.read_mode == ReadMode::Lease && self.ticks < self.lease_until;
        if lease_ok || self.cfg.mutation == Some(Mutation::ReadWithoutQuorum) {
            self.reads_applying.push_back(PendingRead {
                ctx,
                index: self.commit,
                round: 0,
            });
            self.advance_reads();
            return;
        }
        self.new_round();
        self.reads_confirming.push_back(PendingRead {
            ctx,
            index: self.commit,
            round: self.round,
        });
        // Heartbeat-only round: confirm we are still the leader.
        let (term, commit, round) = (self.term, self.commit, self.round);
        for p in self.peers.clone() {
            let pr = &self.progress[&p];
            let prev_index = pr.next.saturating_sub(1).max(self.log.snapshot_index());
            let prev_term = self.log.term(prev_index).unwrap_or(0);
            self.send(
                p,
                Message::Append {
                    term,
                    prev_index,
                    prev_term,
                    entries: Vec::new(),
                    commit: commit.min(prev_index),
                    round,
                },
            );
        }
        self.advance_reads();
    }

    /// The highest round acknowledged by a quorum (counting ourselves).
    fn quorum_round(&self) -> u64 {
        let mut rounds: Vec<u64> = self.progress.values().map(|p| p.acked_round).collect();
        rounds.push(self.round);
        rounds.sort_unstable_by(|a, b| b.cmp(a));
        rounds[self.quorum() - 1]
    }

    fn advance_reads(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let qr = self.quorum_round();
        // Leases: a quorum acknowledged round `qr`, so no other leader can be
        // elected until `election_ticks` after those followers heard it, which
        // is no earlier than when we sent it.
        if let Some(&(_, sent)) = self.round_sent_at.iter().rev().find(|(r, _)| *r <= qr) {
            if qr > 0 {
                self.lease_until = self.lease_until.max(sent + self.cfg.lease_ticks as u64);
            }
        }
        while let Some(r) = self.reads_confirming.front() {
            if r.round > qr {
                break;
            }
            let r = self.reads_confirming.pop_front().unwrap();
            self.reads_applying.push_back(r);
        }
        while let Some(r) = self.reads_applying.front() {
            if r.index > self.applied {
                break;
            }
            let ctx = r.ctx;
            self.reads_applying.pop_front();
            self.outputs.push(Output::ReadReady { ctx });
        }
    }

    fn fail_reads(&mut self) {
        let mut ctxs: Vec<u64> = self.reads_confirming.drain(..).map(|r| r.ctx).collect();
        ctxs.extend(self.reads_applying.drain(..).map(|r| r.ctx));
        ctxs.append(&mut self.reads_deferred);
        for ctx in ctxs {
            self.outputs.push(Output::ReadFailed { ctx });
        }
    }

    // ----- applying ------------------------------------------------------

    fn apply_committed(&mut self) {
        while self.applied < self.commit {
            let idx = self.applied + 1;
            let e = self
                .log
                .get(idx)
                .unwrap_or_else(|| panic!("node {}: committed entry {idx} missing", self.cfg.id))
                .clone();
            let result = match &e.payload {
                Payload::Noop => None,
                Payload::Command(c) => Some(self.sm.apply(idx, c)),
            };
            self.applied = idx;
            self.outputs.push(Output::Applied {
                index: idx,
                term: e.term,
                digest: digest(&e),
                result,
            });
        }
        self.maybe_snapshot();
        self.advance_reads();
    }

    fn maybe_snapshot(&mut self) {
        let t = self.cfg.snapshot_threshold;
        if t == 0 || self.applied < self.log.snapshot_index() + t {
            return;
        }
        let meta = SnapshotMeta {
            index: self.applied,
            term: self
                .log
                .term(self.applied)
                .expect("applied entry has a term"),
        };
        let s = Snapshot {
            meta,
            data: self.sm.snapshot(),
        };
        self.writes.push(WriteOp::Snapshot(s.clone()));
        self.log.compact(meta.index, meta.term);
        self.snapshot = Some(s);
    }

    // ----- message handling ----------------------------------------------

    fn in_lease(&self) -> bool {
        // With check-quorum, a node that recently heard from a live leader
        // ignores vote requests; this is what makes leader leases sound.
        self.cfg.check_quorum
            && self.leader.is_some()
            && self.election_elapsed < self.cfg.election_ticks
    }

    fn handle(&mut self, from: NodeId, msg: Message) {
        // Pre-vote traffic never changes our term.
        match msg {
            Message::PreVote {
                term,
                last_index,
                last_term,
            } => {
                let grant = term > self.term
                    && !self.in_lease()
                    && (self.log.is_up_to_date(last_index, last_term)
                        || self.cfg.mutation == Some(Mutation::NoUpToDateCheck));
                let resp_term = if grant { term } else { self.term };
                self.send(
                    from,
                    Message::PreVoteResp {
                        term: resp_term,
                        granted: grant,
                    },
                );
                return;
            }
            Message::PreVoteResp { term, granted } if granted || term <= self.term => {
                if self.role == Role::PreCandidate && term == self.term + 1 {
                    self.votes.insert(from, granted);
                    if self.tally() {
                        self.start_election();
                    }
                }
                return;
            }
            _ => {}
        }

        let mterm = msg.term();
        if mterm > self.term {
            if let Message::RequestVote { .. } = msg {
                if self.in_lease() {
                    return;
                }
            }
            let leader = match msg {
                Message::Append { .. } | Message::InstallSnapshot { .. } => Some(from),
                _ => None,
            };
            self.become_follower(mterm, leader);
        } else if mterm < self.term {
            // Tell stale leaders and candidates about the newer term.
            match msg {
                Message::Append { round, .. } | Message::InstallSnapshot { round, .. } => self
                    .send(
                        from,
                        Message::AppendResp {
                            term: self.term,
                            success: false,
                            index: 0,
                            rejected: 0,
                            round,
                        },
                    ),
                Message::RequestVote { .. } => self.send(
                    from,
                    Message::RequestVoteResp {
                        term: self.term,
                        granted: false,
                    },
                ),
                _ => {}
            }
            return;
        }

        match msg {
            Message::RequestVote {
                last_index,
                last_term,
                ..
            } => self.handle_request_vote(from, last_index, last_term),
            Message::RequestVoteResp { granted, .. } => {
                if self.role == Role::Candidate {
                    self.votes.insert(from, granted);
                    if self.tally() {
                        self.become_leader();
                    }
                }
            }
            Message::Append {
                prev_index,
                prev_term,
                entries,
                commit,
                round,
                ..
            } => self.handle_append(from, prev_index, prev_term, entries, commit, round),
            Message::AppendResp {
                success,
                index,
                rejected,
                round,
                ..
            } => self.handle_append_resp(from, success, index, rejected, round),
            Message::InstallSnapshot {
                snapshot, round, ..
            } => self.handle_install_snapshot(from, snapshot, round),
            Message::InstallSnapshotResp {
                last_index, round, ..
            } => self.handle_snapshot_resp(from, last_index, round),
            // A rejected pre-vote from a node in a newer term: we already
            // stepped down to that term above.
            Message::PreVoteResp { .. } => {}
            Message::PreVote { .. } => unreachable!("pre-votes are handled above"),
        }
    }

    fn handle_request_vote(&mut self, from: NodeId, last_index: Index, last_term: Term) {
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(from);
        let up_to_date = self.log.is_up_to_date(last_index, last_term)
            || self.cfg.mutation == Some(Mutation::NoUpToDateCheck);
        let grant = can_vote && up_to_date && self.role != Role::Leader;
        if grant {
            self.voted_for = Some(from);
            self.persist_hard_state();
            self.reset_election_timer();
        }
        self.send(
            from,
            Message::RequestVoteResp {
                term: self.term,
                granted: grant,
            },
        );
    }

    fn accept_leader(&mut self, from: NodeId) {
        assert!(
            self.role != Role::Leader,
            "SAFETY: node {} and node {from} are both leader in term {}",
            self.cfg.id,
            self.term
        );
        if self.role != Role::Follower {
            let t = self.term;
            self.become_follower(t, Some(from));
        }
        self.leader = Some(from);
        self.election_elapsed = 0;
    }

    fn handle_append(
        &mut self,
        from: NodeId,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
        round: u64,
    ) {
        self.accept_leader(from);
        let reply = |s: &mut Self, success: bool, index: Index| {
            let term = s.term;
            s.send(
                from,
                Message::AppendResp {
                    term,
                    success,
                    index,
                    rejected: if success { 0 } else { prev_index },
                    round,
                },
            );
        };

        let snap = self.log.snapshot_index();
        if prev_index < snap {
            // Everything up to our snapshot is committed and therefore matches
            // the leader; ask it to continue after the snapshot.
            reply(self, false, snap + 1);
            return;
        }
        match self.log.term(prev_index) {
            None => {
                let hint = self.log.last_index() + 1;
                reply(self, false, hint);
                return;
            }
            Some(t) if t != prev_term => {
                assert!(
                    prev_index > self.commit,
                    "SAFETY: node {}: committed entry {prev_index} conflicts with leader",
                    self.cfg.id
                );
                // Skip the whole conflicting term in one round trip.
                let hint = self
                    .log
                    .first_index_of_term(prev_index, t)
                    .max(self.commit + 1);
                reply(self, false, hint);
                return;
            }
            Some(_) => {}
        }

        let last_new = prev_index + entries.len() as u64;
        let mut to_append = Vec::new();
        for e in entries {
            match self.log.term(e.index) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    assert!(
                        e.index > self.commit,
                        "SAFETY: node {}: truncating committed entry {} (commit {})",
                        self.cfg.id,
                        e.index,
                        self.commit
                    );
                    self.log.truncate_from(e.index);
                    self.writes.push(WriteOp::TruncateFrom(e.index));
                    to_append.push(e);
                }
                None => to_append.push(e),
            }
        }
        if !to_append.is_empty() {
            self.writes.push(WriteOp::Append(to_append.clone()));
            for e in to_append {
                self.log.append(e);
            }
        }

        let bound = if self.cfg.mutation == Some(Mutation::FollowerCommitPastLastNew) {
            self.log.last_index()
        } else {
            last_new
        };
        let new_commit = leader_commit.min(bound);
        if new_commit > self.commit {
            self.commit = new_commit;
            self.apply_committed();
        }
        reply(self, true, last_new);
    }

    fn handle_append_resp(
        &mut self,
        from: NodeId,
        success: bool,
        index: Index,
        rejected: Index,
        round: u64,
    ) {
        if self.role != Role::Leader {
            return;
        }
        self.handle_ack(from, round);
        let last = self.log.last_index();
        let Some(pr) = self.progress.get_mut(&from) else {
            return;
        };
        if success {
            if index > pr.matched {
                pr.matched = index;
            }
            pr.next = pr.next.max(index + 1);
            // Only the answer to the batch in flight releases the next one;
            // stale or duplicated acks must not start extra streams.
            if pr.pending && index >= pr.inflight_last {
                pr.pending = false;
            }
            self.maybe_commit();
            if self.role == Role::Leader {
                let pr = &self.progress[&from];
                if !pr.pending && pr.next <= self.log.last_index() {
                    self.send_append(from, false);
                }
            }
        } else if index > 0 && rejected + 1 == pr.next {
            // A rejection of our current probe point: back off and retry.
            pr.next = index.clamp(pr.matched + 1, last + 1);
            pr.pending = false;
            self.send_append(from, false);
        }
    }

    fn handle_install_snapshot(&mut self, from: NodeId, s: Snapshot, round: u64) {
        self.accept_leader(from);
        let meta = s.meta;
        if meta.index > self.commit {
            if self.log.term(meta.index) == Some(meta.term) {
                // We already have the entry: keep the suffix after it.
                self.log.compact(meta.index, meta.term);
            } else {
                // Our log diverges or is too short: discard it entirely.
                let from_idx = self.log.snapshot_index() + 1;
                self.writes.push(WriteOp::TruncateFrom(from_idx));
                self.log = RaftLog::new(meta, Vec::new());
            }
            self.writes.push(WriteOp::Snapshot(s.clone()));
            self.sm.restore(&s.data);
            self.commit = meta.index;
            self.applied = meta.index;
            self.snapshot = Some(s);
            self.outputs.push(Output::SnapshotRestored {
                index: meta.index,
                term: meta.term,
            });
        }
        let term = self.term;
        self.send(
            from,
            Message::InstallSnapshotResp {
                term,
                last_index: meta.index.max(self.commit.min(self.log.last_index())),
                round,
            },
        );
    }

    fn handle_snapshot_resp(&mut self, from: NodeId, last_index: Index, round: u64) {
        if self.role != Role::Leader {
            return;
        }
        self.handle_ack(from, round);
        if let Some(pr) = self.progress.get_mut(&from) {
            pr.snapshot_pending = false;
            pr.pending = false;
            if last_index > pr.matched {
                pr.matched = last_index;
            }
            pr.next = pr.next.max(pr.matched + 1);
            self.maybe_commit();
            if self.role == Role::Leader {
                self.send_append(from, false);
            }
        }
    }
}
