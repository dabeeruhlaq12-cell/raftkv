//! Deterministic simulation testing.
//!
//! A whole cluster — servers, clients, network, disks and clocks — runs on one
//! thread against a virtual clock, driven by a priority queue of events. Every
//! random choice comes from one seeded [`Rng`], so a failing run replays
//! exactly from its seed (see `raftkv-sim --seed N --trace`).
//!
//! The *nemesis* injects faults while clients run a random workload:
//!
//! * process crashes (volatile state lost, disk kept) and restarts;
//! * network partitions: random splits, isolating the leader, "bridge"
//!   topologies and one-way link failures;
//! * message loss, duplication and reordering (random delays with spikes);
//! * process pauses (stop-the-world, e.g. GC or VM migration);
//! * clock drift: each node's ticks run fast or slow relative to real time.
//!
//! While running, the simulator checks Raft's safety properties on every step
//! (election safety, state-machine safety, plus the assertions inside the
//! core). At the end it heals all faults, checks that the cluster makes
//! progress again (liveness), and checks the recorded client history for
//! linearizability.

use crate::check::{self, Input, Operation, Output as HOut, Verdict};
use crate::codec::Wire;
use crate::kv::{KvStore, Op, Reply};
use crate::raft::{Config, Mutation, Output, ReadMode};
use crate::rng::Rng;
use crate::server::{ClientRequest, ClientResponse, KvServer, ReadPath};
use crate::storage::{MemDisk, MemStorage};
use crate::types::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// Microseconds of simulated time.
pub type Time = u64;
const MS: Time = 1_000;
const SEC: Time = 1_000_000;

/// A deliberately injected bug, used to show the harness catches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bug {
    Raft(Mutation),
    /// Client-session deduplication disabled.
    NoDedup,
    /// The disk acknowledges fsync but only persists every third batch.
    LyingDisk,
}

impl Bug {
    pub const ALL: [Bug; 7] = [
        Bug::Raft(Mutation::VoteNotPersisted),
        Bug::Raft(Mutation::CommitPriorTermByCount),
        Bug::Raft(Mutation::ReadWithoutQuorum),
        Bug::Raft(Mutation::NoUpToDateCheck),
        Bug::Raft(Mutation::FollowerCommitPastLastNew),
        Bug::NoDedup,
        Bug::LyingDisk,
    ];

    pub fn name(&self) -> &'static str {
        match self {
            Bug::Raft(Mutation::VoteNotPersisted) => "vote-not-persisted",
            Bug::Raft(Mutation::CommitPriorTermByCount) => "commit-prior-term-by-count",
            Bug::Raft(Mutation::ReadWithoutQuorum) => "read-without-quorum",
            Bug::Raft(Mutation::NoUpToDateCheck) => "no-up-to-date-check",
            Bug::Raft(Mutation::FollowerCommitPastLastNew) => "follower-commit-past-last-new",
            Bug::NoDedup => "no-session-dedup",
            Bug::LyingDisk => "lying-fsync",
        }
    }

    /// Whether random simulation is expected to find this bug. The Figure 8
    /// bug is masked by the leader's no-op entry in all but contrived
    /// schedules; it is covered by a targeted scenario test instead.
    pub fn sim_catchable(&self) -> bool {
        *self != Bug::Raft(Mutation::CommitPriorTermByCount)
    }

    pub fn parse(s: &str) -> Option<Bug> {
        Bug::ALL.into_iter().find(|b| b.name() == s)
    }
}

#[derive(Clone, Debug)]
pub struct Faults {
    pub crash: bool,
    pub partition: bool,
    pub loss: bool,
    pub duplicate: bool,
    pub reorder: bool,
    pub pause: bool,
    /// Maximum relative clock-rate error, e.g. 0.1 = ±10%.
    pub max_drift: f64,
}

impl Faults {
    pub fn all() -> Self {
        Faults {
            crash: true,
            partition: true,
            loss: true,
            duplicate: true,
            reorder: true,
            pause: true,
            max_drift: 0.1,
        }
    }
    pub fn none() -> Self {
        Faults {
            crash: false,
            partition: false,
            loss: false,
            duplicate: false,
            reorder: false,
            pause: false,
            max_drift: 0.0,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    pub clients: usize,
    pub keys: usize,
    /// Length of the fault-injection phase.
    pub chaos: Time,
    /// Length of the healed phase at the end.
    pub recovery: Time,
    /// Real-time length of one tick on a node with a perfect clock.
    pub tick: Time,
    /// Mean time between nemesis actions.
    pub nemesis_every: Time,
    pub faults: Faults,
    pub read_path: ReadPath,
    pub read_mode: ReadMode,
    pub snapshot_threshold: u64,
    pub max_sessions: usize,
    pub pre_vote: bool,
    pub check_quorum: bool,
    /// Max entries per Append; small values split replication into many
    /// round trips, which exposes ordering bugs.
    pub max_append: usize,
    /// Election timeout randomization in ticks; small values make split
    /// votes (several candidates in one term) common.
    pub election_jitter: u32,
    pub bug: Option<Bug>,
    /// Encode and decode every message, to exercise the wire format.
    pub codec_roundtrip: bool,
    /// Max time a client operation may stay pending after faults heal.
    pub liveness_window: Time,
    pub check_budget: u64,
    pub trace: bool,
}

impl SimConfig {
    /// A randomized configuration derived from the seed, so that a sweep over
    /// seeds also sweeps cluster sizes, snapshot thresholds and workloads.
    pub fn from_seed(seed: u64) -> Self {
        let mut r = Rng::new(seed ^ 0x5eed_c0f1);
        let clients = r.range(3, 8) as usize;
        SimConfig {
            seed,
            nodes: if r.chance(0.6) { 5 } else { 3 },
            clients,
            keys: r.range(1, 6) as usize,
            chaos: r.range(5, 20) * SEC,
            recovery: 6 * SEC,
            tick: 10 * MS,
            nemesis_every: r.range(150, 800) * MS,
            faults: Faults::all(),
            read_path: if r.chance(0.15) {
                ReadPath::Log
            } else {
                ReadPath::ReadIndex
            },
            read_mode: ReadMode::ReadIndex,
            snapshot_threshold: *r.pick(&[8, 25, 100, 400, 0]),
            // A tight session table: retried registrations evict live sessions,
            // which exercises the SessionExpired path.
            max_sessions: if r.chance(0.2) { clients } else { 1024 },
            pre_vote: r.chance(0.7),
            check_quorum: r.chance(0.7),
            max_append: *r.pick(&[1, 3, 32, 32]),
            election_jitter: *r.pick(&[2, 3, 10, 10]),
            bug: None,
            codec_roundtrip: true,
            liveness_window: 4 * SEC,
            check_budget: 20_000_000,
            trace: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// A Raft safety property or internal assertion was violated.
    Safety,
    /// The client history is not linearizable.
    Linearizability,
    /// The cluster did not recover after all faults healed.
    Liveness,
}

#[derive(Clone, Debug)]
pub struct Failure {
    pub kind: FailureKind,
    pub detail: String,
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub ops_ok: u64,
    pub ops_unknown: u64,
    pub reads: u64,
    pub writes: u64,
    pub max_term: Term,
    pub leaders_elected: u64,
    pub crashes: u64,
    pub partitions: u64,
    pub pauses: u64,
    pub snapshots_installed: u64,
    pub messages: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub fsyncs: u64,
    pub events: u64,
    pub check_steps: u64,
    pub sim_time: Time,
}

#[derive(Clone, Debug)]
pub struct SimResult {
    pub seed: u64,
    pub failure: Option<Failure>,
    pub stats: Stats,
    /// Hash of every event processed; equal seeds must give equal hashes.
    pub trace_hash: u64,
    pub history: Vec<Operation>,
}

impl SimResult {
    pub fn ok(&self) -> bool {
        self.failure.is_none()
    }
}

// ---------------------------------------------------------------------------

enum Event {
    Tick {
        node: usize,
        inc: u64,
    },
    Deliver {
        env: Envelope,
    },
    ToServer {
        node: usize,
        client: usize,
        token: u64,
        req: ClientRequest,
    },
    ToClient {
        client: usize,
        token: u64,
        resp: ClientResponse,
    },
    ClientWake {
        client: usize,
        token: u64,
    },
    ClientTimeout {
        client: usize,
        token: u64,
        attempt: u64,
    },
    /// `chain`: schedule the next nemesis action afterwards.
    Nemesis {
        chain: bool,
    },
    Restart {
        node: usize,
    },
    Heal,
}

struct NodeSlot {
    server: Option<KvServer>,
    disk: Rc<RefCell<MemDisk>>,
    /// Ticks per tick-length of real time (1.0 = perfect clock).
    rate: f64,
    paused_until: Time,
    inc: u64,
    last_applied: Index,
}

enum Pending {
    Idle,
    Register,
    Op {
        hist: usize,
        req: ClientRequest,
        since: Time,
    },
}

struct Client {
    session: Option<u64>,
    seq: u64,
    target: usize,
    pending: Pending,
    token: u64,
    attempt: u64,
    counter: u64,
}

struct World {
    cfg: SimConfig,
    rng: Rng,
    now: Time,
    seq: u64,
    queue: BTreeMap<(Time, u64), Event>,
    nodes: Vec<NodeSlot>,
    clients: Vec<Client>,
    /// blocked[a][b]: messages from server a to server b are dropped.
    blocked: Vec<Vec<bool>>,
    loss: f64,
    dup: f64,
    spike: f64,
    healed: bool,
    heal_at: Time,
    stop_at: Time,
    end_at: Time,
    history: Vec<Operation>,
    hclock: u64,
    req_routes: BTreeMap<u64, (usize, u64)>,
    next_req: u64,
    leaders: BTreeMap<Term, NodeId>,
    applied: BTreeMap<Index, (Term, u64)>,
    last_completion: Time,
    failure: Option<Failure>,
    stats: Stats,
    hash: u64,
    trace: std::collections::VecDeque<String>,
}

fn mix(h: &mut u64, v: u64) {
    *h ^= v;
    *h = h.wrapping_mul(0x0100_0000_01b3).rotate_left(5);
}

impl World {
    fn new(cfg: SimConfig) -> Self {
        let mut rng = Rng::new(cfg.seed);
        let n = cfg.nodes;
        let nodes = (0..n)
            .map(|_| NodeSlot {
                server: None,
                disk: MemDisk::new(),
                rate: 1.0,
                paused_until: 0,
                inc: 0,
                last_applied: 0,
            })
            .collect();
        let clients = (0..cfg.clients)
            .map(|_| Client {
                session: None,
                seq: 0,
                target: rng.below(n as u64) as usize,
                pending: Pending::Idle,
                token: 0,
                attempt: 0,
                counter: 0,
            })
            .collect();
        let heal_at = cfg.chaos;
        let end_at = cfg.chaos + cfg.recovery;
        World {
            stop_at: end_at - cfg.liveness_window / 2,
            heal_at,
            end_at,
            rng,
            now: 0,
            seq: 0,
            queue: BTreeMap::new(),
            nodes,
            clients,
            blocked: vec![vec![false; n]; n],
            loss: 0.0,
            dup: 0.0,
            spike: 0.0,
            healed: false,
            history: Vec::new(),
            hclock: 0,
            req_routes: BTreeMap::new(),
            next_req: 1,
            leaders: BTreeMap::new(),
            applied: BTreeMap::new(),
            last_completion: 0,
            failure: None,
            stats: Stats::default(),
            hash: 0xcbf2_9ce4_8422_2325,
            trace: std::collections::VecDeque::new(),
            cfg,
        }
    }

    fn log(&mut self, msg: impl FnOnce() -> String) {
        if self.cfg.trace {
            let line = msg();
            // Keep the tail only: the interesting part is just before a failure.
            if self.trace.len() >= 20_000 {
                self.trace.pop_front();
            }
            self.trace
                .push_back(format!("{:>10.3}ms  {line}\n", self.now as f64 / 1000.0));
        }
    }

    fn at(&mut self, t: Time, ev: Event) {
        self.seq += 1;
        self.queue.insert((t, self.seq), ev);
    }

    fn fail(&mut self, kind: FailureKind, detail: String) {
        if self.failure.is_none() {
            self.log(|| format!("FAILURE {kind:?}: {detail}"));
            self.failure = Some(Failure { kind, detail });
        }
    }

    fn raft_config(&self, id: NodeId) -> Config {
        let mut c = Config::new(id, (1..=self.cfg.nodes as u64).collect());
        c.election_ticks = 10;
        c.election_jitter = self.cfg.election_jitter;
        c.heartbeat_ticks = 2;
        c.lease_ticks = 7;
        c.max_append_entries = self.cfg.max_append;
        c.pre_vote = self.cfg.pre_vote;
        // Leases are only sound with check-quorum.
        c.check_quorum = self.cfg.check_quorum || self.cfg.read_mode == ReadMode::Lease;
        c.snapshot_threshold = self.cfg.snapshot_threshold;
        c.read_mode = self.cfg.read_mode;
        c.seed = self.cfg.seed.wrapping_mul(31).wrapping_add(id);
        if let Some(Bug::Raft(m)) = self.cfg.bug {
            c.mutation = Some(m);
        }
        c
    }

    fn start_node(&mut self, i: usize) {
        let slot = &mut self.nodes[i];
        slot.inc += 1;
        if self.cfg.bug == Some(Bug::LyingDisk) {
            slot.disk.borrow_mut().lying_every = Some(3);
        }
        let mut kv = KvStore::new(self.cfg.max_sessions);
        kv.dedup = self.cfg.bug != Some(Bug::NoDedup);
        let storage = Box::new(MemStorage::new(slot.disk.clone()));
        let cfg = self.raft_config(i as u64 + 1);
        let server = KvServer::new(cfg, storage, kv)
            .expect("mem storage cannot fail")
            .with_read_path(self.cfg.read_path)
            .with_recording();
        let applied = server.node().applied_index();
        let slot = &mut self.nodes[i];
        slot.server = Some(server);
        slot.last_applied = applied;
        let inc = slot.inc;
        let first = self.now + self.rng.range(1, self.cfg.tick);
        self.at(first, Event::Tick { node: i, inc });
    }

    fn crash_node(&mut self, i: usize) {
        if self.nodes[i].server.take().is_some() {
            self.nodes[i].disk.borrow_mut().crash();
            self.nodes[i].inc += 1;
            self.stats.crashes += 1;
            self.log(|| format!("nemesis: crash n{}", i + 1));
        }
    }

    fn alive(&self, i: usize) -> bool {
        self.nodes[i].server.is_some()
    }

    fn leader(&self) -> Option<usize> {
        // The live leader with the highest term.
        (0..self.nodes.len())
            .filter_map(|i| {
                let s = self.nodes[i].server.as_ref()?;
                s.node().is_leader().then(|| (s.node().term(), i))
            })
            .max()
            .map(|(_, i)| i)
    }

    // ----- network ---------------------------------------------------------

    fn delay(&mut self) -> Time {
        let base = self.rng.range(200, 3 * MS);
        if self.spike > 0.0 && self.rng.chance(self.spike) {
            base + self.rng.range(5 * MS, 150 * MS)
        } else {
            base
        }
    }

    fn send(&mut self, mut env: Envelope) {
        self.stats.messages += 1;
        if self.cfg.codec_roundtrip {
            env = Envelope::from_bytes(&env.to_bytes()).expect("codec roundtrip");
        }
        let (a, b) = (env.from as usize - 1, env.to as usize - 1);
        if self.blocked[a][b] || (self.loss > 0.0 && self.rng.chance(self.loss)) {
            self.stats.dropped += 1;
            return;
        }
        let d = self.delay();
        if self.dup > 0.0 && self.rng.chance(self.dup) {
            self.stats.duplicated += 1;
            let d2 = self.delay();
            self.at(self.now + d2, Event::Deliver { env: env.clone() });
        }
        self.at(self.now + d, Event::Deliver { env });
    }

    fn client_delay(&mut self) -> Option<Time> {
        // Client links lose and delay messages but are never partitioned, so
        // clients can keep talking to a deposed leader.
        if self.loss > 0.0 && self.rng.chance(self.loss / 2.0) {
            return None;
        }
        Some(self.delay())
    }

    // ----- server plumbing -----------------------------------------------

    fn hard_state(&self, i: usize) -> Option<(Term, Option<NodeId>)> {
        let s = self.nodes[i].server.as_ref()?;
        Some((s.node().term(), s.node().voted_for()))
    }

    /// Crash points: right after a node makes its term or vote durable, crash
    /// it with some probability and bring it back a moment later. These are
    /// the moments where a missing fsync or a mis-ordered write would show.
    fn maybe_crash_point(&mut self, i: usize, before: Option<(Term, Option<NodeId>)>) {
        if self.healed || !self.cfg.faults.crash {
            return;
        }
        if before.is_some() && before != self.hard_state(i) && self.rng.chance(0.1) {
            self.log(|| {
                format!(
                    "nemesis: crash point on n{} after a durable vote/term change",
                    i + 1
                )
            });
            self.crash_node(i);
            // Often restart before in-flight messages arrive.
            let d = if self.rng.chance(0.5) {
                self.rng.range(1, 300)
            } else {
                self.rng.range(1, 20 * MS)
            };
            self.at(self.now + d, Event::Restart { node: i });
        }
    }

    fn drain(&mut self, i: usize) {
        let Some(server) = self.nodes[i].server.as_mut() else {
            return;
        };
        let msgs = server.take_messages();
        let resps = server.take_responses();
        let events = server.take_events();
        let (is_leader, term) = (server.node().is_leader(), server.node().term());
        let id = i as NodeId + 1;

        if is_leader {
            match self.leaders.get(&term) {
                Some(&other) if other != id => self.fail(
                    FailureKind::Safety,
                    format!("election safety: n{other} and n{id} both leader in term {term}"),
                ),
                Some(_) => {}
                None => {
                    self.leaders.insert(term, id);
                    self.stats.leaders_elected += 1;
                    self.stats.max_term = self.stats.max_term.max(term);
                    self.log(|| format!("n{id} became leader in term {term}"));
                }
            }
        }
        for ev in events {
            match ev {
                Output::Applied {
                    index,
                    term,
                    digest,
                    ..
                } => {
                    let expect = self.nodes[i].last_applied + 1;
                    if index != expect {
                        self.fail(
                            FailureKind::Safety,
                            format!("n{id} applied {index} but expected {expect}"),
                        );
                    }
                    self.nodes[i].last_applied = index;
                    match self.applied.get(&index) {
                        Some(&(t, d)) if (t, d) != (term, digest) => self.fail(
                            FailureKind::Safety,
                            format!(
                                "state machine safety: n{id} applied entry {index} \
                                 (term {term}) but another node applied term {t} there"
                            ),
                        ),
                        Some(_) => {}
                        None => {
                            self.applied.insert(index, (term, digest));
                        }
                    }
                }
                Output::SnapshotRestored { index, term } => {
                    self.stats.snapshots_installed += 1;
                    if let Some(&(t, _)) = self.applied.get(&index) {
                        if t != term {
                            self.fail(
                                FailureKind::Safety,
                                format!("n{id} installed a snapshot at {index} with term {term}, but entry {index} was applied with term {t}"),
                            );
                        }
                    }
                    self.nodes[i].last_applied = index;
                }
                _ => {}
            }
        }
        for env in msgs {
            self.send(env);
        }
        for (req, resp) in resps {
            if let Some((client, token)) = self.req_routes.remove(&req) {
                if let Some(d) = self.client_delay() {
                    let resp = if self.cfg.codec_roundtrip {
                        ClientResponse::from_bytes(&resp.to_bytes()).expect("codec")
                    } else {
                        resp
                    };
                    self.at(
                        self.now + d,
                        Event::ToClient {
                            client,
                            token,
                            resp,
                        },
                    );
                }
            }
        }
    }

    /// Is node `i` unable to run right now? If so, defer the event.
    fn deferred(&mut self, i: usize, ev: Event) -> Option<Event> {
        if self.now < self.nodes[i].paused_until {
            let t = self.nodes[i].paused_until;
            self.at(t, ev);
            return None;
        }
        Some(ev)
    }

    // ----- clients -----------------------------------------------------------

    fn client_next(&mut self, c: usize) {
        let token = {
            let cl = &mut self.clients[c];
            cl.token += 1;
            cl.attempt = 0;
            cl.token
        };
        if self.clients[c].session.is_none() {
            self.clients[c].pending = Pending::Register;
            self.client_send(c, token);
            return;
        }
        if self.now >= self.stop_at {
            self.clients[c].pending = Pending::Idle;
            return;
        }
        let key = format!("k{}", self.rng.below(self.cfg.keys as u64)).into_bytes();
        let cl = &mut self.clients[c];
        cl.counter += 1;
        let tag = format!("{}.{};", c, cl.counter).into_bytes();
        let roll = self.rng.below(100);
        let (input, op) = match roll {
            0..=39 => (Input::Get, None),
            40..=59 => (
                Input::Put(tag.clone()),
                Some(Op::Put {
                    key: key.clone(),
                    value: tag,
                }),
            ),
            60..=84 => (
                Input::Append(tag.clone()),
                Some(Op::Append {
                    key: key.clone(),
                    value: tag,
                }),
            ),
            85..=89 => (Input::Delete, Some(Op::Delete { key: key.clone() })),
            _ => {
                // CAS from whatever this client last saw is unlikely to
                // succeed; from "absent" or a fresh put is more interesting.
                let expected = if self.rng.chance(0.5) {
                    None
                } else {
                    Some(tag.clone())
                };
                let new = Some(format!("cas{}.{};", c, self.clients[c].counter).into_bytes());
                (
                    Input::Cas {
                        expected: expected.clone(),
                        new: new.clone(),
                    },
                    Some(Op::Cas {
                        key: key.clone(),
                        expected,
                        new,
                    }),
                )
            }
        };
        let req = match op {
            None => {
                self.stats.reads += 1;
                ClientRequest::Read { key: key.clone() }
            }
            Some(op) => {
                self.stats.writes += 1;
                let cl = &mut self.clients[c];
                cl.seq += 1;
                ClientRequest::Write {
                    client: cl.session.unwrap(),
                    seq: cl.seq,
                    op,
                }
            }
        };
        self.hclock += 1;
        let hist = self.history.len();
        self.history.push(Operation {
            client: c as u64,
            key,
            input,
            output: HOut::Unknown,
            call: self.hclock,
            ret: u64::MAX,
        });
        self.clients[c].pending = Pending::Op {
            hist,
            req,
            since: self.now,
        };
        self.client_send(c, token);
    }

    fn client_send(&mut self, c: usize, token: u64) {
        let req = match &self.clients[c].pending {
            Pending::Idle => return,
            Pending::Register => ClientRequest::Register,
            Pending::Op { req, .. } => req.clone(),
        };
        let cl = &mut self.clients[c];
        cl.attempt += 1;
        let (node, attempt) = (cl.target, cl.attempt);
        self.at(
            self.now + 250 * MS,
            Event::ClientTimeout {
                client: c,
                token,
                attempt,
            },
        );
        if let Some(d) = self.client_delay() {
            self.at(
                self.now + d,
                Event::ToServer {
                    node,
                    client: c,
                    token,
                    req,
                },
            );
        }
    }

    fn client_retry(&mut self, c: usize, token: u64, hint: Option<NodeId>, backoff: Time) {
        let n = self.cfg.nodes as u64;
        let cl = &mut self.clients[c];
        cl.target = match hint {
            Some(h) if (h as usize) <= self.cfg.nodes && h as usize - 1 != cl.target => {
                h as usize - 1
            }
            _ => ((cl.target as u64 + 1 + self.rng.below(n - 1)) % n) as usize,
        };
        cl.attempt = cl.attempt.wrapping_add(1); // invalidate the outstanding timeout
        self.at(self.now + backoff, Event::ClientWake { client: c, token });
    }

    fn client_complete(&mut self, c: usize, output: Option<HOut>) {
        if let Pending::Op { hist, .. } =
            std::mem::replace(&mut self.clients[c].pending, Pending::Idle)
        {
            match output {
                Some(o) => {
                    self.hclock += 1;
                    self.history[hist].output = o;
                    self.history[hist].ret = self.hclock;
                    self.stats.ops_ok += 1;
                    self.last_completion = self.now;
                }
                None => self.stats.ops_unknown += 1,
            }
        }
        let think = self.rng.range(0, 20 * MS);
        let token = self.clients[c].token;
        self.at(self.now + think, Event::ClientWake { client: c, token });
        // Force a fresh operation on wake.
        self.clients[c].attempt = u64::MAX;
    }

    fn client_recv(&mut self, c: usize, token: u64, resp: ClientResponse) {
        if token != self.clients[c].token {
            return; // response to an operation that already finished
        }
        match (&self.clients[c].pending, resp) {
            (Pending::Idle, _) => {}
            (_, ClientResponse::NotLeader { leader }) => {
                self.client_retry(c, token, leader, 10 * MS)
            }
            (_, ClientResponse::Retry) => self.client_retry(c, token, None, 10 * MS),
            (_, ClientResponse::Status(_)) => {}
            (Pending::Register, ClientResponse::Reply(Reply::Registered { client })) => {
                self.clients[c].session = Some(client);
                self.clients[c].seq = 0;
                self.clients[c].pending = Pending::Idle;
                self.client_next(c);
            }
            (Pending::Register, ClientResponse::Reply(r)) => self.fail(
                FailureKind::Safety,
                format!("unexpected reply to register: {r:?}"),
            ),
            (Pending::Op { hist, .. }, ClientResponse::Reply(r)) => {
                let input = self.history[*hist].input.clone();
                let out = match (input, r) {
                    (_, Reply::SessionExpired) => {
                        // Our session was evicted; an earlier attempt of this
                        // op may or may not have applied.
                        self.clients[c].session = None;
                        None
                    }
                    (Input::Get, Reply::Value(v)) => Some(HOut::Value(v)),
                    (Input::Cas { .. }, Reply::Cas { ok, .. }) => Some(HOut::Cas(ok)),
                    (Input::Put(_) | Input::Append(_) | Input::Delete, Reply::Ok) => Some(HOut::Ok),
                    (i, r) => {
                        self.fail(
                            FailureKind::Safety,
                            format!("client {c}: reply {r:?} does not match request {i:?}"),
                        );
                        return;
                    }
                };
                self.client_complete(c, out);
            }
        }
    }

    // ----- nemesis -----------------------------------------------------------

    fn nemesis(&mut self) {
        let f = self.cfg.faults.clone();
        let n = self.cfg.nodes;
        let mut actions: Vec<(&str, u32)> = Vec::new();
        if f.crash {
            actions.extend([
                ("crash", 3),
                ("crash-leader", 2),
                ("restart", 4),
                ("bounce", 3),
            ]);
        }
        if f.partition {
            actions.extend([
                ("split", 2),
                ("isolate-leader", 3),
                ("bridge", 1),
                ("one-way", 1),
                ("heal", 4),
            ]);
        }
        if f.pause {
            actions.extend([("pause", 1), ("pause-leader", 2)]);
        }
        if f.max_drift > 0.0 {
            actions.push(("drift", 2));
        }
        if f.loss || f.duplicate || f.reorder {
            actions.push(("net", 3));
        }
        if actions.is_empty() {
            return;
        }
        let total: u32 = actions.iter().map(|a| a.1).sum();
        let mut roll = self.rng.below(total as u64) as u32;
        let mut action = actions[0].0;
        for (a, w) in &actions {
            if roll < *w {
                action = a;
                break;
            }
            roll -= w;
        }
        let leader = self.leader();
        match action {
            "crash" | "crash-leader" => {
                let alive: Vec<usize> = (0..n).filter(|&i| self.alive(i)).collect();
                if alive.len() > 1 {
                    let i = match (action, leader) {
                        ("crash-leader", Some(l)) => l,
                        _ => *self.rng.pick(&alive),
                    };
                    self.crash_node(i);
                }
            }
            "bounce" => {
                // Crash and restart almost immediately, losing volatile state
                // in the middle of whatever was happening (often an election).
                let i = match leader {
                    Some(l) if self.rng.chance(0.3) => l,
                    _ => self.rng.below(n as u64) as usize,
                };
                if self.alive(i) {
                    self.crash_node(i);
                    let t = self.now + self.rng.range(1, 30 * MS);
                    self.at(t, Event::Restart { node: i });
                    // Bounces tend to cluster around elections; sometimes
                    // follow up with another one shortly after.
                    if self.rng.chance(0.5) {
                        let t2 = self.now + self.rng.range(50 * MS, 400 * MS);
                        self.at(t2, Event::Nemesis { chain: false });
                    }
                }
            }
            "restart" => {
                let dead: Vec<usize> = (0..n).filter(|&i| !self.alive(i)).collect();
                if !dead.is_empty() {
                    let i = *self.rng.pick(&dead);
                    self.log(|| format!("nemesis: restart n{}", i + 1));
                    self.start_node(i);
                }
            }
            "split" => {
                let mut ids: Vec<usize> = (0..n).collect();
                self.rng.shuffle(&mut ids);
                let k = self.rng.range(1, n as u64 / 2) as usize;
                let side: Vec<bool> = (0..n).map(|i| ids[..k].contains(&i)).collect();
                for a in 0..n {
                    for b in 0..n {
                        self.blocked[a][b] = side[a] != side[b];
                    }
                }
                self.stats.partitions += 1;
                self.log(|| format!("nemesis: split {:?}", &ids[..k]));
            }
            "isolate-leader" => {
                if let Some(l) = leader {
                    for x in 0..n {
                        if x != l {
                            self.blocked[l][x] = true;
                            self.blocked[x][l] = true;
                        }
                    }
                    self.stats.partitions += 1;
                    self.log(|| format!("nemesis: isolate leader n{}", l + 1));
                }
            }
            "bridge" => {
                // Two halves that only meet at one bridge node.
                let mut ids: Vec<usize> = (0..n).collect();
                self.rng.shuffle(&mut ids);
                let bridge = ids[0];
                let half = (n - 1) / 2;
                let left: Vec<usize> = ids[1..1 + half].to_vec();
                for a in 0..n {
                    for b in 0..n {
                        let side = |x: usize| {
                            if x == bridge {
                                0
                            } else if left.contains(&x) {
                                1
                            } else {
                                2
                            }
                        };
                        let (sa, sb) = (side(a), side(b));
                        self.blocked[a][b] = sa != 0 && sb != 0 && sa != sb;
                    }
                }
                self.stats.partitions += 1;
                self.log(|| format!("nemesis: bridge via n{}", bridge + 1));
            }
            "one-way" => {
                let a = self.rng.below(n as u64) as usize;
                let mut b = self.rng.below(n as u64) as usize;
                if a == b {
                    b = (b + 1) % n;
                }
                self.blocked[a][b] = true;
                self.stats.partitions += 1;
                self.log(|| format!("nemesis: drop n{}->n{}", a + 1, b + 1));
            }
            "heal" => {
                self.blocked = vec![vec![false; n]; n];
                self.log(|| "nemesis: heal partitions".to_string());
            }
            "pause" | "pause-leader" => {
                let i = match (action, leader) {
                    ("pause-leader", Some(l)) => l,
                    _ => self.rng.below(n as u64) as usize,
                };
                let d = self.rng.range(50 * MS, 2 * SEC);
                self.nodes[i].paused_until = self.now + d;
                self.stats.pauses += 1;
                self.log(|| format!("nemesis: pause n{} for {}ms", i + 1, d / MS));
            }
            "drift" => {
                let i = self.rng.below(n as u64) as usize;
                let m = self.cfg.faults.max_drift;
                self.nodes[i].rate = 1.0 - m + 2.0 * m * self.rng.f64();
                let r = self.nodes[i].rate;
                self.log(|| format!("nemesis: n{} clock rate {r:.3}", i + 1));
            }
            "net" => {
                self.loss = if f.loss {
                    *self.rng.pick(&[0.0, 0.0, 0.02, 0.1, 0.3])
                } else {
                    0.0
                };
                self.dup = if f.duplicate {
                    *self.rng.pick(&[0.0, 0.01, 0.05])
                } else {
                    0.0
                };
                self.spike = if f.reorder {
                    *self.rng.pick(&[0.0, 0.05, 0.2])
                } else {
                    0.0
                };
                let (l, d, s) = (self.loss, self.dup, self.spike);
                self.log(|| format!("nemesis: net loss={l} dup={d} spike={s}"));
            }
            _ => unreachable!(),
        }
    }

    fn heal(&mut self) {
        let n = self.cfg.nodes;
        self.healed = true;
        self.blocked = vec![vec![false; n]; n];
        self.loss = 0.0;
        self.dup = 0.0;
        self.spike = 0.0;
        for i in 0..n {
            self.nodes[i].paused_until = self.nodes[i].paused_until.min(self.now);
            if !self.alive(i) {
                self.start_node(i);
            }
        }
        self.log(|| "heal: all faults cleared".to_string());
    }

    // ----- main loop -----------------------------------------------------------

    fn run(&mut self) {
        let c = &self.cfg;
        let line = format!(
            "config: {} nodes, {} clients, {} keys, chaos {}s, pre_vote={} check_quorum={} \
             max_append={} election_jitter={} snapshot_threshold={} max_sessions={} read={:?}/{:?} bug={:?}",
            c.nodes, c.clients, c.keys, c.chaos / SEC, c.pre_vote, c.check_quorum, c.max_append,
            c.election_jitter, c.snapshot_threshold, c.max_sessions, c.read_path, c.read_mode, c.bug
        );
        self.log(|| line);
        for i in 0..self.cfg.nodes {
            self.start_node(i);
        }
        for c in 0..self.cfg.clients {
            let t = self.rng.range(0, 50 * MS);
            self.at(
                t,
                Event::ClientWake {
                    client: c,
                    token: 0,
                },
            );
            self.clients[c].attempt = u64::MAX;
        }
        let first = self.rng.range(100 * MS, 2 * self.cfg.nemesis_every);
        self.at(first, Event::Nemesis { chain: true });
        let heal_at = self.heal_at;
        self.at(heal_at, Event::Heal);

        while let Some(((t, _), ev)) = self.queue.pop_first() {
            if t > self.end_at || self.failure.is_some() {
                break;
            }
            self.now = t;
            self.stats.events += 1;
            if self.queue.len() > 500_000 || self.stats.events > 3_000_000 {
                self.fail(
                    FailureKind::Liveness,
                    format!(
                        "event storm: {} queued events, {} processed",
                        self.queue.len(),
                        self.stats.events
                    ),
                );
                break;
            }
            mix(&mut self.hash, t);
            self.dispatch(ev);
        }
        self.stats.sim_time = self.now;
        self.stats.fsyncs = self.nodes.iter().map(|n| n.disk.borrow().fsyncs).sum();
    }

    fn dispatch(&mut self, ev: Event) {
        match ev {
            Event::Tick { node, inc } => {
                if self.nodes[node].inc != inc || !self.alive(node) {
                    return;
                }
                if self.deferred(node, Event::Tick { node, inc }).is_none() {
                    return;
                }
                mix(&mut self.hash, 1 + node as u64);
                let before = self.hard_state(node);
                self.nodes[node].server.as_mut().unwrap().tick();
                self.drain(node);
                self.maybe_crash_point(node, before);
                if !self.alive(node) {
                    return;
                }
                let period = (self.cfg.tick as f64 / self.nodes[node].rate) as Time;
                self.at(self.now + period.max(1), Event::Tick { node, inc });
            }
            Event::Deliver { env } => {
                let (a, b) = (env.from as usize - 1, env.to as usize - 1);
                if self.blocked[a][b] {
                    self.stats.dropped += 1;
                    return;
                }
                if !self.alive(b) {
                    return;
                }
                let Some(Event::Deliver { env }) = self.deferred(b, Event::Deliver { env }) else {
                    return;
                };
                mix(
                    &mut self.hash,
                    100 + env.msg.term() * 7 + env.from * 3 + env.to,
                );
                if self.cfg.trace {
                    let s = format!("n{} -> n{}: {:?}", env.from, env.to, env.msg);
                    let s = if s.len() > 200 {
                        format!("{}…", &s[..200])
                    } else {
                        s
                    };
                    self.log(|| s);
                }
                let before = self.hard_state(b);
                self.nodes[b].server.as_mut().unwrap().step(env);
                self.drain(b);
                self.maybe_crash_point(b, before);
            }
            Event::ToServer {
                node,
                client,
                token,
                req,
            } => {
                if !self.alive(node) {
                    return;
                }
                let Some(Event::ToServer {
                    node,
                    client,
                    token,
                    req,
                }) = self.deferred(
                    node,
                    Event::ToServer {
                        node,
                        client,
                        token,
                        req,
                    },
                )
                else {
                    return;
                };
                let id = self.next_req;
                self.next_req += 1;
                self.req_routes.insert(id, (client, token));
                mix(&mut self.hash, 200 + client as u64);
                let req = if self.cfg.codec_roundtrip {
                    ClientRequest::from_bytes(&req.to_bytes()).expect("codec")
                } else {
                    req
                };
                self.log(|| format!("client {client} -> n{}: {req:?}", node + 1));
                self.nodes[node]
                    .server
                    .as_mut()
                    .unwrap()
                    .handle_client(id, req);
                self.drain(node);
            }
            Event::ToClient {
                client,
                token,
                resp,
            } => {
                mix(&mut self.hash, 300 + client as u64);
                self.log(|| format!("client {client} <- {resp:?}"));
                self.client_recv(client, token, resp);
            }
            Event::ClientWake { client, token } => {
                if token != self.clients[client].token {
                    return;
                }
                if self.clients[client].attempt == u64::MAX {
                    self.client_next(client);
                } else {
                    self.client_send(client, token);
                }
            }
            Event::ClientTimeout {
                client,
                token,
                attempt,
            } => {
                let cl = &self.clients[client];
                if cl.token == token
                    && cl.attempt == attempt
                    && !matches!(cl.pending, Pending::Idle)
                {
                    self.client_retry(client, token, None, 0);
                }
            }
            Event::Nemesis { chain } => {
                if !self.healed {
                    self.nemesis();
                    if !chain {
                        return;
                    }
                    let next = self.now
                        + self
                            .rng
                            .range(self.cfg.nemesis_every / 2, self.cfg.nemesis_every * 3 / 2);
                    if next < self.heal_at {
                        self.at(next, Event::Nemesis { chain: true });
                    }
                }
            }
            Event::Restart { node } => {
                if !self.alive(node) && !self.healed {
                    self.log(|| format!("nemesis: restart n{}", node + 1));
                    self.start_node(node);
                }
            }
            Event::Heal => self.heal(),
        }
    }

    fn finish(&mut self) {
        if self.failure.is_some() {
            return;
        }
        // Liveness: after healing, nothing may stay pending for too long, and
        // the cluster must have completed something.
        let window = self.cfg.liveness_window;
        if self.last_completion < self.heal_at {
            self.fail(
                FailureKind::Liveness,
                format!(
                    "no operation completed in the {}ms after faults healed",
                    (self.end_at - self.heal_at) / MS
                ),
            );
            return;
        }
        for c in 0..self.clients.len() {
            if let Pending::Op { since, hist, .. } = self.clients[c].pending {
                let stuck_from = since.max(self.heal_at);
                if self.end_at.saturating_sub(stuck_from) > window {
                    let op = format!("{:?}", self.history[hist].input);
                    self.fail(
                        FailureKind::Liveness,
                        format!(
                            "client {c}: {op} pending for {}ms after heal",
                            (self.end_at - stuck_from) / MS
                        ),
                    );
                    return;
                }
            }
        }
        // Linearizability of everything the clients observed.
        let report = check::check(&self.history, self.cfg.check_budget);
        self.stats.check_steps = report.search_steps;
        match report.verdict {
            Verdict::Linearizable => {}
            Verdict::Violation { .. } => {
                self.fail(FailureKind::Linearizability, report.to_string())
            }
            Verdict::Inconclusive { .. } => {
                // Not a failure of the system, but never silently pass.
                self.fail(FailureKind::Linearizability, report.to_string())
            }
        }
    }
}

/// Run one simulation. Panics inside the system under test (the Raft core's
/// safety assertions) are caught and reported as safety failures. (Callers
/// that run many seeds may want to install a silent panic hook.) Returns the
/// result and, if `cfg.trace` is set, a human-readable event trace.
pub fn run(cfg: SimConfig) -> (SimResult, String) {
    let seed = cfg.seed;
    let mut w = World::new(cfg);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        w.run();
        w.finish();
    }));
    if let Err(p) = outcome {
        let msg = p
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "panic".into());
        w.failure = None;
        w.fail(FailureKind::Safety, format!("panic: {msg}"));
    }
    let result = SimResult {
        seed,
        failure: w.failure.clone(),
        stats: w.stats.clone(),
        trace_hash: w.hash,
        history: std::mem::take(&mut w.history),
    };
    (result, w.trace.drain(..).collect())
}
