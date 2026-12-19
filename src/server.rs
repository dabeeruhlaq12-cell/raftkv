//! A sans-IO key-value server: a [`RaftNode`] running a [`KvStore`], plus the
//! bookkeeping that turns client requests into proposals or ReadIndex reads
//! and turns applied entries back into client responses.
//!
//! Both the deterministic simulator and the real TCP server drive this type,
//! so the simulator tests exactly the request-handling code that ships.

use crate::codec::{DResult, Dec, DecodeError, Enc, Wire};
use crate::kv::{Command, Key, KvStore, Op, Reply};
use crate::raft::{Config, NotLeader, Output, RaftNode, Status};
use crate::storage::Storage;
use crate::types::*;
use std::collections::BTreeMap;

/// Opaque id the driver uses to route a response back to its client.
pub type ReqId = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientRequest {
    Register,
    Write {
        client: u64,
        seq: u64,
        op: Op,
    },
    /// Linearizable read of one key.
    Read {
        key: Key,
    },
    Status,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResponse {
    Reply(Reply),
    NotLeader {
        leader: Option<NodeId>,
    },
    /// The outcome is unknown (e.g. leadership changed); retry the same
    /// request. Session deduplication makes write retries safe.
    Retry,
    Status(Status),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPath {
    /// ReadIndex or lease, depending on the Raft config.
    ReadIndex,
    /// Send reads through the log like writes (slow, simplest to reason about).
    Log,
}

pub struct KvServer {
    node: RaftNode<KvStore>,
    read_path: ReadPath,
    pending_writes: BTreeMap<Index, (Term, ReqId)>,
    pending_reads: BTreeMap<u64, (ReqId, Key)>,
    next_ctx: u64,
    leader_term: Option<Term>,
    responses: Vec<(ReqId, ClientResponse)>,
    /// Applied/restored outputs, kept only if `record` is set (simulator).
    record: bool,
    events: Vec<Output>,
}

impl KvServer {
    pub fn new(cfg: Config, storage: Box<dyn Storage>, kv: KvStore) -> std::io::Result<Self> {
        Ok(KvServer {
            node: RaftNode::new(cfg, storage, kv)?,
            read_path: ReadPath::ReadIndex,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_ctx: 1,
            leader_term: None,
            responses: Vec::new(),
            record: false,
            events: Vec::new(),
        })
    }

    pub fn with_read_path(mut self, p: ReadPath) -> Self {
        self.read_path = p;
        self
    }

    pub fn with_recording(mut self) -> Self {
        self.record = true;
        self
    }

    pub fn node(&self) -> &RaftNode<KvStore> {
        &self.node
    }

    pub fn tick(&mut self) {
        self.node.tick();
        self.after();
    }

    pub fn step(&mut self, env: Envelope) {
        self.node.step(env);
        self.after();
    }

    pub fn take_messages(&mut self) -> Vec<Envelope> {
        self.node.take_messages()
    }

    pub fn take_responses(&mut self) -> Vec<(ReqId, ClientResponse)> {
        std::mem::take(&mut self.responses)
    }

    pub fn take_events(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.events)
    }

    pub fn handle_client(&mut self, id: ReqId, req: ClientRequest) {
        let res = match req {
            ClientRequest::Status => {
                self.responses
                    .push((id, ClientResponse::Status(self.node.status())));
                return;
            }
            ClientRequest::Register => self.propose(id, Command::Register),
            ClientRequest::Write { client, seq, op } => {
                self.propose(id, Command::Op { client, seq, op })
            }
            ClientRequest::Read { key } => match self.read_path {
                ReadPath::Log => self.propose(
                    id,
                    Command::Op {
                        client: 0,
                        seq: 0,
                        op: Op::Get { key },
                    },
                ),
                ReadPath::ReadIndex => {
                    let ctx = self.next_ctx;
                    self.next_ctx += 1;
                    match self.node.read_index(ctx) {
                        Ok(()) => {
                            self.pending_reads.insert(ctx, (id, key));
                            Ok(())
                        }
                        Err(e) => Err(e),
                    }
                }
            },
        };
        if let Err(NotLeader { leader }) = res {
            self.responses
                .push((id, ClientResponse::NotLeader { leader }));
        }
        self.after();
    }

    fn propose(&mut self, id: ReqId, cmd: Command) -> Result<(), NotLeader> {
        let (index, term) = self.node.propose(cmd.to_bytes())?;
        self.pending_writes.insert(index, (term, id));
        Ok(())
    }

    fn after(&mut self) {
        for out in self.node.take_outputs() {
            match &out {
                Output::Applied {
                    index,
                    term,
                    result,
                    ..
                } => {
                    if let Some((t, id)) = self.pending_writes.remove(index) {
                        let resp = match result {
                            Some(r) if t == *term => match Reply::from_bytes(r) {
                                Ok(reply) => ClientResponse::Reply(reply),
                                Err(_) => ClientResponse::Retry,
                            },
                            // A different entry won this slot.
                            _ => ClientResponse::Retry,
                        };
                        self.responses.push((id, resp));
                    }
                }
                Output::ReadReady { ctx } => {
                    if let Some((id, key)) = self.pending_reads.remove(ctx) {
                        let v = self.node.state_machine().get(&key).cloned();
                        self.responses
                            .push((id, ClientResponse::Reply(Reply::Value(v))));
                    }
                }
                Output::ReadFailed { ctx } => {
                    if let Some((id, _)) = self.pending_reads.remove(ctx) {
                        self.responses.push((
                            id,
                            ClientResponse::NotLeader {
                                leader: self.node.leader(),
                            },
                        ));
                    }
                }
                Output::SnapshotRestored { index, .. } => {
                    // Outcomes up to `index` are no longer observable here.
                    let keep = self.pending_writes.split_off(&(index + 1));
                    for (_, (_, id)) in std::mem::replace(&mut self.pending_writes, keep) {
                        self.responses.push((id, ClientResponse::Retry));
                    }
                }
            }
            if self.record
                && matches!(
                    out,
                    Output::Applied { .. } | Output::SnapshotRestored { .. }
                )
            {
                self.events.push(out);
            }
        }
        // If we lost leadership, nothing pending here will be answered by us.
        let now = self.node.is_leader().then(|| self.node.term());
        if now != self.leader_term {
            if self.leader_term.is_some() {
                let leader = self.node.leader();
                for (_, (_, id)) in std::mem::take(&mut self.pending_writes) {
                    self.responses.push((id, ClientResponse::Retry));
                }
                for (_, (id, _)) in std::mem::take(&mut self.pending_reads) {
                    self.responses
                        .push((id, ClientResponse::NotLeader { leader }));
                }
            }
            self.leader_term = now;
        }
    }
}

// ----- wire formats -------------------------------------------------------

impl Wire for ClientRequest {
    fn enc(&self, e: &mut Enc) {
        match self {
            ClientRequest::Register => e.u8(0),
            ClientRequest::Write { client, seq, op } => {
                e.u8(1);
                e.u64(*client);
                e.u64(*seq);
                op.enc(e);
            }
            ClientRequest::Read { key } => {
                e.u8(2);
                e.bytes(key);
            }
            ClientRequest::Status => e.u8(3),
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => ClientRequest::Register,
            1 => ClientRequest::Write {
                client: d.u64()?,
                seq: d.u64()?,
                op: Op::dec(d)?,
            },
            2 => ClientRequest::Read { key: d.bytes()? },
            3 => ClientRequest::Status,
            _ => return Err(DecodeError("bad request tag")),
        })
    }
}

impl Wire for Status {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.id);
        e.u8(match self.role {
            Role::Follower => 0,
            Role::PreCandidate => 1,
            Role::Candidate => 2,
            Role::Leader => 3,
        });
        e.u64(self.term);
        e.opt_u64(self.leader);
        e.u64(self.commit);
        e.u64(self.applied);
        e.u64(self.last_index);
        e.u64(self.snapshot_index);
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(Status {
            id: d.u64()?,
            role: match d.u8()? {
                0 => Role::Follower,
                1 => Role::PreCandidate,
                2 => Role::Candidate,
                3 => Role::Leader,
                _ => return Err(DecodeError("bad role")),
            },
            term: d.u64()?,
            leader: d.opt_u64()?,
            commit: d.u64()?,
            applied: d.u64()?,
            last_index: d.u64()?,
            snapshot_index: d.u64()?,
        })
    }
}

impl Wire for ClientResponse {
    fn enc(&self, e: &mut Enc) {
        match self {
            ClientResponse::Reply(r) => {
                e.u8(0);
                r.enc(e);
            }
            ClientResponse::NotLeader { leader } => {
                e.u8(1);
                e.opt_u64(*leader);
            }
            ClientResponse::Retry => e.u8(2),
            ClientResponse::Status(s) => {
                e.u8(3);
                s.enc(e);
            }
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => ClientResponse::Reply(Reply::dec(d)?),
            1 => ClientResponse::NotLeader {
                leader: d.opt_u64()?,
            },
            2 => ClientResponse::Retry,
            3 => ClientResponse::Status(Status::dec(d)?),
            _ => return Err(DecodeError("bad response tag")),
        })
    }
}
