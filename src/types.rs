//! Core Raft data types shared by the consensus core, storage, and transports.

pub type NodeId = u64;
pub type Term = u64;
pub type Index = u64;

/// A log entry. `Noop` entries are appended by every new leader so it can
/// commit an entry from its own term (Raft §5.4.2 / §8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub index: Index,
    pub payload: Payload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Payload {
    Noop,
    Command(Vec<u8>),
}

/// State that must be durable before a node replies to any message (Figure 2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// Index of the last entry included in the snapshot.
    pub index: Index,
    /// Term of that entry.
    pub term: Term,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    /// Serialized state machine at `meta.index`.
    pub data: Vec<u8>,
}

/// Messages exchanged between Raft peers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    /// Pre-vote probe (Raft thesis §9.6). `term` is the term the sender
    /// *would* campaign in; the receiver does not change its own term.
    PreVote {
        term: Term,
        last_index: Index,
        last_term: Term,
    },
    PreVoteResp {
        term: Term,
        granted: bool,
    },
    RequestVote {
        term: Term,
        last_index: Index,
        last_term: Term,
    },
    RequestVoteResp {
        term: Term,
        granted: bool,
    },
    Append {
        term: Term,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
        commit: Index,
        /// Heartbeat round used to confirm leadership for ReadIndex / leases.
        round: u64,
    },
    AppendResp {
        term: Term,
        success: bool,
        /// On success: highest index known to match the leader.
        /// On failure: the index the leader should retry from.
        index: Index,
        /// On failure: the `prev_index` that was rejected, so the leader can
        /// ignore stale or duplicated rejections. 0 on success.
        rejected: Index,
        round: u64,
    },
    InstallSnapshot {
        term: Term,
        snapshot: Snapshot,
        round: u64,
    },
    InstallSnapshotResp {
        term: Term,
        /// The follower's last log index after handling the snapshot.
        last_index: Index,
        round: u64,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::PreVote { term, .. }
            | Message::PreVoteResp { term, .. }
            | Message::RequestVote { term, .. }
            | Message::RequestVoteResp { term, .. }
            | Message::Append { term, .. }
            | Message::AppendResp { term, .. }
            | Message::InstallSnapshot { term, .. }
            | Message::InstallSnapshotResp { term, .. } => *term,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Message::PreVote { .. } => "PreVote",
            Message::PreVoteResp { .. } => "PreVoteResp",
            Message::RequestVote { .. } => "RequestVote",
            Message::RequestVoteResp { .. } => "RequestVoteResp",
            Message::Append { .. } => "Append",
            Message::AppendResp { .. } => "AppendResp",
            Message::InstallSnapshot { .. } => "InstallSnapshot",
            Message::InstallSnapshotResp { .. } => "InstallSnapshotResp",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}
