//! The replicated key-value state machine, with client sessions for
//! exactly-once writes (Raft thesis §6.3).
//!
//! A client first commits a `Register` command; the log index of that entry
//! becomes its client id. Every write then carries `(client, seq)`. The state
//! machine remembers the last sequence number and reply per client, so a
//! write retried after a timeout or leader change is applied at most once and
//! the retry gets the original reply. Sessions are evicted deterministically
//! (least recently used by log index) once there are more than
//! `max_sessions`; a write for an evicted session gets `SessionExpired`
//! rather than risking a second application.

use crate::codec::{DResult, Dec, DecodeError, Enc, Wire};
use crate::raft::StateMachine;
use crate::types::Index;
use std::collections::BTreeMap;

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Get {
        key: Key,
    },
    Put {
        key: Key,
        value: Value,
    },
    /// Concatenate `value` onto the current value (missing = empty).
    Append {
        key: Key,
        value: Value,
    },
    Delete {
        key: Key,
    },
    /// Compare-and-set; `None` means "absent".
    Cas {
        key: Key,
        expected: Option<Value>,
        new: Option<Value>,
    },
}

impl Op {
    pub fn key(&self) -> &[u8] {
        match self {
            Op::Get { key }
            | Op::Put { key, .. }
            | Op::Append { key, .. }
            | Op::Delete { key }
            | Op::Cas { key, .. } => key,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Register,
    /// `client == 0` means "no session" (no deduplication).
    Op {
        client: u64,
        seq: u64,
        op: Op,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Value(Option<Value>),
    Cas {
        ok: bool,
        current: Option<Value>,
    },
    Registered {
        client: u64,
    },
    SessionExpired,
    /// A duplicate of a request older than the client's latest; the client has
    /// already moved on, so the reply is irrelevant.
    Stale,
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Session {
    seq: u64,
    reply: Reply,
    last_index: Index,
}

#[derive(Clone, Debug)]
pub struct KvStore {
    data: BTreeMap<Key, Value>,
    sessions: BTreeMap<u64, Session>,
    pub max_sessions: usize,
    /// Test-only switch used to show that the checker catches double
    /// application when deduplication is missing.
    pub dedup: bool,
}

impl Default for KvStore {
    fn default() -> Self {
        KvStore {
            data: BTreeMap::new(),
            sessions: BTreeMap::new(),
            max_sessions: 4096,
            dedup: true,
        }
    }
}

impl KvStore {
    pub fn new(max_sessions: usize) -> Self {
        KvStore {
            max_sessions,
            ..Default::default()
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        self.data.get(key)
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    fn execute(&mut self, op: &Op) -> Reply {
        match op {
            Op::Get { key } => Reply::Value(self.data.get(key).cloned()),
            Op::Put { key, value } => {
                self.data.insert(key.clone(), value.clone());
                Reply::Ok
            }
            Op::Append { key, value } => {
                self.data
                    .entry(key.clone())
                    .or_default()
                    .extend_from_slice(value);
                Reply::Ok
            }
            Op::Delete { key } => {
                self.data.remove(key);
                Reply::Ok
            }
            Op::Cas { key, expected, new } => {
                let current = self.data.get(key).cloned();
                if &current == expected {
                    match new {
                        Some(v) => self.data.insert(key.clone(), v.clone()),
                        None => self.data.remove(key),
                    };
                    Reply::Cas { ok: true, current }
                } else {
                    Reply::Cas { ok: false, current }
                }
            }
        }
    }

    fn evict(&mut self) {
        while self.sessions.len() > self.max_sessions {
            let victim = self
                .sessions
                .iter()
                .min_by_key(|(id, s)| (s.last_index, **id))
                .map(|(id, _)| *id)
                .unwrap();
            self.sessions.remove(&victim);
        }
    }
}

impl StateMachine for KvStore {
    fn apply(&mut self, index: Index, command: &[u8]) -> Vec<u8> {
        let reply = match Command::from_bytes(command) {
            Err(_) => Reply::Invalid,
            Ok(Command::Register) => {
                self.sessions.insert(
                    index,
                    Session {
                        seq: 0,
                        reply: Reply::Ok,
                        last_index: index,
                    },
                );
                self.evict();
                Reply::Registered { client: index }
            }
            Ok(Command::Op { client: 0, op, .. }) => self.execute(&op),
            Ok(Command::Op { client, seq, op }) => {
                if !self.dedup {
                    self.execute(&op)
                } else {
                    match self.sessions.get(&client) {
                        None => Reply::SessionExpired,
                        Some(s) if seq == s.seq => s.reply.clone(),
                        Some(s) if seq < s.seq => Reply::Stale,
                        Some(_) => {
                            let reply = self.execute(&op);
                            let s = self.sessions.get_mut(&client).unwrap();
                            s.seq = seq;
                            s.reply = reply.clone();
                            s.last_index = index;
                            reply
                        }
                    }
                }
            }
        };
        reply.to_bytes()
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u64(self.data.len() as u64);
        for (k, v) in &self.data {
            e.bytes(k);
            e.bytes(v);
        }
        e.u64(self.sessions.len() as u64);
        for (id, s) in &self.sessions {
            e.u64(*id);
            e.u64(s.seq);
            e.u64(s.last_index);
            s.reply.enc(&mut e);
        }
        e.buf
    }

    fn restore(&mut self, snapshot: &[u8]) {
        let mut d = Dec::new(snapshot);
        let parse = |d: &mut Dec<'_>| -> DResult<_> {
            let mut data = BTreeMap::new();
            for _ in 0..d.len()? {
                let k = d.bytes()?;
                data.insert(k, d.bytes()?);
            }
            let mut sessions = BTreeMap::new();
            for _ in 0..d.len()? {
                let id = d.u64()?;
                let seq = d.u64()?;
                let last_index = d.u64()?;
                let reply = Reply::dec(d)?;
                sessions.insert(
                    id,
                    Session {
                        seq,
                        reply,
                        last_index,
                    },
                );
            }
            d.finish()?;
            Ok((data, sessions))
        };
        let (data, sessions) = parse(&mut d).expect("corrupt state machine snapshot");
        self.data = data;
        self.sessions = sessions;
    }
}

// ----- wire formats -------------------------------------------------------

impl Wire for Op {
    fn enc(&self, e: &mut Enc) {
        match self {
            Op::Get { key } => {
                e.u8(0);
                e.bytes(key);
            }
            Op::Put { key, value } => {
                e.u8(1);
                e.bytes(key);
                e.bytes(value);
            }
            Op::Append { key, value } => {
                e.u8(2);
                e.bytes(key);
                e.bytes(value);
            }
            Op::Delete { key } => {
                e.u8(3);
                e.bytes(key);
            }
            Op::Cas { key, expected, new } => {
                e.u8(4);
                e.bytes(key);
                e.opt_bytes(expected.as_deref());
                e.opt_bytes(new.as_deref());
            }
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => Op::Get { key: d.bytes()? },
            1 => Op::Put {
                key: d.bytes()?,
                value: d.bytes()?,
            },
            2 => Op::Append {
                key: d.bytes()?,
                value: d.bytes()?,
            },
            3 => Op::Delete { key: d.bytes()? },
            4 => Op::Cas {
                key: d.bytes()?,
                expected: d.opt_bytes()?,
                new: d.opt_bytes()?,
            },
            _ => return Err(DecodeError("bad op tag")),
        })
    }
}

impl Wire for Command {
    fn enc(&self, e: &mut Enc) {
        match self {
            Command::Register => e.u8(0),
            Command::Op { client, seq, op } => {
                e.u8(1);
                e.u64(*client);
                e.u64(*seq);
                op.enc(e);
            }
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => Command::Register,
            1 => Command::Op {
                client: d.u64()?,
                seq: d.u64()?,
                op: Op::dec(d)?,
            },
            _ => return Err(DecodeError("bad command tag")),
        })
    }
}

impl Wire for Reply {
    fn enc(&self, e: &mut Enc) {
        match self {
            Reply::Ok => e.u8(0),
            Reply::Value(v) => {
                e.u8(1);
                e.opt_bytes(v.as_deref());
            }
            Reply::Cas { ok, current } => {
                e.u8(2);
                e.bool(*ok);
                e.opt_bytes(current.as_deref());
            }
            Reply::Registered { client } => {
                e.u8(3);
                e.u64(*client);
            }
            Reply::SessionExpired => e.u8(4),
            Reply::Stale => e.u8(5),
            Reply::Invalid => e.u8(6),
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => Reply::Ok,
            1 => Reply::Value(d.opt_bytes()?),
            2 => Reply::Cas {
                ok: d.bool()?,
                current: d.opt_bytes()?,
            },
            3 => Reply::Registered { client: d.u64()? },
            4 => Reply::SessionExpired,
            5 => Reply::Stale,
            6 => Reply::Invalid,
            _ => return Err(DecodeError("bad reply tag")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(client: u64, seq: u64, op: Op) -> Vec<u8> {
        Command::Op { client, seq, op }.to_bytes()
    }

    fn apply(kv: &mut KvStore, idx: Index, cmd: Vec<u8>) -> Reply {
        Reply::from_bytes(&kv.apply(idx, &cmd)).unwrap()
    }

    #[test]
    fn duplicate_writes_apply_once() {
        let mut kv = KvStore::default();
        let Reply::Registered { client } = apply(&mut kv, 1, Command::Register.to_bytes()) else {
            panic!()
        };
        let a = Op::Append {
            key: b"k".to_vec(),
            value: b"x".to_vec(),
        };
        assert_eq!(apply(&mut kv, 2, op(client, 1, a.clone())), Reply::Ok);
        assert_eq!(apply(&mut kv, 3, op(client, 1, a.clone())), Reply::Ok);
        assert_eq!(kv.get(b"k").unwrap(), b"x");
        assert_eq!(apply(&mut kv, 4, op(client, 2, a.clone())), Reply::Ok);
        assert_eq!(apply(&mut kv, 5, op(client, 1, a)), Reply::Stale);
        assert_eq!(kv.get(b"k").unwrap(), b"xx");
    }

    #[test]
    fn cas_and_snapshot_roundtrip() {
        let mut kv = KvStore::default();
        let cas = |exp: Option<&str>, new: Option<&str>| Op::Cas {
            key: b"k".to_vec(),
            expected: exp.map(|s| s.as_bytes().to_vec()),
            new: new.map(|s| s.as_bytes().to_vec()),
        };
        assert!(matches!(
            apply(&mut kv, 1, op(0, 0, cas(None, Some("a")))),
            Reply::Cas { ok: true, .. }
        ));
        assert!(matches!(
            apply(&mut kv, 2, op(0, 0, cas(Some("b"), Some("c")))),
            Reply::Cas { ok: false, .. }
        ));
        apply(&mut kv, 3, Command::Register.to_bytes());
        let snap = kv.snapshot();
        let mut kv2 = KvStore::default();
        kv2.restore(&snap);
        assert_eq!(kv2.get(b"k").unwrap(), b"a");
        assert_eq!(kv2.session_count(), 1);
        assert_eq!(kv2.snapshot(), snap);
    }

    #[test]
    fn evicted_session_is_rejected_not_reapplied() {
        let mut kv = KvStore::new(2);
        for i in 1..=3 {
            apply(&mut kv, i, Command::Register.to_bytes());
        }
        // Client 1 was least recently used and is gone.
        let put = Op::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        assert_eq!(apply(&mut kv, 4, op(1, 1, put)), Reply::SessionExpired);
        assert!(kv.get(b"k").is_none());
    }
}
