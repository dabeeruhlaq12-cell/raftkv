//! A small, dependency-free binary codec used for the network protocol,
//! the write-ahead log, and snapshots.
//!
//! Integers are LEB128 varints, byte strings are length-prefixed, and every
//! enum carries a one-byte tag. Decoding never panics on malformed input; it
//! returns [`DecodeError`] instead (this is exercised by a fuzz-style test).

use crate::types::*;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(pub &'static str);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "decode error: {}", self.0)
    }
}

impl std::error::Error for DecodeError {}

pub type DResult<T> = Result<T, DecodeError>;

/// Upper bound on any single length prefix, to stop a corrupt frame from
/// asking us to allocate gigabytes.
pub const MAX_LEN: usize = 256 << 20;

#[derive(Default)]
pub struct Enc {
    pub buf: Vec<u8>,
}

impl Enc {
    pub fn new() -> Self {
        Enc { buf: Vec::new() }
    }
    pub fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    pub fn u64(&mut self, mut v: u64) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                self.buf.push(b);
                return;
            }
            self.buf.push(b | 0x80);
        }
    }
    pub fn bool(&mut self, v: bool) {
        self.u8(v as u8);
    }
    pub fn bytes(&mut self, v: &[u8]) {
        self.u64(v.len() as u64);
        self.buf.extend_from_slice(v);
    }
    pub fn opt_u64(&mut self, v: Option<u64>) {
        match v {
            None => self.u8(0),
            Some(x) => {
                self.u8(1);
                self.u64(x)
            }
        }
    }
    pub fn opt_bytes(&mut self, v: Option<&[u8]>) {
        match v {
            None => self.u8(0),
            Some(x) => {
                self.u8(1);
                self.bytes(x)
            }
        }
    }
}

pub struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Dec<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Dec { buf, pos: 0 }
    }
    pub fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }
    pub fn finish(&self) -> DResult<()> {
        if self.is_empty() {
            Ok(())
        } else {
            Err(DecodeError("trailing bytes"))
        }
    }
    pub fn u8(&mut self) -> DResult<u8> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or(DecodeError("unexpected end"))?;
        self.pos += 1;
        Ok(b)
    }
    pub fn u64(&mut self) -> DResult<u64> {
        let mut v: u64 = 0;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            let low = (b & 0x7f) as u64;
            if shift == 63 && low > 1 {
                return Err(DecodeError("varint overflow"));
            }
            v |= low << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(DecodeError("varint too long"))
    }
    pub fn bool(&mut self) -> DResult<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DecodeError("bad bool")),
        }
    }
    pub fn len(&mut self) -> DResult<usize> {
        let n = self.u64()?;
        if n > MAX_LEN as u64 || n as usize > self.buf.len() - self.pos {
            return Err(DecodeError("length out of range"));
        }
        Ok(n as usize)
    }
    pub fn bytes(&mut self) -> DResult<Vec<u8>> {
        let n = self.len()?;
        let v = self.buf[self.pos..self.pos + n].to_vec();
        self.pos += n;
        Ok(v)
    }
    pub fn opt_u64(&mut self) -> DResult<Option<u64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => Err(DecodeError("bad option tag")),
        }
    }
    pub fn opt_bytes(&mut self) -> DResult<Option<Vec<u8>>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.bytes()?)),
            _ => Err(DecodeError("bad option tag")),
        }
    }
}

/// Types that can be written to and read from the wire format.
pub trait Wire: Sized {
    fn enc(&self, e: &mut Enc);
    fn dec(d: &mut Dec<'_>) -> DResult<Self>;

    fn to_bytes(&self) -> Vec<u8> {
        let mut e = Enc::new();
        self.enc(&mut e);
        e.buf
    }
    fn from_bytes(b: &[u8]) -> DResult<Self> {
        let mut d = Dec::new(b);
        let v = Self::dec(&mut d)?;
        d.finish()?;
        Ok(v)
    }
}

impl<T: Wire> Wire for Vec<T> {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.len() as u64);
        for x in self {
            x.enc(e);
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        let n = d.len()?;
        let mut v = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            v.push(T::dec(d)?);
        }
        Ok(v)
    }
}

impl Wire for Entry {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.term);
        e.u64(self.index);
        match &self.payload {
            Payload::Noop => e.u8(0),
            Payload::Command(c) => {
                e.u8(1);
                e.bytes(c)
            }
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        let term = d.u64()?;
        let index = d.u64()?;
        let payload = match d.u8()? {
            0 => Payload::Noop,
            1 => Payload::Command(d.bytes()?),
            _ => return Err(DecodeError("bad payload tag")),
        };
        Ok(Entry {
            term,
            index,
            payload,
        })
    }
}

impl Wire for HardState {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.term);
        e.opt_u64(self.voted_for);
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(HardState {
            term: d.u64()?,
            voted_for: d.opt_u64()?,
        })
    }
}

impl Wire for Snapshot {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.meta.index);
        e.u64(self.meta.term);
        e.bytes(&self.data);
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(Snapshot {
            meta: SnapshotMeta {
                index: d.u64()?,
                term: d.u64()?,
            },
            data: d.bytes()?,
        })
    }
}

impl Wire for Message {
    fn enc(&self, e: &mut Enc) {
        match self {
            Message::PreVote {
                term,
                last_index,
                last_term,
            } => {
                e.u8(0);
                e.u64(*term);
                e.u64(*last_index);
                e.u64(*last_term);
            }
            Message::PreVoteResp { term, granted } => {
                e.u8(1);
                e.u64(*term);
                e.bool(*granted);
            }
            Message::RequestVote {
                term,
                last_index,
                last_term,
            } => {
                e.u8(2);
                e.u64(*term);
                e.u64(*last_index);
                e.u64(*last_term);
            }
            Message::RequestVoteResp { term, granted } => {
                e.u8(3);
                e.u64(*term);
                e.bool(*granted);
            }
            Message::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                round,
            } => {
                e.u8(4);
                e.u64(*term);
                e.u64(*prev_index);
                e.u64(*prev_term);
                entries.enc(e);
                e.u64(*commit);
                e.u64(*round);
            }
            Message::AppendResp {
                term,
                success,
                index,
                rejected,
                round,
            } => {
                e.u8(5);
                e.u64(*term);
                e.bool(*success);
                e.u64(*index);
                e.u64(*rejected);
                e.u64(*round);
            }
            Message::InstallSnapshot {
                term,
                snapshot,
                round,
            } => {
                e.u8(6);
                e.u64(*term);
                snapshot.enc(e);
                e.u64(*round);
            }
            Message::InstallSnapshotResp {
                term,
                last_index,
                round,
            } => {
                e.u8(7);
                e.u64(*term);
                e.u64(*last_index);
                e.u64(*round);
            }
        }
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(match d.u8()? {
            0 => Message::PreVote {
                term: d.u64()?,
                last_index: d.u64()?,
                last_term: d.u64()?,
            },
            1 => Message::PreVoteResp {
                term: d.u64()?,
                granted: d.bool()?,
            },
            2 => Message::RequestVote {
                term: d.u64()?,
                last_index: d.u64()?,
                last_term: d.u64()?,
            },
            3 => Message::RequestVoteResp {
                term: d.u64()?,
                granted: d.bool()?,
            },
            4 => Message::Append {
                term: d.u64()?,
                prev_index: d.u64()?,
                prev_term: d.u64()?,
                entries: Vec::<Entry>::dec(d)?,
                commit: d.u64()?,
                round: d.u64()?,
            },
            5 => Message::AppendResp {
                term: d.u64()?,
                success: d.bool()?,
                index: d.u64()?,
                rejected: d.u64()?,
                round: d.u64()?,
            },
            6 => Message::InstallSnapshot {
                term: d.u64()?,
                snapshot: Snapshot::dec(d)?,
                round: d.u64()?,
            },
            7 => Message::InstallSnapshotResp {
                term: d.u64()?,
                last_index: d.u64()?,
                round: d.u64()?,
            },
            _ => return Err(DecodeError("bad message tag")),
        })
    }
}

impl Wire for Envelope {
    fn enc(&self, e: &mut Enc) {
        e.u64(self.from);
        e.u64(self.to);
        self.msg.enc(e);
    }
    fn dec(d: &mut Dec<'_>) -> DResult<Self> {
        Ok(Envelope {
            from: d.u64()?,
            to: d.u64()?,
            msg: Message::dec(d)?,
        })
    }
}

/// CRC-32 (IEEE, reflected), used to detect torn or corrupt WAL records.
pub fn crc32(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    let mut crc = !0u32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;

    fn sample_messages() -> Vec<Message> {
        let e = |t, i, p: Payload| Entry {
            term: t,
            index: i,
            payload: p,
        };
        vec![
            Message::PreVote {
                term: 3,
                last_index: 10,
                last_term: 2,
            },
            Message::PreVoteResp {
                term: 3,
                granted: true,
            },
            Message::RequestVote {
                term: u64::MAX,
                last_index: 0,
                last_term: 0,
            },
            Message::RequestVoteResp {
                term: 1,
                granted: false,
            },
            Message::Append {
                term: 7,
                prev_index: 300,
                prev_term: 6,
                entries: vec![
                    e(7, 301, Payload::Noop),
                    e(7, 302, Payload::Command(b"hello".to_vec())),
                ],
                commit: 299,
                round: 12,
            },
            Message::AppendResp {
                term: 7,
                success: false,
                index: 150,
                rejected: 160,
                round: 12,
            },
            Message::InstallSnapshot {
                term: 9,
                snapshot: Snapshot {
                    meta: SnapshotMeta {
                        index: 1000,
                        term: 8,
                    },
                    data: vec![1, 2, 3, 0, 255],
                },
                round: 4,
            },
            Message::InstallSnapshotResp {
                term: 9,
                last_index: 1000,
                round: 4,
            },
        ]
    }

    #[test]
    fn roundtrip_messages() {
        for m in sample_messages() {
            let env = Envelope {
                from: 1,
                to: 2,
                msg: m,
            };
            let b = env.to_bytes();
            assert_eq!(Envelope::from_bytes(&b).unwrap(), env);
        }
    }

    #[test]
    fn varint_edges() {
        for v in [0, 1, 127, 128, 16383, 16384, u32::MAX as u64, u64::MAX] {
            let mut e = Enc::new();
            e.u64(v);
            let mut d = Dec::new(&e.buf);
            assert_eq!(d.u64().unwrap(), v);
            assert!(d.is_empty());
        }
        // 10-byte varint whose top byte overflows 64 bits.
        let bad = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
        assert!(Dec::new(&bad).u64().is_err());
    }

    #[test]
    fn decoding_garbage_never_panics() {
        let mut rng = Rng::new(42);
        let msgs = sample_messages();
        for i in 0..20_000 {
            // Mutate valid encodings as well as feed pure noise.
            let mut b = if i % 2 == 0 {
                Envelope {
                    from: 1,
                    to: 2,
                    msg: msgs[i % msgs.len()].clone(),
                }
                .to_bytes()
            } else {
                (0..rng.below(64)).map(|_| rng.next_u64() as u8).collect()
            };
            if !b.is_empty() {
                for _ in 0..1 + rng.below(3) {
                    let at = rng.below(b.len() as u64) as usize;
                    b[at] = rng.next_u64() as u8;
                }
                if rng.chance(0.3) {
                    let cut = rng.below(b.len() as u64) as usize;
                    b.truncate(cut);
                }
            }
            let _ = Envelope::from_bytes(&b);
        }
    }

    #[test]
    fn crc_known_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }
}
