//! Durable storage for Raft state.
//!
//! The consensus core describes every change to its durable state as a batch
//! of [`WriteOp`]s and calls [`Storage::persist`] *before* any message that
//! depends on that state leaves the node. `persist` must not return until the
//! batch is durable (fsync'd). Two implementations are provided:
//!
//! * [`FileStorage`]: a CRC-framed write-ahead log plus an atomically replaced
//!   snapshot file. Torn tails are detected and truncated on recovery.
//! * [`MemStorage`]: an in-memory "disk" for the simulator. Its contents
//!   survive simulated crashes; it can also be told to lie about fsync, which
//!   is one of the deliberately injected bugs used to validate the simulator.

use crate::codec::{crc32, DResult, Dec, DecodeError, Enc, Wire};
use crate::types::*;
use std::cell::RefCell;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    HardState(HardState),
    /// Append entries; the first must directly follow the current last entry.
    Append(Vec<Entry>),
    /// Delete every entry with index >= the given index.
    TruncateFrom(Index),
    /// Install a snapshot and discard all entries it covers. Entries after
    /// `snapshot.meta.index` are kept (the node truncates them first if they
    /// conflict).
    Snapshot(Snapshot),
}

/// Everything a node needs to recover after a restart.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PersistentState {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot>,
    pub entries: Vec<Entry>,
}

impl PersistentState {
    pub fn snapshot_meta(&self) -> SnapshotMeta {
        self.snapshot.as_ref().map(|s| s.meta).unwrap_or_default()
    }

    fn last_index(&self) -> Index {
        self.entries
            .last()
            .map_or(self.snapshot_meta().index, |e| e.index)
    }

    /// Apply one op. Returns an error if the op would break log contiguity,
    /// which can only happen with corrupt input.
    pub fn apply(&mut self, op: &WriteOp) -> Result<(), &'static str> {
        match op {
            WriteOp::HardState(hs) => self.hard_state = *hs,
            WriteOp::Append(es) => {
                let Some(first) = es.first() else {
                    return Ok(());
                };
                if !self.entries.is_empty() || self.snapshot.is_some() {
                    let last = self.last_index();
                    if first.index > last + 1 {
                        return Err("append leaves a gap");
                    }
                    if first.index <= last {
                        self.entries.retain(|e| e.index < first.index);
                    }
                }
                for w in es.windows(2) {
                    if w[1].index != w[0].index + 1 {
                        return Err("append batch not contiguous");
                    }
                }
                self.entries.extend_from_slice(es);
            }
            WriteOp::TruncateFrom(i) => self.entries.retain(|e| e.index < *i),
            WriteOp::Snapshot(s) => {
                if s.meta.index >= self.snapshot_meta().index {
                    self.entries.retain(|e| e.index > s.meta.index);
                    self.snapshot = Some(s.clone());
                }
            }
        }
        Ok(())
    }

    /// Drop entries already covered by the snapshot and check contiguity.
    fn normalize(&mut self) -> Result<(), &'static str> {
        let si = self.snapshot_meta().index;
        self.entries.retain(|e| e.index > si);
        if let Some(first) = self.entries.first() {
            if self.snapshot.is_some() && first.index != si + 1 {
                return Err("gap between snapshot and log");
            }
        }
        Ok(())
    }
}

pub trait Storage {
    /// Read back the durable state. Called once when a node starts.
    fn load(&mut self) -> io::Result<PersistentState>;
    /// Durably apply a batch of ops, in order. Must not return before the
    /// batch is on stable storage. A node treats an error as fatal.
    fn persist(&mut self, ops: &[WriteOp]) -> io::Result<()>;
}

// ---------------------------------------------------------------------------
// In-memory disk for the simulator.

#[derive(Debug, Default)]
pub struct MemDisk {
    durable: PersistentState,
    /// Only used when `lying`: writes that were acknowledged but not durable.
    volatile: Option<PersistentState>,
    /// If set, only every `n`th persist call actually reaches the durable
    /// copy. Models a disk or filesystem that acknowledges fsync early.
    pub lying_every: Option<u32>,
    calls: u64,
    pub fsyncs: u64,
}

impl MemDisk {
    pub fn new() -> Rc<RefCell<MemDisk>> {
        Rc::new(RefCell::new(MemDisk::default()))
    }

    /// Simulate power loss: anything not durable is gone.
    pub fn crash(&mut self) {
        self.volatile = None;
    }

    pub fn durable(&self) -> &PersistentState {
        &self.durable
    }
}

#[derive(Clone, Debug)]
pub struct MemStorage {
    pub disk: Rc<RefCell<MemDisk>>,
}

impl MemStorage {
    pub fn new(disk: Rc<RefCell<MemDisk>>) -> Self {
        MemStorage { disk }
    }
}

impl Storage for MemStorage {
    fn load(&mut self) -> io::Result<PersistentState> {
        let d = self.disk.borrow();
        Ok(d.volatile.clone().unwrap_or_else(|| d.durable.clone()))
    }

    fn persist(&mut self, ops: &[WriteOp]) -> io::Result<()> {
        let mut d = self.disk.borrow_mut();
        d.calls += 1;
        d.fsyncs += 1;
        let apply = |st: &mut PersistentState| {
            for op in ops {
                st.apply(op).expect("node emitted a non-contiguous write");
            }
        };
        match d.lying_every {
            None => apply(&mut d.durable),
            Some(n) => {
                let mut v = d.volatile.take().unwrap_or_else(|| d.durable.clone());
                apply(&mut v);
                if d.calls % n as u64 == 0 {
                    d.durable = v;
                } else {
                    d.volatile = Some(v);
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// File-backed storage.

const WAL: &str = "wal.log";
const SNAP: &str = "snapshot.bin";

/// WAL record payloads. Snapshots never go in the WAL.
fn encode_op(op: &WriteOp, e: &mut Enc) {
    match op {
        WriteOp::HardState(hs) => {
            e.u8(0);
            hs.enc(e);
        }
        WriteOp::Append(es) => {
            e.u8(1);
            es.enc(e);
        }
        WriteOp::TruncateFrom(i) => {
            e.u8(2);
            e.u64(*i);
        }
        WriteOp::Snapshot(_) => unreachable!("snapshots are not logged"),
    }
}

fn decode_op(b: &[u8]) -> DResult<WriteOp> {
    let mut d = Dec::new(b);
    let op = match d.u8()? {
        0 => WriteOp::HardState(HardState::dec(&mut d)?),
        1 => WriteOp::Append(Vec::<Entry>::dec(&mut d)?),
        2 => WriteOp::TruncateFrom(d.u64()?),
        _ => return Err(DecodeError("bad wal op")),
    };
    d.finish()?;
    Ok(op)
}

fn frame(payload: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32(payload).to_le_bytes());
    out.extend_from_slice(payload);
}

/// Split a buffer into valid frames; returns the payloads and the byte offset
/// just past the last valid frame (anything after it is a torn or corrupt tail).
fn unframe(buf: &[u8]) -> (Vec<&[u8]>, usize) {
    let mut out = Vec::new();
    let mut pos = 0;
    while buf.len() - pos >= 8 {
        let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
        if len > buf.len() - pos - 8 {
            break;
        }
        let payload = &buf[pos + 8..pos + 8 + len];
        if crc32(payload) != crc {
            break;
        }
        out.push(payload);
        pos += 8 + len;
    }
    (out, pos)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    // Directory fsync makes renames durable on Linux; it is not supported on
    // every platform, so failures other than real I/O errors are ignored.
    match File::open(dir).and_then(|f| f.sync_all()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        Err(e) if cfg!(windows) => {
            let _ = e;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn corrupt(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// A write-ahead log in `dir/wal.log` plus the latest snapshot in
/// `dir/snapshot.bin`. Taking a snapshot rewrites the WAL to contain only the
/// hard state and the entries after the snapshot.
pub struct FileStorage {
    dir: PathBuf,
    wal: Option<File>,
    /// Mirror of what is on disk, used to rewrite the WAL after a snapshot.
    state: PersistentState,
    /// Number of torn/corrupt bytes discarded during the last `load`.
    pub recovered_tail_bytes: usize,
}

impl FileStorage {
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        Ok(FileStorage {
            dir,
            wal: None,
            state: PersistentState::default(),
            recovered_tail_bytes: 0,
        })
    }

    fn write_atomic(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let tmp = self.dir.join(format!("{name}.tmp"));
        {
            let mut f = File::create(&tmp)?;
            f.write_all(bytes)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join(name))?;
        sync_dir(&self.dir)
    }

    fn rewrite_wal(&mut self) -> io::Result<()> {
        let mut buf = Vec::new();
        let mut e = Enc::new();
        encode_op(&WriteOp::HardState(self.state.hard_state), &mut e);
        frame(&e.buf, &mut buf);
        if !self.state.entries.is_empty() {
            let mut e = Enc::new();
            encode_op(&WriteOp::Append(self.state.entries.clone()), &mut e);
            frame(&e.buf, &mut buf);
        }
        self.wal = None;
        self.write_atomic(WAL, &buf)?;
        self.wal = Some(OpenOptions::new().append(true).open(self.dir.join(WAL))?);
        Ok(())
    }

    fn flush(&mut self, pending: &mut Vec<u8>) -> io::Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let wal = self.wal.as_mut().expect("load() must be called first");
        wal.write_all(pending)?;
        wal.sync_data()?;
        pending.clear();
        Ok(())
    }
}

impl Storage for FileStorage {
    fn load(&mut self) -> io::Result<PersistentState> {
        let mut st = PersistentState::default();
        let snap_path = self.dir.join(SNAP);
        if snap_path.exists() {
            let buf = fs::read(&snap_path)?;
            let (frames, _) = unframe(&buf);
            let first = frames
                .first()
                .ok_or_else(|| corrupt("snapshot file is corrupt"))?;
            st.snapshot = Some(Snapshot::from_bytes(first).map_err(|e| corrupt(e.to_string()))?);
        }
        let wal_path = self.dir.join(WAL);
        let mut buf = Vec::new();
        if wal_path.exists() {
            File::open(&wal_path)?.read_to_end(&mut buf)?;
        }
        let (frames, valid) = unframe(&buf);
        for f in frames {
            let op = decode_op(f).map_err(|e| corrupt(e.to_string()))?;
            st.apply(&op).map_err(corrupt)?;
        }
        st.normalize().map_err(corrupt)?;
        self.recovered_tail_bytes = buf.len() - valid;
        if valid < buf.len() {
            // A torn write from a crash mid-append. It was never acknowledged
            // (we fsync before acknowledging), so it is safe to drop.
            let f = OpenOptions::new().write(true).open(&wal_path)?;
            f.set_len(valid as u64)?;
            f.sync_all()?;
        }
        self.wal = Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&wal_path)?,
        );
        sync_dir(&self.dir)?;
        self.state = st.clone();
        Ok(st)
    }

    fn persist(&mut self, ops: &[WriteOp]) -> io::Result<()> {
        let mut pending = Vec::new();
        for op in ops {
            self.state.apply(op).map_err(corrupt)?;
            match op {
                WriteOp::Snapshot(s) => {
                    // Make preceding records durable, then the snapshot, then
                    // compact the WAL. A crash between any two steps recovers
                    // to a consistent state because load() normalizes.
                    self.flush(&mut pending)?;
                    let mut f = Vec::new();
                    frame(&s.to_bytes(), &mut f);
                    self.write_atomic(SNAP, &f)?;
                    self.rewrite_wal()?;
                }
                _ => {
                    let mut e = Enc::new();
                    encode_op(op, &mut e);
                    frame(&e.buf, &mut pending);
                }
            }
        }
        self.flush(&mut pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "raftkv-test-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn ent(term: Term, index: Index, data: &str) -> Entry {
        Entry {
            term,
            index,
            payload: Payload::Command(data.as_bytes().to_vec()),
        }
    }

    #[test]
    fn wal_roundtrip_with_truncate_and_snapshot() {
        let dir = tmpdir("wal");
        let mut s = FileStorage::open(&dir).unwrap();
        assert_eq!(s.load().unwrap(), PersistentState::default());
        s.persist(&[
            WriteOp::HardState(HardState {
                term: 2,
                voted_for: Some(3),
            }),
            WriteOp::Append((1..=5).map(|i| ent(1, i, "a")).collect()),
        ])
        .unwrap();
        s.persist(&[
            WriteOp::TruncateFrom(4),
            WriteOp::Append(vec![ent(2, 4, "b"), ent(2, 5, "c")]),
        ])
        .unwrap();
        s.persist(&[WriteOp::Snapshot(Snapshot {
            meta: SnapshotMeta { index: 3, term: 1 },
            data: b"state".to_vec(),
        })])
        .unwrap();
        s.persist(&[WriteOp::Append(vec![ent(2, 6, "d")])]).unwrap();
        drop(s);

        let mut s2 = FileStorage::open(&dir).unwrap();
        let st = s2.load().unwrap();
        assert_eq!(st.hard_state.term, 2);
        assert_eq!(st.snapshot.as_ref().unwrap().meta.index, 3);
        let idx: Vec<_> = st.entries.iter().map(|e| (e.index, e.term)).collect();
        assert_eq!(idx, vec![(4, 2), (5, 2), (6, 2)]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn torn_tail_is_truncated_at_every_offset() {
        let dir = tmpdir("torn");
        let mut s = FileStorage::open(&dir).unwrap();
        s.load().unwrap();
        for i in 1..=4 {
            s.persist(&[WriteOp::Append(vec![ent(1, i, "payload")])])
                .unwrap();
        }
        drop(s);
        let full = fs::read(dir.join(WAL)).unwrap();
        // Every cut point must recover to some prefix of the acknowledged
        // writes, never to garbage and never with an error.
        for cut in 0..=full.len() {
            fs::write(dir.join(WAL), &full[..cut]).unwrap();
            let mut s = FileStorage::open(&dir).unwrap();
            let st = s.load().unwrap();
            let n = st.entries.len() as u64;
            assert!(n <= 4);
            for (i, e) in st.entries.iter().enumerate() {
                assert_eq!(e.index, i as u64 + 1);
            }
            // After recovery, the file is a clean prefix we can append to.
            s.persist(&[WriteOp::Append(vec![ent(1, n + 1, "x")])])
                .unwrap();
            let st2 = FileStorage::open(&dir).unwrap().load().unwrap();
            assert_eq!(st2.entries.len() as u64, n + 1);
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn crash_between_snapshot_and_wal_rewrite_recovers() {
        let dir = tmpdir("snapcrash");
        let mut s = FileStorage::open(&dir).unwrap();
        s.load().unwrap();
        s.persist(&[WriteOp::Append((1..=6).map(|i| ent(1, i, "v")).collect())])
            .unwrap();
        let old_wal = fs::read(dir.join(WAL)).unwrap();
        s.persist(&[WriteOp::Snapshot(Snapshot {
            meta: SnapshotMeta { index: 4, term: 1 },
            data: vec![9],
        })])
        .unwrap();
        drop(s);
        // Pretend the WAL rewrite never happened.
        fs::write(dir.join(WAL), &old_wal).unwrap();
        let st = FileStorage::open(&dir).unwrap().load().unwrap();
        assert_eq!(st.snapshot.unwrap().meta.index, 4);
        let idx: Vec<_> = st.entries.iter().map(|e| e.index).collect();
        assert_eq!(idx, vec![5, 6]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn lying_memdisk_loses_unsynced_writes() {
        let disk = MemDisk::new();
        disk.borrow_mut().lying_every = Some(2);
        let mut s = MemStorage::new(disk.clone());
        s.persist(&[WriteOp::Append(vec![ent(1, 1, "a")])]).unwrap();
        assert_eq!(s.load().unwrap().entries.len(), 1);
        disk.borrow_mut().crash();
        assert_eq!(s.load().unwrap().entries.len(), 0);
    }
}
