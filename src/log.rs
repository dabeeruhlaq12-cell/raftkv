//! The in-memory view of a node's Raft log: a snapshot boundary followed by a
//! contiguous run of entries. The durable copy lives in [`crate::storage`];
//! the node keeps both in step by emitting a write op for every mutation.

use crate::types::*;

#[derive(Clone, Debug, Default)]
pub struct RaftLog {
    /// Index/term of the last entry folded into the snapshot (0/0 if none).
    snap_index: Index,
    snap_term: Term,
    /// `entries[i].index == snap_index + 1 + i`.
    entries: Vec<Entry>,
}

impl RaftLog {
    pub fn new(snap: SnapshotMeta, entries: Vec<Entry>) -> Self {
        for (i, e) in entries.iter().enumerate() {
            assert_eq!(e.index, snap.index + 1 + i as u64, "log not contiguous");
        }
        RaftLog {
            snap_index: snap.index,
            snap_term: snap.term,
            entries,
        }
    }

    pub fn snapshot_index(&self) -> Index {
        self.snap_index
    }

    pub fn snapshot_term(&self) -> Term {
        self.snap_term
    }

    pub fn last_index(&self) -> Index {
        self.snap_index + self.entries.len() as u64
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(self.snap_term, |e| e.term)
    }

    /// Term of the entry at `index`, if known (the snapshot boundary counts).
    pub fn term(&self, index: Index) -> Option<Term> {
        if index == self.snap_index {
            return Some(self.snap_term);
        }
        self.get(index).map(|e| e.term)
    }

    pub fn get(&self, index: Index) -> Option<&Entry> {
        if index <= self.snap_index {
            return None;
        }
        self.entries.get((index - self.snap_index - 1) as usize)
    }

    /// Entries in `[from, to]`, capped at `max` entries. `from` must be
    /// greater than the snapshot index.
    pub fn slice(&self, from: Index, to: Index, max: usize) -> Vec<Entry> {
        assert!(from > self.snap_index, "slice below snapshot");
        if from > to || from > self.last_index() {
            return Vec::new();
        }
        let to = to.min(self.last_index());
        let lo = (from - self.snap_index - 1) as usize;
        let hi = ((to - self.snap_index) as usize).min(lo + max);
        self.entries[lo..hi].to_vec()
    }

    /// Is a candidate log with this last entry at least as up to date as ours
    /// (Raft §5.4.1)?
    pub fn is_up_to_date(&self, last_index: Index, last_term: Term) -> bool {
        last_term > self.last_term()
            || (last_term == self.last_term() && last_index >= self.last_index())
    }

    pub fn append(&mut self, e: Entry) {
        assert_eq!(e.index, self.last_index() + 1, "append out of order");
        assert!(e.term >= self.last_term(), "append with older term");
        self.entries.push(e);
    }

    /// Remove every entry with index >= `from`.
    pub fn truncate_from(&mut self, from: Index) {
        assert!(from > self.snap_index, "truncate below snapshot");
        let keep = (from - self.snap_index - 1) as usize;
        self.entries.truncate(keep);
    }

    /// Fold everything up to and including `index` into the snapshot boundary.
    pub fn compact(&mut self, index: Index, term: Term) {
        if index <= self.snap_index {
            return;
        }
        if index >= self.last_index() {
            self.entries.clear();
        } else {
            debug_assert_eq!(self.term(index), Some(term));
            let drop = (index - self.snap_index) as usize;
            self.entries.drain(..drop);
        }
        self.snap_index = index;
        self.snap_term = term;
    }

    /// First index whose term equals `term`, searching backwards from `from`.
    /// Used to skip a whole conflicting term in one round trip.
    pub fn first_index_of_term(&self, from: Index, term: Term) -> Index {
        let mut i = from;
        while i > self.snap_index + 1 && self.term(i - 1) == Some(term) {
            i -= 1;
        }
        i
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(term: Term, index: Index) -> Entry {
        Entry {
            term,
            index,
            payload: Payload::Noop,
        }
    }

    #[test]
    fn basic_ops() {
        let mut l = RaftLog::default();
        assert_eq!(l.last_index(), 0);
        assert_eq!(l.term(0), Some(0));
        for i in 1..=5 {
            l.append(e(if i < 4 { 1 } else { 2 }, i));
        }
        assert_eq!(l.last_term(), 2);
        assert_eq!(l.first_index_of_term(5, 2), 4);
        assert_eq!(l.slice(2, 4, 10).len(), 3);
        assert_eq!(l.slice(2, 4, 2).len(), 2);
        l.compact(3, 1);
        assert_eq!(l.snapshot_index(), 3);
        assert_eq!(l.term(3), Some(1));
        assert_eq!(l.term(2), None);
        assert_eq!(l.get(4).unwrap().index, 4);
        l.truncate_from(5);
        assert_eq!(l.last_index(), 4);
        l.compact(10, 3);
        assert_eq!(l.last_index(), 10);
        assert_eq!(l.last_term(), 3);
    }

    #[test]
    fn up_to_date() {
        let mut l = RaftLog::default();
        l.append(e(1, 1));
        l.append(e(2, 2));
        assert!(l.is_up_to_date(2, 2));
        assert!(l.is_up_to_date(1, 3));
        assert!(!l.is_up_to_date(5, 1));
        assert!(!l.is_up_to_date(1, 2));
    }
}
