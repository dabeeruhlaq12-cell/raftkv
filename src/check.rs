//! Linearizability checking for key-value histories.
//!
//! A history is a set of client operations, each with an invocation time, a
//! response time (or none, if the client never learned the outcome), an input
//! and an observed output. The history is linearizable if every operation can
//! be assigned a single instant between its invocation and response such that
//! executing the operations in that order on a sequential register produces
//! the observed outputs (Herlihy & Wing, 1990).
//!
//! Linearizability is compositional, so the history is split per key and each
//! key is checked independently. Each check is the Wing & Gong backtracking
//! search with Lowe's memoization of (linearized-set, state) pairs — the same
//! algorithm as Porcupine and Knossos' `linear` checker.
//!
//! Operations that never returned are given an infinite response time and an
//! unknown output: they may be linearized at any point after their
//! invocation, including "after everything", which models "never happened".
//! Reads that never returned constrain nothing and are dropped.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

pub type Value = Vec<u8>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    Get,
    Put(Value),
    Append(Value),
    Delete,
    Cas {
        expected: Option<Value>,
        new: Option<Value>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Value(Option<Value>),
    Ok,
    Cas(bool),
    /// The client never learned the outcome.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation {
    pub client: u64,
    pub key: Value,
    pub input: Input,
    pub output: Output,
    /// Invocation time. Times must be unique across the history's events for
    /// real-time order to be unambiguous (the simulator uses an event counter).
    pub call: u64,
    /// Response time; `u64::MAX` if the operation never returned.
    pub ret: u64,
}

type State = Option<Value>;

/// The sequential specification of one key.
fn step(state: &State, input: &Input, output: &Output) -> Option<State> {
    match (input, output) {
        (Input::Get, Output::Value(v)) => (state == v).then(|| state.clone()),
        (Input::Get, _) => None,
        (Input::Put(v), Output::Ok | Output::Unknown) => Some(Some(v.clone())),
        (Input::Append(s), Output::Ok | Output::Unknown) => {
            let mut v = state.clone().unwrap_or_default();
            v.extend_from_slice(s);
            Some(Some(v))
        }
        (Input::Delete, Output::Ok | Output::Unknown) => Some(None),
        (Input::Cas { expected, new }, Output::Cas(true)) => {
            (state == expected).then(|| new.clone())
        }
        (Input::Cas { expected, .. }, Output::Cas(false)) => {
            (state != expected).then(|| state.clone())
        }
        (Input::Cas { expected, new }, Output::Unknown) => Some(if state == expected {
            new.clone()
        } else {
            state.clone()
        }),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Linearizable,
    /// No valid linearization exists. `detail` explains where the search got stuck.
    Violation {
        key: Value,
        detail: String,
    },
    /// The search budget ran out before an answer was found.
    Inconclusive {
        key: Value,
    },
}

#[derive(Clone, Debug)]
pub struct Report {
    pub verdict: Verdict,
    pub keys: usize,
    pub ops: usize,
    pub search_steps: u64,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.verdict {
            Verdict::Linearizable => write!(
                f,
                "linearizable ({} ops over {} keys, {} search steps)",
                self.ops, self.keys, self.search_steps
            ),
            Verdict::Violation { key, detail } => write!(
                f,
                "NOT linearizable on key {:?}:\n{detail}",
                String::from_utf8_lossy(key)
            ),
            Verdict::Inconclusive { key } => write!(
                f,
                "inconclusive: search budget exhausted on key {:?}",
                String::from_utf8_lossy(key)
            ),
        }
    }
}

/// Check a whole history. `budget` bounds search steps per key.
pub fn check(history: &[Operation], budget: u64) -> Report {
    let mut by_key: BTreeMap<&[u8], Vec<Operation>> = BTreeMap::new();
    let mut ops = 0;
    for op in history {
        if op.input == Input::Get && op.output == Output::Unknown {
            continue;
        }
        ops += 1;
        by_key.entry(&op.key).or_default().push(op.clone());
    }
    let keys = by_key.len();
    let mut total = 0;
    for (key, ops_k) in by_key {
        let (res, steps) = check_key(&ops_k, budget);
        total += steps;
        match res {
            KeyResult::Ok => {}
            KeyResult::Bad(detail) => {
                return Report {
                    verdict: Verdict::Violation {
                        key: key.to_vec(),
                        detail,
                    },
                    keys,
                    ops,
                    search_steps: total,
                }
            }
            KeyResult::Budget => {
                return Report {
                    verdict: Verdict::Inconclusive { key: key.to_vec() },
                    keys,
                    ops,
                    search_steps: total,
                }
            }
        }
    }
    Report {
        verdict: Verdict::Linearizable,
        keys,
        ops,
        search_steps: total,
    }
}

enum KeyResult {
    Ok,
    Bad(String),
    Budget,
}

const NIL: usize = usize::MAX;

/// Doubly linked list of call/return events, ordered by time.
struct Events {
    op: Vec<usize>,
    is_call: Vec<bool>,
    partner: Vec<usize>,
    prev: Vec<usize>,
    next: Vec<usize>,
}

impl Events {
    fn build(ops: &[Operation]) -> Self {
        let mut evs: Vec<(u64, bool, usize)> = Vec::with_capacity(ops.len() * 2);
        for (i, o) in ops.iter().enumerate() {
            assert!(o.call < o.ret, "operation returns before it is invoked");
            evs.push((o.call, true, i));
            evs.push((o.ret, false, i));
        }
        // At equal times calls sort before returns, i.e. the two operations
        // are treated as concurrent (the permissive reading).
        evs.sort_by_key(|&(t, is_call, i)| (t, !is_call, i));
        let n = evs.len() + 1; // slot 0 is the head sentinel
        let mut ev = Events {
            op: vec![0; n],
            is_call: vec![false; n],
            partner: vec![NIL; n],
            prev: vec![NIL; n],
            next: vec![NIL; n],
        };
        let mut call_slot = vec![NIL; ops.len()];
        for (k, &(_, is_call, i)) in evs.iter().enumerate() {
            let s = k + 1;
            ev.op[s] = i;
            ev.is_call[s] = is_call;
            if is_call {
                call_slot[i] = s;
            } else {
                ev.partner[call_slot[i]] = s;
                ev.partner[s] = call_slot[i];
            }
        }
        for s in 0..n {
            ev.prev[s] = if s == 0 { NIL } else { s - 1 };
            ev.next[s] = if s + 1 < n { s + 1 } else { NIL };
        }
        ev
    }

    fn lift(&mut self, call: usize) {
        let ret = self.partner[call];
        let (p, n) = (self.prev[call], self.next[call]);
        self.next[p] = n;
        if n != NIL {
            self.prev[n] = p;
        }
        let (p, n) = (self.prev[ret], self.next[ret]);
        self.next[p] = n;
        if n != NIL {
            self.prev[n] = p;
        }
    }

    fn unlift(&mut self, call: usize) {
        let ret = self.partner[call];
        let (p, n) = (self.prev[ret], self.next[ret]);
        self.next[p] = ret;
        if n != NIL {
            self.prev[n] = ret;
        }
        let (p, n) = (self.prev[call], self.next[call]);
        self.next[p] = call;
        if n != NIL {
            self.prev[n] = call;
        }
    }
}

fn check_key(ops: &[Operation], budget: u64) -> (KeyResult, u64) {
    let mut ev = Events::build(ops);
    let words = ops.len().div_ceil(64);
    let mut linearized = vec![0u64; words];
    let mut cache: HashSet<(Vec<u64>, State)> = HashSet::new();
    let mut stack: Vec<(usize, State)> = Vec::new();
    let mut state: State = None;
    let mut entry = ev.next[0];
    let mut steps = 0u64;
    let mut best: (usize, Vec<u64>) = (0, linearized.clone());

    while ev.next[0] != NIL {
        steps += 1;
        if steps > budget {
            return (KeyResult::Budget, steps);
        }
        if ev.is_call[entry] {
            let op = &ops[ev.op[entry]];
            if let Some(new_state) = step(&state, &op.input, &op.output) {
                let i = ev.op[entry];
                let mut lin = linearized.clone();
                lin[i / 64] |= 1 << (i % 64);
                if cache.insert((lin.clone(), new_state.clone())) {
                    stack.push((entry, state));
                    state = new_state;
                    linearized = lin;
                    ev.lift(entry);
                    if stack.len() > best.0 {
                        best = (stack.len(), linearized.clone());
                    }
                    entry = ev.next[0];
                    continue;
                }
            }
            entry = ev.next[entry];
        } else {
            // A return whose call has not been linearized: backtrack.
            let Some((e, s)) = stack.pop() else {
                return (KeyResult::Bad(explain(ops, &best.1)), steps);
            };
            state = s;
            let i = ev.op[e];
            linearized[i / 64] &= !(1 << (i % 64));
            ev.unlift(e);
            entry = ev.next[e];
        }
    }
    (KeyResult::Ok, steps)
}

fn fmt_op(o: &Operation) -> String {
    let s = |v: &Option<Value>| match v {
        None => "nil".to_string(),
        Some(v) => format!("{:?}", String::from_utf8_lossy(v)),
    };
    let input = match &o.input {
        Input::Get => "get".to_string(),
        Input::Put(v) => format!("put {}", s(&Some(v.clone()))),
        Input::Append(v) => format!("append {}", s(&Some(v.clone()))),
        Input::Delete => "delete".to_string(),
        Input::Cas { expected, new } => format!("cas {} -> {}", s(expected), s(new)),
    };
    let output = match &o.output {
        Output::Value(v) => s(v),
        Output::Ok => "ok".into(),
        Output::Cas(b) => b.to_string(),
        Output::Unknown => "?".into(),
    };
    let ret = if o.ret == u64::MAX {
        "∞".to_string()
    } else {
        o.ret.to_string()
    };
    format!(
        "client {:>3}  [{:>8}, {:>8}]  {input} => {output}",
        o.client, o.call, ret
    )
}

/// Describe the deepest partial linearization the search found.
fn explain(ops: &[Operation], best: &[u64]) -> String {
    let in_best = |i: usize| best[i / 64] & (1 << (i % 64)) != 0;
    let mut order: Vec<usize> = (0..ops.len()).collect();
    order.sort_by_key(|&i| ops[i].call);
    let n_best = (0..ops.len()).filter(|&i| in_best(i)).count();
    let stuck: Vec<usize> = order.iter().copied().filter(|&i| !in_best(i)).collect();
    let mut out = format!(
        "  the longest valid linearization covers {n_best} of {} operations; \
         these could not be placed (earliest first):\n",
        ops.len()
    );
    for &i in stuck.iter().take(6) {
        out += &format!("    {}\n", fmt_op(&ops[i]));
    }
    // Show the operations overlapping the first stuck one for context.
    if let Some(&first) = stuck.first() {
        let f = &ops[first];
        out += "  operations overlapping or just before it:\n";
        let mut ctx: Vec<usize> = order
            .iter()
            .copied()
            .filter(|&i| {
                i != first && ops[i].ret >= f.call.saturating_sub(1) && ops[i].call <= f.ret
            })
            .collect();
        if ctx.len() > 10 {
            ctx.drain(..ctx.len() - 10);
        }
        for i in ctx {
            out += &format!("    {}\n", fmt_op(&ops[i]));
        }
    }
    out
}

/// Exhaustive reference checker for tiny histories (tests only).
pub fn brute_force(ops: &[Operation]) -> bool {
    fn go(ops: &[Operation], done: &mut Vec<bool>, state: &State) -> bool {
        if done.iter().all(|&d| d) {
            return true;
        }
        // An op may go next if no other pending op returned before it was invoked.
        let min_ret = ops
            .iter()
            .zip(done.iter())
            .filter(|(_, &d)| !d)
            .map(|(o, _)| o.ret)
            .min()
            .unwrap();
        for i in 0..ops.len() {
            if done[i] || ops[i].call > min_ret {
                continue;
            }
            if let Some(s) = step(state, &ops[i].input, &ops[i].output) {
                done[i] = true;
                if go(ops, done, &s) {
                    return true;
                }
                done[i] = false;
            }
        }
        false
    }
    let mut by_key: BTreeMap<&[u8], Vec<Operation>> = BTreeMap::new();
    for op in ops {
        if op.input == Input::Get && op.output == Output::Unknown {
            continue;
        }
        by_key.entry(&op.key).or_default().push(op.clone());
    }
    by_key
        .values()
        .all(|k| go(k, &mut vec![false; k.len()], &None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;

    fn op(client: u64, input: Input, output: Output, call: u64, ret: u64) -> Operation {
        Operation {
            client,
            key: b"k".to_vec(),
            input,
            output,
            call,
            ret,
        }
    }
    fn v(s: &str) -> Option<Value> {
        Some(s.as_bytes().to_vec())
    }
    fn lin(h: &[Operation]) -> bool {
        matches!(check(h, 1_000_000).verdict, Verdict::Linearizable)
    }

    #[test]
    fn concurrent_write_and_read_may_see_either() {
        let h = [
            op(1, Input::Put(b"a".to_vec()), Output::Ok, 1, 10),
            op(2, Input::Get, Output::Value(None), 2, 3),
            op(3, Input::Get, Output::Value(v("a")), 4, 5),
        ];
        assert!(lin(&h));
    }

    #[test]
    fn stale_read_after_write_returned_is_caught() {
        let h = [
            op(1, Input::Put(b"a".to_vec()), Output::Ok, 1, 2),
            op(2, Input::Get, Output::Value(None), 3, 4),
        ];
        let r = check(&h, 1_000_000);
        assert!(matches!(r.verdict, Verdict::Violation { .. }), "{r}");
    }

    #[test]
    fn reads_cannot_go_back_in_time() {
        // Two sequential reads by different clients observe a then nil, but
        // only one write happened: once a read saw "a", later reads must too.
        let h = [
            op(1, Input::Put(b"a".to_vec()), Output::Ok, 1, 100),
            op(2, Input::Get, Output::Value(v("a")), 2, 3),
            op(3, Input::Get, Output::Value(None), 4, 5),
        ];
        assert!(!lin(&h));
    }

    #[test]
    fn duplicated_append_is_caught() {
        let h = [
            op(1, Input::Append(b"x;".to_vec()), Output::Ok, 1, 5),
            op(2, Input::Get, Output::Value(v("x;x;")), 6, 7),
        ];
        assert!(!lin(&h));
    }

    #[test]
    fn unknown_write_may_or_may_not_happen() {
        let h = [
            op(1, Input::Put(b"a".to_vec()), Output::Unknown, 1, u64::MAX),
            op(2, Input::Get, Output::Value(None), 2, 3),
            op(3, Input::Get, Output::Value(v("a")), 4, 5),
            op(4, Input::Get, Output::Value(v("a")), 6, 7),
        ];
        assert!(lin(&h));
        let h2 = [
            op(1, Input::Put(b"a".to_vec()), Output::Unknown, 1, u64::MAX),
            op(3, Input::Get, Output::Value(v("a")), 4, 5),
            op(4, Input::Get, Output::Value(None), 6, 7),
        ];
        assert!(!lin(&h2));
    }

    #[test]
    fn cas_semantics() {
        let h = [
            op(1, Input::Put(b"a".to_vec()), Output::Ok, 1, 2),
            op(
                2,
                Input::Cas {
                    expected: v("a"),
                    new: v("b"),
                },
                Output::Cas(true),
                3,
                6,
            ),
            op(
                3,
                Input::Cas {
                    expected: v("a"),
                    new: v("c"),
                },
                Output::Cas(true),
                4,
                7,
            ),
        ];
        assert!(!lin(&h), "two CAS from the same value cannot both win");
    }

    /// Random small histories: the optimized search must agree with brute force.
    #[test]
    fn agrees_with_brute_force_on_random_histories() {
        let mut rng = Rng::new(99);
        let (mut yes, mut no) = (0, 0);
        for _ in 0..4000 {
            let n = 1 + rng.below(7) as usize;
            let mut t = 0u64;
            let mut h = Vec::new();
            for c in 0..n {
                t += rng.range(0, 3);
                let call = t * 10 + c as u64;
                let ret = if rng.chance(0.1) {
                    u64::MAX
                } else {
                    call + rng.range(1, 40)
                };
                let vals = [None, v("a"), v("b"), v("ab")];
                let pick = |r: &mut Rng| vals[r.below(4) as usize].clone();
                let (input, output) = match rng.below(5) {
                    0 => (Input::Get, Output::Value(pick(&mut rng))),
                    1 => (
                        Input::Put(if rng.chance(0.5) {
                            b"a".to_vec()
                        } else {
                            b"b".to_vec()
                        }),
                        Output::Ok,
                    ),
                    2 => (Input::Append(b"b".to_vec()), Output::Ok),
                    3 => (Input::Delete, Output::Ok),
                    _ => (
                        Input::Cas {
                            expected: pick(&mut rng),
                            new: pick(&mut rng),
                        },
                        Output::Cas(rng.chance(0.5)),
                    ),
                };
                let output = if ret == u64::MAX {
                    Output::Unknown
                } else {
                    output
                };
                h.push(op(c as u64, input, output, call, ret));
            }
            let fast = lin(&h);
            assert_eq!(fast, brute_force(&h), "disagreement on {h:#?}");
            if fast {
                yes += 1
            } else {
                no += 1
            }
        }
        // Make sure the generator exercises both outcomes.
        assert!(yes > 500 && no > 500, "yes={yes} no={no}");
    }
}
