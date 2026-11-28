//! A linearizability checker for key-value histories.
//!
//! **Linearizable** means: the store behaves as if every operation happened
//! instantly, one at a time, at some moment between when the client sent it
//! and when the client got the answer. Clients can't tell it apart from a
//! single, perfectly ordered copy of the data.
//!
//! The checker gets the history the clients saw: every operation with the
//! moment it was sent (`call`), the moment the answer came back (`ret`) and
//! the answer. It searches for an order of the operations that:
//!
//! 1. respects real time: if A finished before B started, A comes first, and
//! 2. gives every operation the answer it actually got, when replayed on a
//!    plain map.
//!
//! If no such order exists, the store broke linearizability.
//!
//! Operations that never got an answer (the client timed out) are
//! **indefinite**: they may have happened at any moment after `call`, or never.
//! The checker tries both.
//!
//! The search is the Wing-Gong algorithm with Lowe's memoization (the same
//! approach as the Porcupine and Knossos checkers). Keys are independent, so
//! each key's history is checked on its own, which keeps the search small.

use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpKind {
    Get,
    Put(String),
    Delete,
}

/// One client operation, as the client saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    pub client: u64,
    pub key: String,
    pub kind: OpKind,
    /// When the request was sent (any increasing clock).
    pub call: u64,
    /// When the answer arrived. `None` if it never did.
    pub ret: Option<u64>,
    /// The answer: the value for `Get`, the previous value for `Put`/`Delete`.
    /// Ignored when `ret` is `None`.
    pub output: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A valid order exists for every key.
    Linearizable,
    /// No valid order exists for this key. `ops` is that key's history.
    Violation { key: String, ops: Vec<Op> },
    /// The search for this key ran past its budget without an answer.
    Unknown { key: String },
}

/// Check a whole history. `budget` caps the states explored per key.
pub fn check(history: &[Op], budget: usize) -> Outcome {
    let mut by_key: BTreeMap<&str, Vec<Op>> = BTreeMap::new();
    for op in history {
        by_key.entry(&op.key).or_default().push(op.clone());
    }
    let mut unknown = None;
    for (key, ops) in by_key {
        match check_key(ops.clone(), budget) {
            Some(true) => {}
            Some(false) => return Outcome::Violation { key: key.to_string(), ops },
            None => unknown = unknown.or(Some(key.to_string())),
        }
    }
    match unknown {
        Some(key) => Outcome::Unknown { key },
        None => Outcome::Linearizable,
    }
}

/// Replay one operation on the value it sees. Returns the new value, or
/// `None` if the answer the client got is impossible from this value.
fn apply(op: &Op, value: &Option<String>) -> Option<Option<String>> {
    let definite = op.ret.is_some();
    if definite && op.output != *value {
        return None; // Every op's answer is the value it saw.
    }
    Some(match &op.kind {
        OpKind::Get => value.clone(),
        OpKind::Put(v) => Some(v.clone()),
        OpKind::Delete => None,
    })
}

/// `Some(true)`: linearizable. `Some(false)`: not. `None`: out of budget.
fn check_key(mut ops: Vec<Op>, budget: usize) -> Option<bool> {
    // A read that never answered changes nothing and promised nothing.
    ops.retain(|op| op.ret.is_some() || op.kind != OpKind::Get);
    ops.sort_by_key(|op| op.call);
    let n = ops.len();
    let words = n.div_ceil(64);
    let definite = ops.iter().filter(|op| op.ret.is_some()).count();
    let ret = |i: usize| ops[i].ret.unwrap_or(u64::MAX);

    // Depth-first search over (which ops are already placed, current value).
    // `seen` remembers states already explored so none is explored twice.
    let start = (vec![0u64; words], None::<String>, 0usize);
    let mut stack = vec![start.clone()];
    let mut seen: HashSet<(Vec<u64>, Option<String>)> = HashSet::new();
    seen.insert((start.0, start.1));

    while let Some((done, value, placed_definite)) = stack.pop() {
        if placed_definite == definite {
            return Some(true); // Every answered op has a valid place.
        }
        if seen.len() > budget {
            return None;
        }
        let is_done = |i: usize| done[i / 64] >> (i % 64) & 1 == 1;
        // An op can go next only if it started before every unplaced op ended:
        // anything that ended before it started must already be placed.
        let deadline = (0..n).filter(|&i| !is_done(i)).map(ret).min().unwrap_or(u64::MAX);
        for i in (0..n).filter(|&i| !is_done(i)) {
            if ops[i].call >= deadline {
                break; // Sorted by call, so no later op qualifies either.
            }
            if let Some(next) = apply(&ops[i], &value) {
                let mut d = done.clone();
                d[i / 64] |= 1 << (i % 64);
                if seen.insert((d.clone(), next.clone())) {
                    let placed = placed_definite + ops[i].ret.is_some() as usize;
                    stack.push((d, next, placed));
                }
            }
        }
    }
    Some(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(kind: OpKind, call: u64, ret: Option<u64>, output: Option<&str>) -> Op {
        Op { client: 0, key: "k".into(), kind, call, ret, output: output.map(String::from) }
    }
    fn put(v: &str) -> OpKind {
        OpKind::Put(v.into())
    }
    fn is_ok(h: &[Op]) -> bool {
        check(h, 1_000_000) == Outcome::Linearizable
    }

    #[test]
    fn sequential_history_is_linearizable() {
        let h = [
            op(put("1"), 1, Some(2), None),
            op(OpKind::Get, 3, Some(4), Some("1")),
            op(put("2"), 5, Some(6), Some("1")),
            op(OpKind::Delete, 7, Some(8), Some("2")),
            op(OpKind::Get, 9, Some(10), None),
        ];
        assert!(is_ok(&h));
    }

    #[test]
    fn stale_read_is_caught() {
        // put 1, then put 2 finishes, then a read starts and still sees 1.
        let h = [
            op(put("1"), 1, Some(2), None),
            op(put("2"), 3, Some(4), Some("1")),
            op(OpKind::Get, 5, Some(6), Some("1")),
        ];
        assert!(!is_ok(&h));
    }

    #[test]
    fn concurrent_read_may_see_either_value() {
        for seen in [None, Some("1")] {
            let h = [op(put("1"), 1, Some(10), None), op(OpKind::Get, 2, Some(3), seen)];
            assert!(is_ok(&h), "read returning {seen:?} should be allowed");
        }
    }

    #[test]
    fn reads_cannot_go_back_in_time() {
        // Two reads during one long put: the first sees the new value, the
        // second (which starts after the first ended) sees the old one.
        let h = [
            op(put("1"), 1, Some(20), None),
            op(OpKind::Get, 2, Some(3), Some("1")),
            op(OpKind::Get, 4, Some(5), None),
        ];
        assert!(!is_ok(&h));
    }

    #[test]
    fn unanswered_write_may_or_may_not_happen() {
        for seen in [None, Some("1")] {
            let h = [op(put("1"), 1, None, None), op(OpKind::Get, 5, Some(6), seen)];
            assert!(is_ok(&h), "read returning {seen:?} should be allowed");
        }
    }

    #[test]
    fn unanswered_write_cannot_take_effect_before_it_was_sent() {
        let h = [op(OpKind::Get, 1, Some(2), Some("1")), op(put("1"), 3, None, None)];
        assert!(!is_ok(&h));
    }

    #[test]
    fn wrong_previous_value_is_caught() {
        let h = [op(put("1"), 1, Some(2), None), op(put("2"), 3, Some(4), None)];
        assert!(!is_ok(&h));
    }

    #[test]
    fn keys_are_checked_independently() {
        let mut a = op(put("1"), 1, Some(2), None);
        a.key = "a".into();
        let mut b = op(OpKind::Get, 3, Some(4), None);
        b.key = "b".into();
        assert!(is_ok(&[a, b]));
    }

    #[test]
    fn many_concurrent_ops_finish_quickly() {
        // 12 overlapping writes and reads on one key: a lot of possible orders,
        // which the memoized search must still handle fast.
        let mut h = Vec::new();
        for i in 0..12u64 {
            h.push(op(put(&format!("v{i}")), i, Some(100 + i), None));
        }
        h.iter_mut().for_each(|o| o.ret = None); // all indefinite
        h.push(op(OpKind::Get, 200, Some(201), Some("v7")));
        assert!(is_ok(&h));
    }
}
