//! The state machine: an in-memory map from string keys to string values.
//!
//! Later, every node in the cluster keeps one of these. Raft's whole job will be to
//! make sure every node feeds the same commands into `apply`, in the same order.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Command {
    Get { key: String },
    Put { key: String, value: String },
    Delete { key: String },
}

impl Command {
    pub fn key(&self) -> &str {
        match self {
            Command::Get { key } | Command::Put { key, .. } | Command::Delete { key } => key,
        }
    }

    pub fn is_read(&self) -> bool {
        matches!(self, Command::Get { .. })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvStore {
    data: BTreeMap<String, String>,
    /// Per client: the sequence number of its last request and the answer it
    /// got. Used to spot repeats of a request (a retry, or a message the
    /// network delivered twice) so they don't run a second time.
    sessions: BTreeMap<u64, (u64, Option<String>)>,
    /// When each client last used its session, by the leader clock written
    /// into the log (milliseconds).
    #[serde(default)]
    last_used: BTreeMap<u64, u64>,
    /// The latest time seen in the log. Only moves forward.
    #[serde(default)]
    clock: u64,
    /// How many sessions have expired so far.
    #[serde(default)]
    expired: u64,
    /// The same sessions, oldest use first (rebuilt from `last_used` on load).
    #[serde(skip)]
    by_age: BTreeSet<(u64, u64)>,
    /// Sessions unused for longer than this (ms) are dropped. Not stored:
    /// every node takes it from its own config (see `prepare`).
    #[serde(skip)]
    session_ttl: Option<u64>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set how long an unused client session lives (ms; `None`: forever), and
    /// rebuild the bookkeeping that isn't stored. Call it after creating or
    /// loading a store.
    pub fn prepare(&mut self, session_ttl: Option<u64>) {
        self.session_ttl = session_ttl;
        for &client in self.sessions.keys() {
            // Sessions from before expiry existed count as used just now.
            self.last_used.entry(client).or_insert(self.clock);
        }
        self.by_age = self.last_used.iter().map(|(&c, &t)| (t, c)).collect();
    }

    /// Apply request number `seq` from `client`, at most once.
    ///
    /// Every client numbers its requests 0, 1, 2, ... and has one in flight at
    /// a time. If this request already ran, its saved answer is returned and
    /// the map is not touched again. Without this, a write delivered twice
    /// could run twice and overwrite another client's newer write.
    pub fn apply_once(&mut self, client: u64, seq: u64, cmd: &Command) -> Option<String> {
        self.apply_at(client, seq, 0, cmd)
    }

    /// `apply_once`, for a command the leader stamped with `time` (ms; 0 if it
    /// has none). Time comes from the log, never from this node's clock, so
    /// every node drops exactly the same sessions at exactly the same point.
    ///
    /// Dropping a session is safe because clients give up on a request long
    /// before it would expire (seconds, against an hour by default): by then
    /// no copy of an old request can still turn up and be mistaken for new.
    pub fn apply_at(&mut self, client: u64, seq: u64, time: u64, cmd: &Command) -> Option<String> {
        if time > self.clock {
            self.clock = time;
            self.expire();
        }
        let answer = match self.sessions.get(&client) {
            Some((last, answer)) if seq == *last => answer.clone(), // A repeat: same answer, no second run.
            Some((last, _)) if seq < *last => None, // Older than the client's latest: it gave up on this one.
            _ => {
                let answer = self.apply(cmd);
                self.sessions.insert(client, (seq, answer.clone()));
                answer
            }
        };
        self.touch(client);
        answer
    }

    /// Note that `client` used its session now.
    fn touch(&mut self, client: u64) {
        if let Some(old) = self.last_used.insert(client, self.clock) {
            self.by_age.remove(&(old, client));
        }
        self.by_age.insert((self.clock, client));
    }

    /// Drop every session unused for longer than the time to live.
    fn expire(&mut self) {
        let Some(ttl) = self.session_ttl else { return };
        while let Some(&(used, client)) = self.by_age.first() {
            if used.saturating_add(ttl) >= self.clock {
                break;
            }
            self.by_age.pop_first();
            self.last_used.remove(&client);
            self.sessions.remove(&client);
            self.expired += 1;
        }
    }

    /// Number of client sessions being remembered.
    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    /// Number of sessions that have expired so far.
    pub fn expired_sessions(&self) -> u64 {
        self.expired
    }

    /// Apply a command. `Get` returns the current value; `Put` and `Delete`
    /// return the value that was there before.
    pub fn apply(&mut self, cmd: &Command) -> Option<String> {
        match cmd {
            Command::Get { key } => self.data.get(key).cloned(),
            Command::Put { key, value } => self.data.insert(key.clone(), value.clone()),
            Command::Delete { key } => self.data.remove(key),
        }
    }

    /// Answer a read-only command without needing `&mut self`.
    /// Returns `None` for write commands, which must go through `apply`.
    pub fn apply_read(&self, cmd: &Command) -> Option<String> {
        match cmd {
            Command::Get { key } => self.data.get(key).cloned(),
            _ => None,
        }
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.data.get(key)
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_delete() {
        let mut kv = KvStore::new();
        let put = |k: &str, v: &str| Command::Put { key: k.into(), value: v.into() };
        assert_eq!(kv.apply(&put("a", "1")), None);
        assert_eq!(kv.apply(&put("a", "2")), Some("1".into()));
        assert_eq!(kv.apply(&Command::Get { key: "a".into() }), Some("2".into()));
        assert_eq!(kv.apply(&Command::Delete { key: "a".into() }), Some("2".into()));
        assert_eq!(kv.apply(&Command::Get { key: "a".into() }), None);
    }

    #[test]
    fn repeated_request_runs_once() {
        let mut kv = KvStore::new();
        let put = |v: &str| Command::Put { key: "k".into(), value: v.into() };
        assert_eq!(kv.apply_once(1, 0, &put("a")), None);
        assert_eq!(kv.apply_once(2, 0, &put("b")), Some("a".into()));
        // Client 1's request 0 arrives again: same answer, and "b" survives.
        assert_eq!(kv.apply_once(1, 0, &put("a")), None);
        assert_eq!(kv.get("k").map(String::as_str), Some("b"));
        assert_eq!(kv.apply_once(1, 1, &put("c")), Some("b".into()));
    }

    #[test]
    fn unused_sessions_expire_by_log_time() {
        let mut kv = KvStore::new();
        kv.prepare(Some(1000));
        let put = |v: &str| Command::Put { key: "k".into(), value: v.into() };
        kv.apply_at(1, 0, 100, &put("a"));
        kv.apply_at(2, 0, 600, &put("b"));
        assert_eq!(kv.sessions(), 2);
        // Client 1 last used its session at 100; at 1101 it's been 1001 ms.
        kv.apply_at(2, 1, 1101, &put("c"));
        assert_eq!(kv.sessions(), 1, "client 1's session should be gone");
        // Using a session keeps it alive.
        kv.apply_at(2, 1, 2000, &put("c")); // a retry, at 2000
        kv.apply_at(3, 0, 2900, &put("d"));
        assert_eq!(kv.sessions(), 2);
        // Without a time to live, nothing expires.
        let mut forever = KvStore::new();
        forever.prepare(None);
        forever.apply_at(1, 0, 1, &put("a"));
        forever.apply_at(2, 0, u64::MAX / 2, &put("b"));
        assert_eq!(forever.sessions(), 2);
    }

    #[test]
    fn expiry_survives_a_snapshot_round_trip() {
        let mut kv = KvStore::new();
        kv.prepare(Some(1000));
        let put = |v: &str| Command::Put { key: "k".into(), value: v.into() };
        kv.apply_at(1, 0, 100, &put("a"));
        kv.apply_at(2, 0, 900, &put("b"));
        let mut copy: KvStore = serde_json::from_str(&serde_json::to_string(&kv).unwrap()).unwrap();
        copy.prepare(Some(1000));
        assert_eq!(copy, kv);
        for k in [&mut kv, &mut copy] {
            k.apply_at(3, 0, 1500, &put("c"));
        }
        assert_eq!(copy, kv);
        assert_eq!(kv.sessions(), 2, "client 1 expired, 2 and 3 remain");
    }
}
