//! The state machine: an in-memory map from string keys to string values.
//!
//! Later, every node in the cluster keeps one of these. Raft's whole job will be to
//! make sure every node feeds the same commands into `apply`, in the same order.

use crate::codec::{Reader, Writer};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Client ids with this bit set belong to connections that don't number
/// their requests (the server makes one up per connection). Those requests are
/// never retried, so they need no session: keeping one per connection would
/// only fill the map with sessions that are never used again.
pub const ANONYMOUS_CLIENT: u64 = 1 << 62;

/// Whether `client` is an id the server made up for an unnumbered connection.
pub fn is_anonymous(client: u64) -> bool {
    client & ANONYMOUS_CLIENT != 0
}

/// A request that was not run because its client has already sent a newer
/// one: the client gave up on it, and running it now could undo later writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Superseded;

/// The first bytes of a binary snapshot, then its format version.
const SNAPSHOT_MAGIC: &[u8; 4] = b"RKVS";
const SNAPSHOT_VERSION: u32 = 1;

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
    /// The cluster's members (node id and address) as of the last applied
    /// membership change, if there has been one. Lives here so snapshots
    /// carry it; Raft goes by newer configs in its log first.
    #[serde(default)]
    members: Option<BTreeMap<u64, String>>,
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
    ///
    /// A request older than the client's latest isn't run, and answers `None`;
    /// `apply_checked` tells that case apart.
    pub fn apply_at(&mut self, client: u64, seq: u64, time: u64, cmd: &Command) -> Option<String> {
        self.apply_checked(client, seq, time, cmd).unwrap_or(None)
    }

    /// `apply_at`, but a request that was superseded by a newer one from the
    /// same client is an error, so whoever is waiting on it can be told it
    /// didn't run. Anonymous clients (see `is_anonymous`) get no session.
    pub fn apply_checked(
        &mut self,
        client: u64,
        seq: u64,
        time: u64,
        cmd: &Command,
    ) -> Result<Option<String>, Superseded> {
        if time > self.clock {
            self.clock = time;
            self.expire();
        }
        if is_anonymous(client) {
            return Ok(self.apply(cmd));
        }
        let answer = match self.sessions.get(&client) {
            Some((last, answer)) if seq == *last => Ok(answer.clone()), // A repeat: same answer, no second run.
            Some((last, _)) if seq < *last => Err(Superseded),          // The client gave up on this one.
            _ => {
                let answer = self.apply(cmd);
                self.sessions.insert(client, (seq, answer.clone()));
                Ok(answer)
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

    pub fn members(&self) -> Option<&BTreeMap<u64, String>> {
        self.members.as_ref()
    }

    pub fn set_members(&mut self, members: BTreeMap<u64, String>) {
        self.members = Some(members);
    }

    /// The whole store (data and client sessions) in the binary snapshot
    /// format, version 1:
    ///
    /// ```text
    ///   "RKVS"  version: u32  body length: u64  body  CRC-32 of everything before it: u32
    ///   body:   clock  expired
    ///           count, then per key:     key, value  (each a length + bytes)
    ///           count, then per session: client  seq  answer (0, or 1 + length + bytes)
    ///           count, then per client:  client  last used
    ///           members: 0, or 1 + count, then per member: id, address
    /// ```
    ///
    /// The header integers are fixed-width little-endian; everything in the
    /// body is a varint (see `codec::Writer::varint`). Keys come out sorted,
    /// which lets `decode` build its maps in one pass.
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Writer::default();
        b.varint(self.clock);
        b.varint(self.expired);
        b.varint(self.data.len() as u64);
        for (k, v) in &self.data {
            b.bytes(k.as_bytes());
            b.bytes(v.as_bytes());
        }
        b.varint(self.sessions.len() as u64);
        for (&client, (seq, answer)) in &self.sessions {
            b.varint(client);
            b.varint(*seq);
            match answer {
                None => b.u8(0),
                Some(a) => {
                    b.u8(1);
                    b.bytes(a.as_bytes());
                }
            }
        }
        b.varint(self.last_used.len() as u64);
        for (&client, &time) in &self.last_used {
            b.varint(client);
            b.varint(time);
        }
        match &self.members {
            None => b.u8(0),
            Some(m) => {
                b.u8(1);
                b.varint(m.len() as u64);
                for (&id, addr) in m {
                    b.varint(id);
                    b.bytes(addr.as_bytes());
                }
            }
        }
        let mut out = Writer { buf: Vec::with_capacity(b.buf.len() + 20) };
        out.buf.extend_from_slice(SNAPSHOT_MAGIC);
        out.u32(SNAPSHOT_VERSION);
        out.u64(b.buf.len() as u64);
        out.buf.extend_from_slice(&b.buf);
        let crc = crc32fast::hash(&out.buf);
        out.u32(crc);
        out.buf
    }

    /// Read a snapshot written by `encode`, or by an older version of RaftKV
    /// (JSON, which starts with `{`). Damaged or unknown data is an error.
    /// Call `prepare` on the result.
    pub fn decode(data: &[u8]) -> Result<KvStore, String> {
        if data.first() == Some(&b'{') {
            return serde_json::from_slice(data).map_err(|e| format!("bad JSON snapshot: {e}"));
        }
        if data.len() < 20 || &data[..4] != SNAPSHOT_MAGIC {
            return Err("not a RaftKV snapshot".into());
        }
        let mut header = Reader::new(&data[4..16]);
        let (version, len) = (header.u32()?, header.u64()?);
        if version != SNAPSHOT_VERSION {
            return Err(format!("snapshot format version {version} is newer than this program understands"));
        }
        let body_end = data.len() - 4;
        if len != (body_end - 16) as u64 {
            return Err(format!("snapshot body is {} bytes, header says {len}", body_end - 16));
        }
        let crc = u32::from_le_bytes(data[body_end..].try_into().unwrap());
        if crc32fast::hash(&data[..body_end]) != crc {
            return Err("snapshot checksum mismatch".into());
        }
        let mut r = Reader::new(&data[16..body_end]);
        let (clock, expired) = (r.varint()?, r.varint()?);
        // Each list is sorted (it was written from a sorted map), so collecting
        // it builds the map in one pass instead of one insert at a time.
        let n = r.count(2)?;
        let mut data = Vec::with_capacity(n);
        for _ in 0..n {
            data.push((r.string()?, r.string()?));
        }
        let n = r.count(3)?;
        let mut sessions = Vec::with_capacity(n);
        for _ in 0..n {
            let (client, seq) = (r.varint()?, r.varint()?);
            let answer = match r.u8()? {
                0 => None,
                1 => Some(r.string()?),
                t => return Err(format!("bad answer tag {t}")),
            };
            sessions.push((client, (seq, answer)));
        }
        let n = r.count(2)?;
        let mut last_used = Vec::with_capacity(n);
        for _ in 0..n {
            last_used.push((r.varint()?, r.varint()?));
        }
        let members = match r.u8()? {
            0 => None,
            1 => {
                let mut m = BTreeMap::new();
                for _ in 0..r.count(2)? {
                    let id = r.varint()?;
                    m.insert(id, r.string()?);
                }
                Some(m)
            }
            t => return Err(format!("bad members tag {t}")),
        };
        let kv = KvStore {
            data: data.into_iter().collect(),
            members,
            sessions: sessions.into_iter().collect(),
            last_used: last_used.into_iter().collect(),
            clock,
            expired,
            ..KvStore::default()
        };
        if r.remaining() != 0 {
            return Err(format!("{} unexpected bytes at the end of the snapshot", r.remaining()));
        }
        Ok(kv)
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
    fn superseded_requests_are_reported_and_not_run() {
        let mut kv = KvStore::new();
        let put = |v: &str| Command::Put { key: "k".into(), value: v.into() };
        assert_eq!(kv.apply_checked(1, 5, 0, &put("new")), Ok(None));
        assert_eq!(kv.apply_checked(1, 4, 0, &put("old")), Err(Superseded));
        assert_eq!(kv.get("k").map(String::as_str), Some("new"));
    }

    #[test]
    fn anonymous_clients_get_no_session() {
        let mut kv = KvStore::new();
        let put = |v: &str| Command::Put { key: "k".into(), value: v.into() };
        for conn in 0..100u64 {
            assert!(kv.apply_checked(ANONYMOUS_CLIENT | conn << 32 | 1, 1, 0, &put("x")).is_ok());
        }
        assert_eq!(kv.sessions(), 0);
        assert!(kv.apply_checked(7, 0, 0, &put("y")).is_ok());
        assert_eq!(kv.sessions(), 1);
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
        let mut copy = KvStore::decode(&kv.encode()).unwrap();
        copy.prepare(Some(1000));
        assert_eq!(copy, kv);
        for k in [&mut kv, &mut copy] {
            k.apply_at(3, 0, 1500, &put("c"));
        }
        assert_eq!(copy, kv);
        assert_eq!(kv.sessions(), 2, "client 1 expired, 2 and 3 remain");
    }

    fn sample() -> KvStore {
        let mut kv = KvStore::new();
        kv.prepare(Some(1000));
        for i in 0..50u64 {
            let cmd = Command::Put { key: format!("key-{i}"), value: "v".repeat(i as usize) };
            kv.apply_at(i % 7, i, i * 10, &cmd);
        }
        kv.apply_at(9, 1, 600, &Command::Delete { key: "key-3".into() });
        kv.set_members([(1, "127.0.0.1:7001".to_string()), (4, String::new())].into());
        kv
    }

    #[test]
    fn binary_snapshot_round_trips() {
        let kv = sample();
        let mut copy = KvStore::decode(&kv.encode()).unwrap();
        copy.prepare(Some(1000));
        assert_eq!(copy, kv);
        let mut empty = KvStore::decode(&KvStore::new().encode()).unwrap();
        empty.prepare(None);
        assert_eq!(empty, KvStore::new());
    }

    #[test]
    fn old_json_snapshots_still_load() {
        let kv = sample();
        let mut copy = KvStore::decode(serde_json::to_string(&kv).unwrap().as_bytes()).unwrap();
        copy.prepare(Some(1000));
        assert_eq!(copy, kv);
    }

    #[test]
    fn damaged_snapshots_are_refused() {
        let good = sample().encode();
        // Every truncation, and a flipped bit anywhere, is caught.
        for cut in 0..good.len() {
            assert!(KvStore::decode(&good[..cut]).is_err(), "truncated to {cut} bytes was accepted");
        }
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x10;
            assert!(KvStore::decode(&bad).is_err(), "a flipped bit at byte {i} was accepted");
        }
        let mut future = good.clone();
        future[4] = 2;
        assert!(KvStore::decode(&future).unwrap_err().contains("version 2"));
    }

    /// Size and speed of the binary format against the JSON one, at 100k and
    /// 1M keys. Run with
    /// `cargo test --release --lib -- --ignored --nocapture snapshot_format`.
    #[test]
    #[ignore]
    fn snapshot_format_size_and_speed() {
        for keys in [100_000u64, 1_000_000] {
            let mut kv = KvStore::new();
            for i in 0..keys {
                let cmd =
                    Command::Put { key: format!("key-{i:08}"), value: format!("value-{i:08}-{}", "x".repeat(80)) };
                kv.apply_at(i % 1000, i, 0, &cmd);
            }
            let t = std::time::Instant::now();
            let json = serde_json::to_vec(&kv).unwrap();
            let json_write = t.elapsed();
            let t = std::time::Instant::now();
            let _: KvStore = serde_json::from_slice(&json).unwrap();
            let json_read = t.elapsed();
            let t = std::time::Instant::now();
            let bin = kv.encode();
            let bin_write = t.elapsed();
            let t = std::time::Instant::now();
            KvStore::decode(&bin).unwrap();
            let bin_read = t.elapsed();
            println!(
                "{keys} keys: JSON {} bytes, write {json_write:?}, read {json_read:?}; \
                 binary {} bytes, write {bin_write:?}, read {bin_read:?}",
                json.len(),
                bin.len()
            );
        }
    }
}
