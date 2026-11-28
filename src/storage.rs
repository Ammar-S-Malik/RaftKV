//! What a Raft node must keep on disk, and an in-memory "disk" for the simulator.
//!
//! Raft is only safe if a few things survive a crash: the current term, who this
//! node voted for in that term, and the log. A node must make those durable before
//! it sends any message that depends on them. Otherwise it could, for example, vote
//! twice in the same term after a restart.

use crate::raft::{Entry, NodeId, Snapshot, Term};
use crate::wal::Wal;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// The part of a node's state that must survive a crash.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
}

/// Durable storage for one Raft node.
///
/// Writes must be durable by the time `sync` returns. The node calls `sync`
/// before any message that depends on the write leaves the node.
pub trait Disk {
    /// Everything that was stored before the last crash: the hard state, the
    /// latest snapshot (if any), and the log entries after it.
    fn load(&mut self) -> (HardState, Option<Snapshot>, Vec<Entry>);

    fn save_hard_state(&mut self, hs: &HardState);

    /// Write `entries` to the log. Any existing entries at or after
    /// `entries[0].index` are discarded first.
    fn append_entries(&mut self, entries: &[Entry]);

    /// Replace everything stored with: this snapshot, this hard state, and these
    /// log entries (the ones after the snapshot). Durable when it returns.
    fn save_snapshot(&mut self, snapshot: &Snapshot, hs: &HardState, log: &[Entry]);

    fn sync(&mut self) {}
}

#[derive(Clone, Debug, Default)]
struct DiskState {
    hs: HardState,
    snapshot: Option<Snapshot>,
    log: Vec<Entry>,
    /// Writes that have been made but not synced yet, oldest first. A real disk
    /// keeps these in the operating system's cache, where a crash can lose them.
    unsynced: Vec<Write>,
}

/// One write waiting for `sync`.
#[derive(Clone, Debug)]
enum Write {
    HardState(HardState),
    Entries(Vec<Entry>),
}

impl DiskState {
    fn apply(&mut self, w: Write) {
        match w {
            Write::HardState(hs) => self.hs = hs,
            Write::Entries(entries) => {
                let first = entries[0].index;
                self.log.retain(|e| e.index < first);
                self.log.extend(entries);
            }
        }
    }
}

/// An in-memory disk shared between a node and the simulator. When the simulator
/// "crashes" a node it throws the node away but keeps this, exactly like a real
/// machine losing its RAM but keeping its hard drive.
///
/// Like a real disk, a write only becomes safe once `sync` has run. Until then it
/// sits in a cache, and `crash` decides how much of that cache made it to the
/// platter: some of the oldest unsynced writes may survive, the rest are lost.
#[derive(Clone, Debug, Default)]
pub struct MemDisk {
    inner: Arc<Mutex<DiskState>>,
}

impl MemDisk {
    pub fn new() -> Self {
        Self::default()
    }

    /// The hard state as it would be found after a crash right now (synced writes only).
    pub fn hard_state(&self) -> HardState {
        self.inner.lock().unwrap().hs.clone()
    }

    /// How many writes are waiting for a sync.
    pub fn unsynced(&self) -> usize {
        self.inner.lock().unwrap().unsynced.len()
    }

    /// The machine lost power. The oldest `keep` unsynced writes happened to reach
    /// the disk anyway (a log is written in order, so only a prefix can survive);
    /// everything after them is gone.
    pub fn crash(&self, keep: usize) {
        let mut s = self.inner.lock().unwrap();
        let pending = std::mem::take(&mut s.unsynced);
        for w in pending.into_iter().take(keep) {
            s.apply(w);
        }
    }
}

impl Disk for MemDisk {
    fn load(&mut self) -> (HardState, Option<Snapshot>, Vec<Entry>) {
        let s = self.inner.lock().unwrap();
        assert!(s.unsynced.is_empty(), "load after unsynced writes: call crash() first");
        (s.hs.clone(), s.snapshot.clone(), s.log.clone())
    }

    /// Durable when it returns (it stands for write-new-file, fsync, rename), and
    /// it replaces everything, so it also covers any writes still waiting.
    fn save_snapshot(&mut self, snapshot: &Snapshot, hs: &HardState, log: &[Entry]) {
        let mut s = self.inner.lock().unwrap();
        s.snapshot = Some(snapshot.clone());
        s.hs = hs.clone();
        s.log = log.to_vec();
        s.unsynced.clear();
    }

    fn save_hard_state(&mut self, hs: &HardState) {
        self.inner.lock().unwrap().unsynced.push(Write::HardState(hs.clone()));
    }

    fn append_entries(&mut self, entries: &[Entry]) {
        if entries.is_empty() {
            return;
        }
        self.inner.lock().unwrap().unsynced.push(Write::Entries(entries.to_vec()));
    }

    fn sync(&mut self) {
        let mut s = self.inner.lock().unwrap();
        let pending = std::mem::take(&mut s.unsynced);
        for w in pending {
            s.apply(w);
        }
    }
}

/// One record in a node's on-disk log.
#[derive(Debug, Serialize, Deserialize)]
enum Record {
    HardState(HardState),
    /// Entries to write. Anything already stored at or after the first one's
    /// index is replaced.
    Entries(Vec<Entry>),
    /// A snapshot. Only ever the first record, written by a compaction.
    Snapshot(Snapshot),
}

/// A real disk: every change is appended to a write-ahead log (the one from
/// Phase 1), and `sync` fsyncs it. On startup the log is replayed to rebuild
/// the term, the vote and the Raft log.
///
/// An I/O error panics on purpose: a node that can't trust its disk must stop
/// rather than carry on and risk breaking a promise it made.
pub struct FileDisk {
    wal: Wal,
    dirty: bool,
    loaded: Option<(HardState, Option<Snapshot>, Vec<Entry>)>,
}

impl FileDisk {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<FileDisk> {
        let (wal, records) = Wal::open(dir.as_ref().join("raft.wal"))?;
        let mut hs = HardState::default();
        let mut snapshot: Option<Snapshot> = None;
        let mut log: Vec<Entry> = Vec::new();
        for raw in records {
            let rec: Record =
                serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            match rec {
                Record::HardState(h) => hs = h,
                Record::Entries(entries) => {
                    if let Some(first) = entries.first() {
                        let base = snapshot.as_ref().map_or(0, |s| s.last_index);
                        log.truncate((first.index - 1).saturating_sub(base) as usize);
                        log.extend(entries);
                    }
                }
                Record::Snapshot(s) => {
                    snapshot = Some(s);
                    log.clear();
                }
            }
        }
        Ok(FileDisk { wal, dirty: false, loaded: Some((hs, snapshot, log)) })
    }

    /// Size of the log file in bytes.
    pub fn size(&self) -> u64 {
        self.wal.size()
    }

    fn write(&mut self, rec: &Record) {
        let bytes = serde_json::to_vec(rec).expect("record serializes");
        self.wal.append(&bytes).expect("write to the Raft log failed");
        self.dirty = true;
    }
}

impl Disk for FileDisk {
    /// Returns what was on disk when it was opened. Called once, by `RaftNode::new`.
    fn load(&mut self) -> (HardState, Option<Snapshot>, Vec<Entry>) {
        self.loaded.take().expect("FileDisk::load is called once")
    }

    /// Log compaction: atomically replace the whole file with the snapshot, the
    /// hard state and the entries after the snapshot (write a new file, fsync it,
    /// rename it over the old one). A crash at any point leaves either the old
    /// file or the new one, never a mix.
    fn save_snapshot(&mut self, snapshot: &Snapshot, hs: &HardState, log: &[Entry]) {
        let mut records = vec![
            serde_json::to_vec(&Record::Snapshot(snapshot.clone())).expect("serializes"),
            serde_json::to_vec(&Record::HardState(hs.clone())).expect("serializes"),
        ];
        if !log.is_empty() {
            records.push(serde_json::to_vec(&Record::Entries(log.to_vec())).expect("serializes"));
        }
        self.wal.rewrite(records).expect("rewriting the Raft log for a snapshot failed");
        self.dirty = false;
    }

    fn save_hard_state(&mut self, hs: &HardState) {
        self.write(&Record::HardState(hs.clone()));
    }

    fn append_entries(&mut self, entries: &[Entry]) {
        if !entries.is_empty() {
            self.write(&Record::Entries(entries.to_vec()));
        }
    }

    fn sync(&mut self) {
        if self.dirty {
            self.wal.sync().expect("fsync of the Raft log failed");
            self.dirty = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::Command;
    use crate::raft::Payload;

    fn dir(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        std::env::temp_dir().join(format!("raftkv-disk-{name}-{}-{nanos}", std::process::id()))
    }

    fn entry(index: u64, term: u64) -> Entry {
        let cmd = Command::Put { key: "k".into(), value: format!("{index}-{term}") };
        Entry { index, term, payload: Payload::Cmd { client: 1, seq: index, cmd } }
    }

    #[test]
    fn mem_disk_loses_unsynced_writes_in_a_crash() {
        let mut disk = MemDisk::new();
        disk.save_hard_state(&HardState { term: 1, voted_for: Some(1) });
        disk.append_entries(&[entry(1, 1)]);
        disk.sync();
        // Three writes that never get synced.
        disk.save_hard_state(&HardState { term: 2, voted_for: Some(3) });
        disk.append_entries(&[entry(2, 2)]);
        disk.append_entries(&[entry(3, 2)]);
        assert_eq!(disk.unsynced(), 3);
        // Crash an independent copy of the disk, keeping `keep` unsynced writes.
        let after = |keep| {
            let mut copy = MemDisk { inner: Arc::new(Mutex::new(disk.inner.lock().unwrap().clone())) };
            copy.crash(keep);
            copy.load()
        };
        // Nothing survives: back to the last sync.
        let (hs, _, log) = after(0);
        assert_eq!(hs, HardState { term: 1, voted_for: Some(1) });
        assert_eq!(log, vec![entry(1, 1)]);
        // Only the oldest unsynced write survives (a prefix, never a gap).
        let (hs, _, log) = after(1);
        assert_eq!(hs.term, 2);
        assert_eq!(log, vec![entry(1, 1)]);
        let (_, _, log) = after(3);
        assert_eq!(log, vec![entry(1, 1), entry(2, 2), entry(3, 2)]);
    }

    #[test]
    fn mem_disk_snapshot_is_durable_at_once() {
        let mut disk = MemDisk::new();
        disk.append_entries(&[entry(1, 1)]);
        let snap = Snapshot { last_index: 1, last_term: 1, data: "{}".into() };
        disk.save_snapshot(&snap, &HardState { term: 1, voted_for: None }, &[]);
        disk.crash(0);
        let (_, s, log) = disk.load();
        assert_eq!(s, Some(snap));
        assert!(log.is_empty());
    }

    #[test]
    fn file_disk_survives_reopen_and_replays_overwrites() {
        let d = dir("reopen");
        {
            let mut disk = FileDisk::open(&d).unwrap();
            disk.load();
            disk.save_hard_state(&HardState { term: 3, voted_for: Some(2) });
            disk.append_entries(&[entry(1, 1), entry(2, 1), entry(3, 1)]);
            // A new leader replaces entries 2 and 3 with its own entry 2.
            disk.append_entries(&[entry(2, 3)]);
            disk.save_hard_state(&HardState { term: 4, voted_for: None });
            disk.sync();
        }
        let mut disk = FileDisk::open(&d).unwrap();
        let (hs, snap, log) = disk.load();
        assert_eq!(hs, HardState { term: 4, voted_for: None });
        assert_eq!(snap, None);
        assert_eq!(log, vec![entry(1, 1), entry(2, 3)]);
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn file_disk_compaction_keeps_snapshot_and_later_entries() {
        let d = dir("compact");
        let snap = Snapshot { last_index: 100, last_term: 2, data: "{}".into() };
        {
            let mut disk = FileDisk::open(&d).unwrap();
            disk.load();
            disk.append_entries(&(1..=102).map(|i| entry(i, 2)).collect::<Vec<_>>());
            disk.sync();
            let big = disk.size();
            disk.save_snapshot(&snap, &HardState { term: 2, voted_for: Some(1) }, &[entry(101, 2), entry(102, 2)]);
            assert!(disk.size() < big / 10, "compaction should shrink the file");
            disk.append_entries(&[entry(103, 3)]);
            disk.sync();
        }
        let (hs, s, log) = FileDisk::open(&d).unwrap().load();
        assert_eq!(hs.voted_for, Some(1));
        assert_eq!(s, Some(snap));
        assert_eq!(log, vec![entry(101, 2), entry(102, 2), entry(103, 3)]);
        std::fs::remove_dir_all(&d).ok();
    }
}
