//! What a Raft node must keep on disk, and an in-memory "disk" for the simulator.
//!
//! Raft is only safe if a few things survive a crash: the current term, who this
//! node voted for in that term, and the log. A node must make those durable before
//! it sends any message that depends on them. Otherwise it could, for example, vote
//! twice in the same term after a restart.

use crate::raft::{Entry, NodeId, Term};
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
    /// Everything that was stored before the last crash.
    fn load(&mut self) -> (HardState, Vec<Entry>);

    fn save_hard_state(&mut self, hs: &HardState);

    /// Write `entries` to the log. Any existing entries at or after
    /// `entries[0].index` are discarded first.
    fn append_entries(&mut self, entries: &[Entry]);

    fn sync(&mut self) {}
}

#[derive(Clone, Debug, Default)]
struct DiskState {
    hs: HardState,
    log: Vec<Entry>,
}

/// An in-memory disk shared between a node and the simulator. When the simulator
/// "crashes" a node it throws the node away but keeps this, exactly like a real
/// machine losing its RAM but keeping its hard drive.
#[derive(Clone, Debug, Default)]
pub struct MemDisk {
    inner: Arc<Mutex<DiskState>>,
}

impl MemDisk {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn hard_state(&self) -> HardState {
        self.inner.lock().unwrap().hs.clone()
    }
}

impl Disk for MemDisk {
    fn load(&mut self) -> (HardState, Vec<Entry>) {
        let s = self.inner.lock().unwrap();
        (s.hs.clone(), s.log.clone())
    }

    fn save_hard_state(&mut self, hs: &HardState) {
        self.inner.lock().unwrap().hs = hs.clone();
    }

    fn append_entries(&mut self, entries: &[Entry]) {
        let Some(first) = entries.first() else { return };
        let mut s = self.inner.lock().unwrap();
        s.log.retain(|e| e.index < first.index);
        s.log.extend_from_slice(entries);
    }
}

/// One record in a node's on-disk log.
#[derive(Debug, Serialize, Deserialize)]
enum Record {
    HardState(HardState),
    /// Entries to write. Anything already stored at or after the first one's
    /// index is replaced.
    Entries(Vec<Entry>),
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
    loaded: Option<(HardState, Vec<Entry>)>,
}

impl FileDisk {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<FileDisk> {
        let (wal, records) = Wal::open(dir.as_ref().join("raft.wal"))?;
        let mut hs = HardState::default();
        let mut log: Vec<Entry> = Vec::new();
        for raw in records {
            let rec: Record =
                serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            match rec {
                Record::HardState(h) => hs = h,
                Record::Entries(entries) => {
                    if let Some(first) = entries.first() {
                        log.truncate((first.index - 1) as usize);
                        log.extend(entries);
                    }
                }
            }
        }
        Ok(FileDisk { wal, dirty: false, loaded: Some((hs, log)) })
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
    fn load(&mut self) -> (HardState, Vec<Entry>) {
        self.loaded.take().expect("FileDisk::load is called once")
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
        let (hs, log) = disk.load();
        assert_eq!(hs, HardState { term: 4, voted_for: None });
        assert_eq!(log, vec![entry(1, 1), entry(2, 3)]);
        std::fs::remove_dir_all(&d).ok();
    }
}
