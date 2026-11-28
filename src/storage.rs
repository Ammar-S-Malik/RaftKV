//! What a Raft node must keep on disk, and an in-memory "disk" for the simulator.
//!
//! Raft is only safe if a few things survive a crash: the current term, who this
//! node voted for in that term, and the log. A node must make those durable before
//! it sends any message that depends on them. Otherwise it could, for example, vote
//! twice in the same term after a restart.

use crate::raft::{Entry, NodeId, Term};
use serde::{Deserialize, Serialize};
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
