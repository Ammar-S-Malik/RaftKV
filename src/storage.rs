//! What a Raft node must keep on disk, and an in-memory "disk" for the simulator.
//!
//! Raft is only safe if a few things survive a crash: the current term, who this
//! node voted for in that term, and the log. A node must make those durable before
//! it sends any message that depends on them. Otherwise it could, for example, vote
//! twice in the same term after a restart.

use crate::codec::{Reader, Writer};
use crate::raft::{Entry, NodeId, Snapshot, Term};
use crate::wal::Wal;
use crate::wire;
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

    /// Log compaction: like `save_snapshot`, but it may finish later, in the
    /// background. Until it does, what's stored stays exactly as it was (the
    /// whole log, which the snapshot only summarizes), and later writes are
    /// kept as usual. Use it when the snapshot holds nothing that isn't already
    /// in the log; a snapshot from the leader must use `save_snapshot`.
    fn compact(&mut self, snapshot: &Snapshot, hs: &HardState, log: &[Entry]) {
        self.save_snapshot(snapshot, hs, log);
    }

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
    /// A compaction: the snapshot replaces every entry it covers.
    Compact(Snapshot),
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
            Write::Compact(snapshot) => {
                self.log.retain(|e| e.index > snapshot.last_index);
                self.snapshot = Some(snapshot);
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
    /// everything after them is gone. Compactions among those survivors only
    /// count if `compactions_finished` (a background compaction may not have
    /// been swapped in yet; skipping one just leaves the longer log).
    pub fn crash(&self, keep: usize, compactions_finished: bool) {
        let mut s = self.inner.lock().unwrap();
        let pending = std::mem::take(&mut s.unsynced);
        for w in pending.into_iter().take(keep) {
            if compactions_finished || !matches!(w, Write::Compact(_)) {
                s.apply(w);
            }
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

    fn compact(&mut self, snapshot: &Snapshot, _hs: &HardState, _log: &[Entry]) {
        self.inner.lock().unwrap().unsynced.push(Write::Compact(snapshot.clone()));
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

/// One record in a node's on-disk log as older versions wrote it, in JSON.
/// Still read, never written: records are binary now (see `hard_state_record`
/// and `entries_record`), as are snapshots (see `snapshot_record`).
#[derive(Debug, Serialize, Deserialize)]
enum Record {
    HardState(HardState),
    /// Entries to write. Anything already stored at or after the first one's
    /// index is replaced.
    Entries(Vec<Entry>),
    /// A snapshot as older versions wrote it: JSON, with the map as a JSON
    /// string inside. Still read, never written.
    Snapshot(JsonSnapshot),
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonSnapshot {
    last_index: u64,
    last_term: Term,
    data: String,
}

/// A snapshot record starts with these bytes (a JSON record never does),
/// then the last index and term (u64, little-endian), then the snapshot's
/// own bytes (`KvStore::encode`, which carries its own version and checksum).
/// Only ever the first record in the file, written by a compaction.
const SNAPSHOT_RECORD: &[u8; 8] = b"RKVSNAP1";

fn snapshot_record(s: &Snapshot) -> Vec<u8> {
    let mut b = Vec::with_capacity(24 + s.data.len());
    b.extend_from_slice(SNAPSHOT_RECORD);
    b.extend_from_slice(&s.last_index.to_le_bytes());
    b.extend_from_slice(&s.last_term.to_le_bytes());
    b.extend_from_slice(&s.data);
    b
}

/// A binary hard state record starts with this byte; a binary entries
/// record with `ENTRIES_RECORD`. A JSON record always starts with `{`, and a
/// snapshot record with `R`, so the first byte tells every kind apart.
const HARD_STATE_RECORD: u8 = 1;
const ENTRIES_RECORD: u8 = 2;

fn hard_state_record(hs: &HardState) -> Vec<u8> {
    let mut w = Writer::default();
    w.u8(HARD_STATE_RECORD);
    w.varint(hs.term);
    match hs.voted_for {
        None => w.u8(0),
        Some(id) => {
            w.u8(1);
            w.varint(id);
        }
    }
    w.buf
}

fn entries_record(entries: &[Entry]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u8(ENTRIES_RECORD);
    wire::encode_entries(&mut w, entries);
    w.buf
}

/// Everything a compaction writes: the snapshot, the hard state, the log after it.
fn compacted_records(snapshot: &Snapshot, hs: &HardState, log: &[Entry]) -> Vec<Vec<u8>> {
    let mut records = vec![snapshot_record(snapshot), hard_state_record(hs)];
    if !log.is_empty() {
        records.push(entries_record(log));
    }
    records
}

fn bad_data(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("damaged Raft log record: {e}"))
}

/// Read a record in any format this or an older version wrote.
fn read_record(raw: &[u8]) -> io::Result<Record> {
    let done = |r: &Reader| if r.remaining() == 0 { Ok(()) } else { Err(bad_data("bytes left over")) };
    match raw.first() {
        Some(&HARD_STATE_RECORD) => {
            let mut r = Reader::new(&raw[1..]);
            let term = r.varint().map_err(bad_data)?;
            let voted_for = match r.u8().map_err(bad_data)? {
                0 => None,
                1 => Some(r.varint().map_err(bad_data)?),
                b => return Err(bad_data(format!("bad vote flag {b}"))),
            };
            done(&r)?;
            Ok(Record::HardState(HardState { term, voted_for }))
        }
        Some(&ENTRIES_RECORD) => {
            let mut r = Reader::new(&raw[1..]);
            let entries = wire::decode_entries(&mut r).map_err(bad_data)?;
            done(&r)?;
            Ok(Record::Entries(entries))
        }
        _ => serde_json::from_slice(raw).map_err(bad_data),
    }
}

fn read_snapshot_record(raw: &[u8]) -> io::Result<Snapshot> {
    if raw.len() < 24 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot record too short"));
    }
    Ok(Snapshot {
        last_index: u64::from_le_bytes(raw[8..16].try_into().unwrap()),
        last_term: u64::from_le_bytes(raw[16..24].try_into().unwrap()),
        data: raw[24..].to_vec(),
    })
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
    /// A compaction being written in the background, if any.
    compaction: Option<Compaction>,
}

/// A replacement log being written on another thread, plus every record that
/// has been appended to the current log since it started (those go on the end
/// of the new file before it's swapped in).
struct Compaction {
    writer: std::thread::JoinHandle<io::Result<u64>>,
    tail: Vec<Vec<u8>>,
}

impl FileDisk {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<FileDisk> {
        let (wal, records) = Wal::open(dir.as_ref().join("raft.wal"))?;
        let mut hs = HardState::default();
        let mut snapshot: Option<Snapshot> = None;
        let mut log: Vec<Entry> = Vec::new();
        for raw in records {
            if raw.starts_with(SNAPSHOT_RECORD) {
                snapshot = Some(read_snapshot_record(&raw)?);
                log.clear();
                continue;
            }
            match read_record(&raw)? {
                Record::HardState(h) => hs = h,
                Record::Entries(entries) => {
                    if let Some(first) = entries.first() {
                        let base = snapshot.as_ref().map_or(0, |s| s.last_index);
                        log.truncate((first.index - 1).saturating_sub(base) as usize);
                        log.extend(entries);
                    }
                }
                Record::Snapshot(s) => {
                    let data = s.data.into_bytes();
                    snapshot = Some(Snapshot { last_index: s.last_index, last_term: s.last_term, data });
                    log.clear();
                }
            }
        }
        Ok(FileDisk { wal, dirty: false, loaded: Some((hs, snapshot, log)), compaction: None })
    }

    /// Size of the log file in bytes.
    pub fn size(&self) -> u64 {
        self.wal.size()
    }

    fn write(&mut self, bytes: Vec<u8>) {
        self.wal.append(&bytes).expect("write to the Raft log failed");
        self.dirty = true;
        if let Some(c) = &mut self.compaction {
            c.tail.push(bytes);
        }
    }

    /// Whether a background compaction is still being written.
    pub fn compacting(&self) -> bool {
        self.compaction.is_some()
    }

    /// If the background compaction has finished writing, put the records that
    /// arrived since on its end and swap it in. With `wait`, block until it's
    /// done. Only called right after the current log was synced, so the new
    /// file ends up holding everything the old one did.
    fn finish_compaction(&mut self, wait: bool) {
        let Some(c) = &self.compaction else { return };
        if !wait && !c.writer.is_finished() {
            return;
        }
        let c = self.compaction.take().unwrap();
        let size = c.writer.join().expect("compaction thread panicked").expect("writing the compacted Raft log failed");
        let tmp = self.wal.temp_path();
        self.wal.replace_with(&tmp, size, &c.tail).expect("swapping in the compacted Raft log failed");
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
        // A background compaction would be overwritten by this anyway, but its
        // thread uses the same temp file: let it finish first.
        if let Some(c) = self.compaction.take() {
            let _ = c.writer.join();
        }
        let records = compacted_records(snapshot, hs, log);
        self.wal.rewrite(records).expect("rewriting the Raft log for a snapshot failed");
        self.dirty = false;
    }

    /// Write the compacted log (snapshot, hard state, the entries after the
    /// snapshot) to a new file on another thread, so the node isn't held up by
    /// a large write and fsync. Meanwhile everything still goes to the current
    /// log, which stays complete; a later `sync` swaps the new file in. If a
    /// compaction is already running, this one is skipped (the next covers it).
    fn compact(&mut self, snapshot: &Snapshot, hs: &HardState, log: &[Entry]) {
        if self.compaction.is_some() {
            return;
        }
        let (snapshot, hs, log) = (snapshot.clone(), hs.clone(), log.to_vec());
        let tmp = self.wal.temp_path();
        let writer = std::thread::spawn(move || Wal::write_file(&tmp, compacted_records(&snapshot, &hs, &log)));
        self.compaction = Some(Compaction { writer, tail: Vec::new() });
    }

    fn save_hard_state(&mut self, hs: &HardState) {
        self.write(hard_state_record(hs));
    }

    fn append_entries(&mut self, entries: &[Entry]) {
        if !entries.is_empty() {
            self.write(entries_record(entries));
        }
    }

    fn sync(&mut self) {
        if self.dirty {
            self.wal.sync().expect("fsync of the Raft log failed");
            self.dirty = false;
        }
        self.finish_compaction(false);
    }
}

impl Drop for FileDisk {
    /// Don't leave a finished compaction unused on a clean shutdown.
    fn drop(&mut self) {
        if self.compaction.is_some() && !std::thread::panicking() {
            self.sync();
            self.finish_compaction(true);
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
        Entry { index, term, payload: Payload::Cmd { client: 1, seq: index, cmd, time: 0 } }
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
            copy.crash(keep, true);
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
        let snap = Snapshot { last_index: 1, last_term: 1, data: b"{}".to_vec() };
        disk.save_snapshot(&snap, &HardState { term: 1, voted_for: None }, &[]);
        disk.crash(0, true);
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
    fn background_compaction_keeps_writes_made_while_it_runs() {
        let d = dir("bg-compact");
        let snap = Snapshot { last_index: 900, last_term: 1, data: b"{}".to_vec() };
        {
            let mut disk = FileDisk::open(&d).unwrap();
            disk.load();
            disk.append_entries(&(1..=1000).map(|i| entry(i, 1)).collect::<Vec<_>>());
            disk.sync();
            let big = disk.size();
            let tail: Vec<Entry> = (901..=1000).map(|i| entry(i, 1)).collect();
            disk.compact(&snap, &HardState { term: 1, voted_for: Some(1) }, &tail);
            assert!(disk.compacting());
            // The node carries on while the new file is written.
            disk.append_entries(&[entry(1001, 2)]);
            disk.save_hard_state(&HardState { term: 2, voted_for: Some(3) });
            disk.append_entries(&[entry(1002, 2)]);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while disk.compacting() {
                assert!(std::time::Instant::now() < deadline, "compaction never finished");
                disk.sync();
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert!(disk.size() < big, "compaction should shrink the file");
            disk.append_entries(&[entry(1003, 2)]);
            disk.sync();
        }
        let (hs, s, log) = FileDisk::open(&d).unwrap().load();
        assert_eq!(hs, HardState { term: 2, voted_for: Some(3) });
        assert_eq!(s, Some(snap));
        assert_eq!(log.first().map(|e| e.index), Some(901));
        assert_eq!(log.last(), Some(&entry(1003, 2)));
        assert_eq!(log.len(), 103);
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn crash_before_a_compaction_is_swapped_in_keeps_the_old_log() {
        let d = dir("bg-crash");
        {
            let mut disk = FileDisk::open(&d).unwrap();
            disk.load();
            disk.append_entries(&(1..=50).map(|i| entry(i, 1)).collect::<Vec<_>>());
            disk.sync();
            let snap = Snapshot { last_index: 40, last_term: 1, data: b"{}".to_vec() };
            disk.compact(&snap, &HardState::default(), &(41..=50).map(|i| entry(i, 1)).collect::<Vec<_>>());
            disk.append_entries(&[entry(51, 1)]);
            // Power cut: nothing more runs, not even Drop. (The append above was
            // never synced; the OS still has it, so it shows up on reopen.)
            std::mem::forget(disk);
        }
        std::thread::sleep(std::time::Duration::from_millis(200)); // Let the orphaned writer finish.
        let (_, s, log) = FileDisk::open(&d).unwrap().load();
        assert_eq!(s, None, "the compacted file was never swapped in");
        assert_eq!(log.len(), 51);
        std::fs::remove_dir_all(&d).ok();
    }

    /// A data directory written before snapshots went binary: its snapshot
    /// record is JSON with the map as a JSON string. It must still load, and
    /// the next compaction writes the binary format.
    #[test]
    fn old_json_snapshot_records_still_load() {
        use crate::kv::KvStore;
        use crate::raft::{Config, RaftNode};
        let d = dir("legacy");
        let mut kv = KvStore::new();
        kv.apply_once(1, 0, &Command::Put { key: "old".into(), value: "json".into() });
        let data = serde_json::to_string(&kv).unwrap();
        let old = Record::Snapshot(JsonSnapshot { last_index: 7, last_term: 2, data });
        {
            std::fs::create_dir_all(&d).unwrap();
            let (mut wal, _) = Wal::open(d.join("raft.wal")).unwrap();
            wal.append(&serde_json::to_vec(&old).unwrap()).unwrap();
            let hs = Record::HardState(HardState { term: 2, voted_for: None });
            wal.append(&serde_json::to_vec(&hs).unwrap()).unwrap();
            wal.append(&serde_json::to_vec(&Record::Entries(vec![entry(8, 2)])).unwrap()).unwrap();
            wal.sync().unwrap();
        }
        let disk = FileDisk::open(&d).unwrap();
        let node = RaftNode::new(Config::new(1, vec![1], 1), Box::new(disk));
        assert_eq!(node.snapshot_index(), 7);
        assert_eq!(node.kv().get("old").map(String::as_str), Some("json"));
        assert_eq!(node.last_index(), 8);
        drop(node);
        // Rewrite it the new way and read it back.
        let mut disk = FileDisk::open(&d).unwrap();
        let (hs, s, log) = disk.load();
        let s = s.unwrap();
        let binary = Snapshot { data: KvStore::decode(&s.data).unwrap().encode(), ..s };
        disk.save_snapshot(&binary, &hs, &log);
        drop(disk);
        let (_, s, log) = FileDisk::open(&d).unwrap().load();
        assert_eq!(s.as_ref(), Some(&binary));
        assert!(s.unwrap().data.starts_with(b"RKVS"));
        assert_eq!(log, vec![entry(8, 2)]);
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn file_disk_compaction_keeps_snapshot_and_later_entries() {
        let d = dir("compact");
        let snap = Snapshot { last_index: 100, last_term: 2, data: b"{}".to_vec() };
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
