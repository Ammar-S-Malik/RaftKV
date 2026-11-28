//! Phase 8 in the simulator.
//!
//! - Reads answered by ReadIndex (no log entry) are checked for
//!   linearizability along with everything else. `SimConfig::random` turns
//!   ReadIndex on for four seeds in five (the main sweep in
//!   `phase4_linearizability.rs` covers it); these tests force it on, with and
//!   without check-quorum, and plant a bug to prove it is caught.
//! - Snapshots travel in chunks. `SimConfig::random` picks 16-byte, 64-byte or
//!   1 MiB chunks; here every chunk size runs with frequent snapshots, and a
//!   follower that doesn't check chunk order must be caught.
//! - Membership changes: an operator adds and removes nodes at random during
//!   the faults. `SimConfig::random` does this for half the seeds; here every
//!   seed does, and two planted bugs (overlapping changes, configs used only
//!   once committed) must be caught.

use raftkv::sim::{run_seeds, SimConfig, SimReport};

fn sweep(seeds: u64, change: impl Fn(&mut SimConfig) + Sync) -> Vec<SimReport> {
    run_seeds(0..seeds, |seed| {
        let mut c = SimConfig::random(seed);
        change(&mut c);
        c
    })
}

#[test]
fn read_index_reads_are_linearizable() {
    for check_quorum in [true, false] {
        let reports = sweep(3000, |c| {
            c.read_index = true;
            c.check_quorum = check_quorum;
        });
        let failed: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
        for f in failed.iter().take(5) {
            eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
        }
        let index_reads: u64 = reports.iter().map(|r| r.index_reads).sum();
        let proposals: u64 = reports.iter().map(|r| r.proposals).sum();
        eprintln!("check-quorum {check_quorum}: {index_reads} ReadIndex reads, {proposals} proposals");
        assert!(failed.is_empty(), "{} seeds failed with check-quorum {check_quorum}", failed.len());
        assert!(reports.iter().all(|r| r.linearizable == Some(true)));
        assert!(index_reads > 100_000, "reads didn't go through ReadIndex");
    }
}

/// A leader that answers reads without hearing from a majority first can be
/// a deposed leader that doesn't know it yet, and serve a stale value. With
/// check-quorum off such a leader lingers, and the checker must catch it.
#[test]
fn checker_catches_reads_without_a_quorum_check() {
    let reports = sweep(20_000, |c| {
        c.read_index = true;
        c.check_quorum = false;
        c.bugs.read_index_skips_quorum = true;
    });
    let caught: Vec<u64> = reports.iter().filter(|r| r.linearizable == Some(false)).map(|r| r.seed).collect();
    eprintln!(
        "read-index-skips-quorum bug caught in {} of 20000 seeds (e.g. {:?})",
        caught.len(),
        &caught[..caught.len().min(5)]
    );
    assert!(!caught.is_empty(), "stale ReadIndex reads were never noticed");
}

#[test]
fn chunked_snapshots_keep_every_check_passing() {
    for chunk in [16, 64, 1 << 20] {
        let reports = sweep(2000, |c| {
            c.snapshot_chunk = chunk;
            c.snapshot_every = 5;
        });
        let failed: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
        for f in failed.iter().take(5) {
            eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
        }
        let installed: u64 = reports.iter().map(|r| r.snapshots_installed).sum();
        eprintln!("{chunk}-byte chunks: {installed} snapshots installed");
        assert!(failed.is_empty(), "{} seeds failed with {chunk}-byte chunks", failed.len());
        assert!(installed > 1000, "too few snapshots were installed to test anything");
    }
}

#[test]
fn checker_catches_unchecked_snapshot_chunks() {
    let reports = sweep(2000, |c| {
        c.snapshot_chunk = 16;
        c.snapshot_every = 5;
        c.bugs.snapshot_chunks_unchecked = true;
    });
    let caught = reports.iter().filter(|r| !r.passed()).count();
    eprintln!("unchecked-chunks bug caught in {caught} of 2000 seeds");
    assert!(caught > 0, "a follower taking chunks in any order was never caught");
}

fn with_changes(c: &mut SimConfig) {
    *c = c.clone().with_membership_changes(true);
}

#[test]
fn membership_changes_keep_every_check_passing() {
    let reports = sweep(5000, with_changes);
    let failed: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    for f in failed.iter().take(5) {
        eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
    }
    let changes: u64 = reports.iter().map(|r| r.config_changes).sum();
    eprintln!("{changes} membership changes committed over 5000 seeds");
    assert!(failed.is_empty(), "{} seeds failed", failed.len());
    assert!(changes > 5000, "too few membership changes to test anything");
}

#[test]
fn checker_catches_overlapping_membership_changes() {
    let reports = sweep(20_000, |c| {
        with_changes(c);
        c.bugs.config_changes_overlap = true;
    });
    let caught = reports.iter().filter(|r| !r.passed()).count();
    eprintln!("overlapping-changes bug caught in {caught} of 20000 seeds");
    assert!(caught > 0, "overlapping membership changes were never caught");
}

#[test]
fn checker_catches_configs_used_only_once_committed() {
    let reports = sweep(20_000, |c| {
        with_changes(c);
        c.bugs.config_on_commit = true;
    });
    let caught = reports.iter().filter(|r| !r.passed()).count();
    eprintln!("config-on-commit bug caught in {caught} of 20000 seeds");
    assert!(caught > 0, "using only committed configs was never caught");
}
