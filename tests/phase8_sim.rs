//! Phase 8 in the simulator: reads answered by ReadIndex (no log entry) are
//! checked for linearizability along with everything else.
//!
//! `SimConfig::random` already turns ReadIndex on for four seeds in five (the
//! main sweep in `phase4_linearizability.rs` covers it); these tests force it
//! on, with and without check-quorum, and plant a bug to prove it is caught.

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
