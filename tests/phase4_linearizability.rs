//! Phase 4 "done when": thousands of seeded runs with no violations, and any
//! failing seed replays exactly.
//!
//! Each seed runs a cluster (3, 5 or 7 nodes) with clients sending get, put and
//! delete requests while the network loses, duplicates and delays messages,
//! partitions come and go, and nodes crash and restart from disk. Every client
//! operation is recorded and the whole history must be linearizable. All the
//! earlier checks (one leader per term, same commands in the same order, and
//! agreement at the end) still run as well.
//!
//! Set `RAFTKV_SEEDS` to run a different number of seeds.

use raftkv::sim::{run_seeds, Sim, SimConfig};

fn seed_count() -> u64 {
    std::env::var("RAFTKV_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(10_000)
}

#[test]
fn linearizable_under_partitions_crashes_and_restarts() {
    let n = seed_count();
    let reports = run_seeds(0..n, SimConfig::random);
    let failures: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    for f in failures.iter().take(10) {
        eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
    }
    let ops: u64 = reports.iter().map(|r| r.ops_ok + r.ops_unknown).sum();
    let crashes: u64 = reports.iter().map(|r| r.crashes).sum();
    let unchecked = reports.iter().filter(|r| r.linearizable.is_none()).count();
    eprintln!(
        "{n} seeds, {} failed; {ops} client operations checked, {crashes} crashes, \
         {unchecked} histories too large to check",
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} of {n} seeds failed (replay with: raftkv-sim --seed N --verbose)",
        failures.len()
    );
    assert_eq!(unchecked, 0, "some histories were too large for the checker");
    assert!(ops > 0 && crashes > 0, "the simulation didn't exercise clients and crashes");
    let mid_step: u64 = reports.iter().map(|r| r.mid_step_crashes).sum();
    assert!(mid_step > 0, "no crash ever hit a node between a change and its fsync");
}

/// The simulated disk loses writes that were never synced, and crashes can hit a
/// node between changing its state and syncing it. So a node that lets a message
/// out before its disk is synced (it could vote, crash, forget the vote and vote
/// again) must be caught.
#[test]
fn checker_catches_sending_before_sync() {
    let reports = run_seeds(0..1000, |seed| {
        let mut c = SimConfig::random(seed);
        c.bugs.send_before_sync = true;
        c
    });
    let caught = reports.iter().filter(|r| !r.passed()).count();
    eprintln!("send-before-sync bug caught in {caught} of 1000 seeds");
    assert!(caught > 0, "losing unsynced writes in a crash was never noticed");
}

/// A broken store must be caught: let any node answer reads from its own copy
/// of the data (which may be out of date) instead of going through the log.
#[test]
fn checker_catches_stale_reads() {
    let reports = run_seeds(0..1000, |seed| {
        let mut c = SimConfig::random(seed);
        c.bugs.stale_reads = true;
        c
    });
    let caught: Vec<u64> = reports
        .iter()
        .filter(|r| r.linearizable == Some(false))
        .map(|r| r.seed)
        .collect();
    eprintln!("stale-reads bug caught in {} of 1000 seeds", caught.len());
    assert!(!caught.is_empty(), "the checker never noticed stale reads");
}

/// A failing seed must replay exactly: same violation, same trace, every time.
#[test]
fn failing_seed_replays_exactly() {
    let config = |seed| {
        let mut c = SimConfig::random(seed);
        c.bugs.stale_reads = true;
        c
    };
    let failing = (0..1000)
        .find(|&seed| !Sim::new(config(seed)).run().passed())
        .expect("some seed fails with the stale-reads bug");
    let first = Sim::new(config(failing)).run();
    for _ in 0..3 {
        assert_eq!(Sim::new(config(failing)).run(), first, "seed {failing} replayed differently");
    }
    eprintln!("seed {failing} fails identically every time: {:?}", first.violations);
}

#[test]
fn passing_seeds_replay_exactly() {
    for seed in [5, 500, 5000] {
        assert_eq!(Sim::new(SimConfig::random(seed)).run(), Sim::new(SimConfig::random(seed)).run());
    }
}
