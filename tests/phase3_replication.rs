//! Phase 3 "done when": every node applies the same commands in the same order,
//! under message loss.
//!
//! Each seed builds a cluster (3, 5 or 7 nodes) on a bad network (up to 30% loss,
//! duplicates, delays that reorder messages, changing partitions) while commands
//! keep arriving at whoever is leader. The simulator checks, on every apply:
//!
//! - **State machine safety:** if any two nodes apply something at index N, it's
//!   the same entry (same term, same command).
//! - **No gaps, no repeats:** each node applies indexes 1, 2, 3, ... in order.
//!
//! After a calm period on a healthy network, every node must have applied the
//! leader's entire log and hold an identical key-value map.
//!
//! Set `RAFTKV_SEEDS` to run a different number of seeds.

use raftkv::sim::{run_seeds, Sim, SimConfig};

fn seed_count() -> u64 {
    std::env::var("RAFTKV_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(10_000)
}

#[test]
fn same_commands_same_order_across_many_seeds() {
    let n = seed_count();
    let reports = run_seeds(0..n, SimConfig::random);
    let failures: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    for f in failures.iter().take(10) {
        eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
    }
    let proposals: u64 = reports.iter().map(|r| r.proposals).sum();
    let committed: u64 = reports.iter().map(|r| r.committed).sum();
    let applies: u64 = reports.iter().map(|r| r.applies_checked).sum();
    eprintln!(
        "{n} seeds, {} failed; {proposals} commands accepted, {committed} entries committed, \
         {applies} applies checked",
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} of {n} seeds failed (replay with: raftkv-sim --seed N --verbose)",
        failures.len()
    );
    assert!(proposals > 0 && committed > 0, "the simulation never committed anything");
}

#[test]
fn heavy_loss_still_converges() {
    let reports = run_seeds(0..500, |seed| {
        let mut c = SimConfig::random(seed);
        c.drop_rate = 0.5;
        c.duplicate_rate = 0.2;
        c
    });
    let failed: Vec<_> = reports.iter().filter(|r| !r.passed()).map(|r| r.seed).collect();
    assert!(failed.is_empty(), "seeds failed with 50% loss: {failed:?}");
}

/// The checks must be able to fail. Let followers skip the log-matching check
/// and confirm the simulator catches nodes applying different commands.
#[test]
fn checker_catches_skipped_log_check() {
    let reports = run_seeds(0..500, |seed| {
        let mut c = SimConfig::random(seed);
        c.bugs.skip_log_check = true;
        c
    });
    let caught = reports
        .iter()
        .filter(|r| r.violations.iter().any(|v| v.contains("applied") || v.contains("different")))
        .count();
    eprintln!("skipped-log-check bug caught in {caught} of 500 seeds");
    assert!(caught > 0, "the simulator never noticed diverging logs");
}

#[test]
fn same_seed_replays_identically() {
    for seed in [3, 77, 4242] {
        assert_eq!(Sim::new(SimConfig::random(seed)).run(), Sim::new(SimConfig::random(seed)).run());
    }
}
