//! Phase 2 "done when": exactly one leader per term, across 10,000 random seeds.
//!
//! Each seed builds its own cluster (3, 5 or 7 nodes) and its own bad network
//! (up to 30% loss, duplicates, random delays, changing partitions), runs it,
//! then gives it a calm, perfect network. Two things must hold:
//!
//! - **Safety:** no term ever has two leaders (checked after every event).
//! - **Liveness:** after the calm period, every node follows one leader.
//!
//! Set `RAFTKV_SEEDS` to run a different number of seeds.

use raftkv::sim::{run_seeds, Sim, SimConfig};

fn seed_count() -> u64 {
    std::env::var("RAFTKV_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(10_000)
}

#[test]
fn one_leader_per_term_across_many_seeds() {
    let n = seed_count();
    let reports = run_seeds(0..n, SimConfig::random);
    let failures: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    for f in failures.iter().take(10) {
        eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
    }
    let terms: usize = reports.iter().map(|r| r.terms_with_leader).sum();
    let msgs: u64 = reports.iter().map(|r| r.messages_delivered).sum();
    eprintln!(
        "{n} seeds, {} failed; {terms} elected terms checked, {msgs} messages delivered",
        failures.len()
    );
    assert!(failures.is_empty(), "{} of {n} seeds failed (replay with: raftkv-sim --seed N --verbose)", failures.len());
}

#[test]
fn same_seed_replays_identically() {
    for seed in [1, 42, 9999] {
        let a = Sim::new(SimConfig::random(seed)).run();
        let b = Sim::new(SimConfig::random(seed)).run();
        assert_eq!(a, b, "seed {seed} did not replay identically");
    }
}

/// The checks must be able to fail. Break the one-vote-per-term rule on purpose
/// and confirm the simulator catches two leaders in the same term.
#[test]
fn checker_catches_double_voting_bug() {
    let reports = run_seeds(0..200, |seed| {
        let mut c = SimConfig::random(seed);
        c.bugs.vote_twice = true;
        c
    });
    let caught = reports.iter().filter(|r| r.violations.iter().any(|v| v.contains("two leaders"))).count();
    eprintln!("double-voting bug caught in {caught} of 200 seeds");
    assert!(caught > 0, "the simulator never noticed two leaders in one term");
}
