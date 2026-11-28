//! Run the deterministic simulator from the command line.
//!
//!     raftkv-sim                      run seeds 0..1000 and summarize
//!     raftkv-sim --seeds 10000        run seeds 0..10000
//!     raftkv-sim --start 5000 --seeds 100
//!     raftkv-sim --seed 42 --verbose  replay one seed and print what happened
//!     raftkv-sim --membership         add and remove nodes in every seed (not just half)
//!     raftkv-sim --bug-vote-twice     turn on a deliberate bug to watch it get caught
//!     raftkv-sim --bug-skip-log-check another deliberate bug: followers accept mismatched logs
//!     raftkv-sim --bug-stale-reads    another: any node answers reads from its own copy
//!     raftkv-sim --bug-ignore-snapshot another: a follower ignores the data in a snapshot
//!     raftkv-sim --bug-send-before-sync another: messages leave before the disk is synced
//!     raftkv-sim --bug-read-index-skips-quorum another: a leader answers reads without checking it still leads
//!     raftkv-sim --bug-snapshot-chunks-unchecked another: a follower takes snapshot chunks in any order
//!     raftkv-sim --bug-config-changes-overlap another: a leader starts a membership change before the last one committed
//!     raftkv-sim --bug-config-on-commit another: nodes go by the latest committed config, not the latest one in the log
//!     raftkv-sim --bug-echo-stale-read-round another: answers to an old term's heartbeat confirm new reads

use raftkv::raft::Bugs;
use raftkv::sim::{run_seeds, Sim, SimConfig};

fn usage() -> ! {
    eprintln!(
        "usage: raftkv-sim [--seeds N] [--start S] [--seed S [--verbose]] [--membership] \
         [--bug-vote-twice] [--bug-skip-log-check] [--bug-stale-reads] [--bug-ignore-snapshot] [--bug-send-before-sync] [--bug-read-index-skips-quorum] [--bug-snapshot-chunks-unchecked] [--bug-config-changes-overlap] [--bug-config-on-commit] [--bug-echo-stale-read-round]"
    );
    std::process::exit(2);
}

fn main() {
    let (mut seeds, mut start, mut one, mut verbose) = (1000u64, 0u64, None, false);
    let mut bugs = Bugs::default();
    let mut membership = false;
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut num = || it.next().and_then(|v| v.parse::<u64>().ok()).unwrap_or_else(|| usage());
        match flag.as_str() {
            "--seeds" => seeds = num(),
            "--start" => start = num(),
            "--seed" => one = Some(num()),
            "--verbose" | "-v" => verbose = true,
            "--membership" => membership = true,
            "--bug-vote-twice" => bugs.vote_twice = true,
            "--bug-skip-log-check" => bugs.skip_log_check = true,
            "--bug-stale-reads" => bugs.stale_reads = true,
            "--bug-ignore-snapshot" => bugs.ignore_snapshot_data = true,
            "--bug-send-before-sync" => bugs.send_before_sync = true,
            "--bug-read-index-skips-quorum" => bugs.read_index_skips_quorum = true,
            "--bug-snapshot-chunks-unchecked" => bugs.snapshot_chunks_unchecked = true,
            "--bug-config-changes-overlap" => bugs.config_changes_overlap = true,
            "--bug-config-on-commit" => bugs.config_on_commit = true,
            "--bug-echo-stale-read-round" => bugs.echo_stale_read_round = true,
            _ => usage(),
        }
    }
    let make = |seed| {
        let mut c = SimConfig::random(seed);
        if membership {
            c = c.with_membership_changes(true);
        }
        c.bugs = bugs.clone();
        c
    };

    if let Some(seed) = one {
        let mut cfg = make(seed);
        cfg.verbose = verbose;
        println!(
            "seed {seed}: {} nodes, {:.0}% loss, {:.0}% duplicates, delay {}-{} ticks",
            cfg.nodes,
            cfg.drop_rate * 100.0,
            cfg.duplicate_rate * 100.0,
            cfg.min_delay,
            cfg.max_delay
        );
        let r = Sim::new(cfg).run();
        println!(
            "{} leaders elected, highest term {}, final leader {:?}, {} commands accepted, \
             {} entries committed, {} messages, trace {:016x}",
            r.terms_with_leader,
            r.highest_term,
            r.final_leader,
            r.proposals,
            r.committed,
            r.messages_delivered,
            r.trace_hash
        );
        println!(
            "{} crashes ({} mid-step), {} snapshots installed; {} client operations answered, {} never answered, {} retries; linearizable: {}",
            r.crashes,
            r.mid_step_crashes,
            r.snapshots_installed,
            r.ops_ok,
            r.ops_unknown,
            r.retries,
            match r.linearizable {
                Some(true) => "yes",
                Some(false) => "NO",
                None => "unknown (history too large)",
            }
        );
        if r.passed() {
            println!("PASS");
        } else {
            for v in &r.violations {
                println!("VIOLATION: {v}");
            }
            std::process::exit(1);
        }
        return;
    }

    let t = std::time::Instant::now();
    let reports = run_seeds(start..start + seeds, make);
    let failed: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    let terms: usize = reports.iter().map(|r| r.terms_with_leader).sum();
    let committed: u64 = reports.iter().map(|r| r.committed).sum();
    let applies: u64 = reports.iter().map(|r| r.applies_checked).sum();
    let ops: u64 = reports.iter().map(|r| r.ops_ok + r.ops_unknown).sum();
    let index_reads: u64 = reports.iter().map(|r| r.index_reads).sum();
    let config_changes: u64 = reports.iter().map(|r| r.config_changes).sum();
    let unknown: u64 = reports.iter().map(|r| r.ops_unknown).sum();
    let crashes: u64 = reports.iter().map(|r| r.crashes).sum();
    let mid_step: u64 = reports.iter().map(|r| r.mid_step_crashes).sum();
    let unchecked = reports.iter().filter(|r| r.linearizable.is_none()).count();
    let snapshots: u64 = reports.iter().map(|r| r.snapshots_installed).sum();
    let snapshots_sent: u64 = reports.iter().map(|r| r.snapshots_sent).sum();
    let expired: u64 = reports.iter().map(|r| r.sessions_expired).sum();
    println!(
        "{seeds} seeds in {:.1}s: {} passed, {} failed",
        t.elapsed().as_secs_f64(),
        reports.len() - failed.len(),
        failed.len()
    );
    println!(
        "  {terms} elected terms, {committed} entries committed, {applies} applies checked, {crashes} crashes ({mid_step} mid-step), \
         {snapshots} snapshots installed ({snapshots_sent} sent), {config_changes} membership changes"
    );
    println!(
        "  {ops} client operations checked for linearizability ({unknown} never answered, {index_reads} reads by ReadIndex), {expired} client sessions expired, \
         {unchecked} histories too large to check"
    );
    if unchecked > 0 {
        let seeds: Vec<u64> = reports.iter().filter(|r| r.linearizable.is_none()).map(|r| r.seed).take(10).collect();
        println!("  WARNING: {unchecked} runs were not checked for linearizability (e.g. seeds {seeds:?})");
    }
    for r in failed.iter().take(20) {
        println!("  seed {}: {}", r.seed, r.violations.join("; "));
    }
    if !failed.is_empty() {
        println!("replay one with: raftkv-sim --seed {} --verbose", failed[0].seed);
        std::process::exit(1);
    }
}
