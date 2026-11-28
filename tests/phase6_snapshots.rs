//! Phase 6: snapshots and log compaction.
//!
//! Part 1 (simulated): with nodes snapshotting every few entries, the full
//! Phase 4 fault mix (loss, partitions, crashes, restarts) must still produce
//! linearizable histories, and followers that fall far behind must catch up by
//! installing the leader's snapshot. A planted snapshot bug must be caught.
//!
//! Part 2 (real processes): a 3-node cluster that compacts every 500 entries
//! takes 20,000 writes; the log files must stay small, and a node that was down
//! for all of it must catch up quickly by snapshot and serve the right data.

use raftkv::client::ClusterClient;
use raftkv::protocol::Response;
use raftkv::sim::{run_seeds, SimConfig};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn seed_count() -> u64 {
    std::env::var("RAFTKV_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(10_000)
}

#[test]
fn snapshots_keep_every_check_passing_across_many_seeds() {
    let n = seed_count();
    let reports = run_seeds(0..n, |seed| {
        let mut c = SimConfig::random(seed);
        c.snapshot_every = 1 + seed % 50; // Every seed snapshots, most of them very often.
        c
    });
    let failures: Vec<_> = reports.iter().filter(|r| !r.passed()).collect();
    for f in failures.iter().take(10) {
        eprintln!("seed {} FAILED: {:?}", f.seed, f.violations);
    }
    let installed: u64 = reports.iter().map(|r| r.snapshots_installed).sum();
    let ops: u64 = reports.iter().map(|r| r.ops_ok + r.ops_unknown).sum();
    // A run whose history was too large for the checker says nothing either
    // way, so it must not quietly count as a pass.
    let unchecked = reports.iter().filter(|r| r.linearizable.is_none()).count();
    eprintln!(
        "{n} seeds, {} failed; {installed} snapshots installed, {ops} client operations checked, {unchecked} histories too large to check",
        failures.len()
    );
    assert!(failures.is_empty(), "{} of {n} seeds failed", failures.len());
    assert_eq!(unchecked, 0, "some histories were too large for the checker");
    assert!(installed > 1000, "followers should often need a snapshot to catch up");
}

#[test]
fn checker_catches_a_follower_ignoring_snapshot_data() {
    let reports = run_seeds(0..1000, |seed| {
        let mut c = SimConfig::random(seed);
        c.snapshot_every = 5;
        c.bugs.ignore_snapshot_data = true;
        c
    });
    let caught = reports.iter().filter(|r| !r.passed()).count();
    eprintln!("ignored-snapshot bug caught in {caught} of 1000 seeds");
    assert!(caught > 0);
}

// ----- Part 2: real processes -------------------------------------------

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn start(id: usize, peers: &str, dir: &Path) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_raftkv-server"))
            .args(["--id", &id.to_string(), "--peers", peers, "--snapshot-every", "500", "--data"])
            .arg(dir.join(format!("n{id}")))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start raftkv-server"),
    )
}

fn wal_size(dir: &Path, id: usize) -> u64 {
    std::fs::metadata(dir.join(format!("n{id}")).join("raft.wal")).map_or(0, |m| m.len())
}

#[test]
fn real_cluster_compacts_its_log_and_catches_up_by_snapshot() {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir: PathBuf = std::env::temp_dir().join(format!("raftkv-snap-{}-{nanos}", std::process::id()));
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let peers = addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",");

    // Only nodes 1 and 2 run at first: node 3 misses everything.
    let mut nodes: Vec<Option<Node>> = vec![Some(start(1, &peers, &dir)), Some(start(2, &peers, &dir)), None];

    // 20,000 writes from 16 threads, over 500 keys.
    let writers: Vec<_> = (0..16)
        .map(|w| {
            let addrs = addrs[..2].to_vec();
            thread::spawn(move || {
                let mut c = ClusterClient::new(addrs);
                for n in 0..1250 {
                    let key = format!("k{}", (w * 1250 + n) % 500);
                    assert!(matches!(c.put(&key, &format!("w{w}-{n}")), Ok(Response::Value(_))));
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }

    // Without compaction, 20,000 entries would be well over 2 MB per node.
    let (s1, s2) = (wal_size(&dir, 1), wal_size(&dir, 2));
    eprintln!("after 20,000 writes: raft.wal is {s1} bytes on node 1 and {s2} bytes on node 2");
    assert!(s1 < 400_000 && s2 < 400_000, "logs should be compacted");

    // Now start node 3. Its log is empty and the leader has thrown the early
    // entries away, so it can only catch up by installing a snapshot.
    let t0 = Instant::now();
    nodes[2] = Some(start(3, &peers, &dir));
    let target = (0..2)
        .filter_map(|i| ClusterClient::status(&addrs[i]).ok())
        .map(|s| s.commit_index)
        .max()
        .unwrap();
    loop {
        let s = ClusterClient::status(&addrs[2]).ok();
        if s.as_ref().is_some_and(|s| s.last_applied >= target) {
            eprintln!(
                "node 3 caught up to index {target} in {:?} (snapshot at {})",
                t0.elapsed(),
                s.unwrap().snapshot_index
            );
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(10), "node 3 never caught up: {s:?}");
        thread::sleep(Duration::from_millis(20));
    }

    // Take node 1 down, so reads must be served by a cluster that includes node 3.
    nodes[0] = None;
    let mut c = ClusterClient::new(addrs.clone());
    for key in ["k0", "k1", "k250", "k499"] {
        assert!(matches!(c.get(key), Ok(Response::Value(Some(_)))), "{key} missing");
    }
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}
