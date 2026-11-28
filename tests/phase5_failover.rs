//! Phase 5 "done when": you can kill the leader mid-benchmark and the cluster recovers.
//!
//! Starts three real `raftkv-server` processes on localhost, puts them under load
//! from many client threads, then force-kills the leader (`kill -9` style: no
//! warning, no cleanup). Checks that:
//!
//! - writes keep succeeding after the kill (a new leader takes over),
//! - the time with no write finishing is short,
//! - every write the cluster acknowledged, before or after the kill, can be
//!   read back with the right value,
//! - the killed node, once restarted, catches up to the same log position.

use raftkv::client::ClusterClient;
use raftkv::protocol::Response;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const WRITERS: usize = 16;

/// A server process, force-killed when dropped so a failed test leaves nothing behind.
struct Node(Child);

impl Node {
    fn kill_9(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn start(id: u64, peers: &str, dir: &PathBuf) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_raftkv-server"))
            .args(["--id", &id.to_string(), "--peers", peers, "--data"])
            .arg(dir.join(format!("n{id}")))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start raftkv-server"),
    )
}

/// Wait until some node reports being leader, and return its id.
fn find_leader(addrs: &[String], wait: Duration) -> u64 {
    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        for a in addrs {
            if let Ok(s) = ClusterClient::status(a) {
                if s.role == "Leader" {
                    return s.id;
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("no leader was elected");
}

#[test]
fn killing_the_leader_mid_load_and_the_cluster_recovers() {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("raftkv-failover-{}-{nanos}", std::process::id()));
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let peers = addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",");
    let mut nodes: Vec<Node> = (1..=3).map(|id| start(id, &peers, &dir)).collect();
    find_leader(&addrs, Duration::from_secs(10));

    // Writers: each writes its own keys and records what the cluster acknowledged.
    let acked: Arc<Mutex<HashMap<String, String>>> = Arc::default();
    let finished: Arc<Mutex<Vec<Instant>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let (addrs, acked, finished, stop) = (addrs.clone(), acked.clone(), finished.clone(), stop.clone());
            thread::spawn(move || {
                let mut c = ClusterClient::new(addrs);
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let (key, value) = (format!("w{w}-{}", n % 200), format!("v{n}"));
                    // A write that times out may or may not have happened; any
                    // later acknowledged write to the same key replaces it.
                    if let Ok(Response::Value(_)) = c.put(&key, &value) {
                        acked.lock().unwrap().insert(key, value);
                        finished.lock().unwrap().push(Instant::now());
                    }
                    n += 1;
                }
            })
        })
        .collect();

    thread::sleep(Duration::from_secs(2));
    let leader = find_leader(&addrs, Duration::from_secs(5));
    let before = finished.lock().unwrap().len();
    let killed_at = Instant::now();
    nodes[(leader - 1) as usize].kill_9();
    thread::sleep(Duration::from_secs(3));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.join().unwrap();
    }

    let times = finished.lock().unwrap().clone();
    let after = times.iter().filter(|&&t| t > killed_at).count();
    let first_after = times.iter().filter(|&&t| t > killed_at).min().copied();
    let recovery = first_after.map(|t| t - killed_at);
    eprintln!(
        "killed leader node {leader}: {before} writes before, {after} after; \
         first write after the kill finished {:?} later",
        recovery
    );
    assert!(before > 100, "the cluster was barely taking writes before the kill");
    assert!(after > 100, "the cluster did not recover after the leader was killed");
    assert!(recovery.unwrap() < Duration::from_secs(2), "recovery took too long: {recovery:?}");

    // Bring the old leader back; it must catch up.
    nodes[(leader - 1) as usize] = start(leader, &peers, &dir);
    let new_leader = find_leader(&addrs, Duration::from_secs(5));
    let target = ClusterClient::status(&addrs[(new_leader - 1) as usize]).unwrap().commit_index;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let back = ClusterClient::status(&addrs[(leader - 1) as usize]).ok();
        if back.as_ref().is_some_and(|s| s.commit_index >= target) {
            break;
        }
        assert!(Instant::now() < deadline, "restarted node never caught up: {back:?} vs commit {target}");
        thread::sleep(Duration::from_millis(100));
    }

    // Every acknowledged write must be readable, with the right value.
    let acked = acked.lock().unwrap();
    let mut c = ClusterClient::new(addrs.clone());
    for (key, value) in acked.iter() {
        assert_eq!(c.get(key).unwrap(), Response::Value(Some(value.clone())), "key {key}");
    }
    eprintln!("all {} acknowledged keys read back correctly; restarted node caught up", acked.len());
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}
