//! Phase 7: hardening the real server.
//!
//! - A leader that steps down answers the clients still waiting on it right
//!   away ("not the leader") instead of leaving them hanging.
//! - A leader cut off from everyone never learns it was replaced, so a request
//!   it can't commit gets an error after `--request-timeout-ms`.
//! - Compaction now writes its new file in the background. Nodes that compact
//!   every few hundred entries and get force-killed mid-run must still lose no
//!   acknowledged write.

use raftkv::client::{Client, ClusterClient};
use raftkv::protocol::{Call, Request, Response};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// A server process, force-killed when dropped so a failed test leaves nothing behind.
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

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("raftkv-{name}-{}-{nanos}", std::process::id()))
}

fn peers_of(addrs: &[String]) -> String {
    addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",")
}

fn start(id: u64, peers: &str, dir: &Path, extra: &[&str]) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_raftkv-server"))
            .args(["--id", &id.to_string(), "--peers", peers, "--data"])
            .arg(dir.join(format!("n{id}")))
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start raftkv-server"),
    )
}

struct Cluster {
    addrs: Vec<String>,
    dir: PathBuf,
    nodes: Vec<Option<Node>>,
}

impl Cluster {
    fn start(name: &str, extra: &[&str]) -> Cluster {
        let dir = temp_dir(name);
        let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
        let peers = peers_of(&addrs);
        let nodes = (1..=3).map(|id| Some(start(id, &peers, &dir, extra))).collect();
        Cluster { addrs, dir, nodes }
    }

    /// Wait until some node reports being leader, and return its id.
    fn leader(&self) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            for a in &self.addrs {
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

    fn kill(&mut self, id: u64) {
        self.nodes[(id - 1) as usize] = None;
    }

    /// Restart node `id` with its old disk but a different view of the cluster.
    fn restart_with(&mut self, id: u64, peers: &str, extra: &[&str]) {
        self.nodes[(id - 1) as usize] = Some(start(id, peers, &self.dir, extra));
    }

    /// Send one numbered put straight to node `id` on another thread, and hand
    /// back a channel that yields the answer and how long it took.
    fn put_on(&self, id: u64) -> mpsc::Receiver<(std::io::Result<Response>, Duration)> {
        let addr = self.addrs[(id - 1) as usize].clone();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let mut c = Client::connect_with(&addr, Duration::from_secs(1), Duration::from_secs(60)).unwrap();
            let call = Call { client: 77, seq: 0, req: Request::Put { key: "k".into(), value: "v".into() } };
            let t = Instant::now();
            let resp = c.call_numbered(&call);
            let _ = tx.send((resp, t.elapsed()));
        });
        rx
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.nodes.clear();
        std::fs::remove_dir_all(&self.dir).ok();
    }
}

#[test]
fn leader_that_steps_down_answers_waiting_clients_at_once() {
    // A long request timeout, so only stepping down can explain a quick answer.
    let extra = ["--request-timeout-ms", "60000"];
    let mut cluster = Cluster::start("stepdown", &extra);
    let leader = cluster.leader();
    let followers: Vec<u64> = (1..=3).filter(|&id| id != leader).collect();

    // With both followers gone, the leader can't commit anything: the put waits.
    for &f in &followers {
        cluster.kill(f);
    }
    let answer = cluster.put_on(leader);
    thread::sleep(Duration::from_millis(500));
    assert!(answer.try_recv().is_err(), "the put can't have committed without a majority");

    // The followers come back on new ports. They can still reach the old
    // leader, but it only knows their old addresses and can't reach them, so
    // its heartbeats never arrive and they must hold an election in a newer
    // term. The old leader hears that, steps down, and must answer the waiting
    // put right away.
    let mut addrs = cluster.addrs.clone();
    for &f in &followers {
        addrs[(f - 1) as usize] = format!("127.0.0.1:{}", free_port());
    }
    let peers = peers_of(&addrs);
    for &f in &followers {
        cluster.restart_with(f, &peers, &extra);
    }
    let (resp, took) = answer.recv_timeout(Duration::from_secs(15)).expect("no answer after stepping down");
    eprintln!("waiting put answered after {took:?}: {resp:?}");
    assert!(matches!(resp, Ok(Response::NotLeader { .. })), "got {resp:?}");
    assert!(took < Duration::from_secs(10), "answered too late ({took:?}) to be from the step-down");

    // The two followers carry on as a cluster of their own majority.
    let moved: Vec<String> = followers.iter().map(|&f| addrs[(f - 1) as usize].clone()).collect();
    let mut c = ClusterClient::new(moved);
    assert!(matches!(c.put("after", "x"), Ok(Response::Value(_))));
}

#[test]
fn cut_off_leader_gives_up_after_the_request_timeout() {
    let extra = ["--request-timeout-ms", "1500"];
    let mut cluster = Cluster::start("timeout", &extra);
    let leader = cluster.leader();
    for f in (1..=3).filter(|&id| id != leader) {
        cluster.kill(f);
    }
    let (resp, took) = cluster.put_on(leader).recv_timeout(Duration::from_secs(15)).expect("no answer at all");
    eprintln!("cut-off leader answered after {took:?}: {resp:?}");
    match resp {
        Ok(Response::Error(e)) => assert!(e.contains("timed out"), "unexpected error {e}"),
        other => panic!("expected a timeout error, got {other:?}"),
    }
    assert!(took >= Duration::from_millis(1400) && took < Duration::from_secs(5), "took {took:?}");
}

#[test]
fn background_compaction_survives_kill_9_under_load() {
    let extra = ["--snapshot-every", "200"];
    let mut cluster = Cluster::start("compact-kill", &extra);
    cluster.leader();
    let peers = peers_of(&cluster.addrs);

    // Writers record every write the cluster acknowledged.
    let acked: Arc<Mutex<HashMap<String, String>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let (addrs, acked, stop) = (cluster.addrs.clone(), acked.clone(), stop.clone());
            thread::spawn(move || {
                let mut c = ClusterClient::new(addrs);
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let (key, value) = (format!("w{w}-{}", n % 300), format!("v{n}"));
                    if let Ok(Response::Value(_)) = c.put(&key, &value) {
                        acked.lock().unwrap().insert(key, value);
                    }
                    n += 1;
                }
            })
        })
        .collect();

    // Force-kill the leader, then a follower, letting each come back, while
    // every node keeps compacting every 200 entries.
    for round in 0..4 {
        thread::sleep(Duration::from_millis(800));
        let leader = cluster.leader();
        let victim = if round % 2 == 0 { leader } else { leader % 3 + 1 };
        cluster.kill(victim);
        thread::sleep(Duration::from_millis(400));
        cluster.restart_with(victim, &peers, &extra);
    }
    thread::sleep(Duration::from_millis(800));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.join().unwrap();
    }

    let acked = acked.lock().unwrap();
    let statuses: Vec<_> = cluster.addrs.iter().filter_map(|a| ClusterClient::status(a).ok()).collect();
    eprintln!("{} keys acknowledged; snapshot indexes {:?}", acked.len(), statuses.iter().map(|s| s.snapshot_index).collect::<Vec<_>>());
    assert!(acked.len() > 500, "too few writes to mean anything");
    assert!(statuses.iter().any(|s| s.snapshot_index > 0), "nobody compacted");
    let mut c = ClusterClient::new(cluster.addrs.clone());
    for (key, value) in acked.iter() {
        assert_eq!(c.get(key).unwrap(), Response::Value(Some(value.clone())), "key {key}");
    }
}
