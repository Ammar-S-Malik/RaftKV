//! Phase 8: bug fixes from the review, then new features.
//!
//! - Connections that don't number their requests get a client id that never
//!   repeats on another node or after a restart, so a plain request is never
//!   mistaken for a repeat of an old one.
//! - Check-quorum: a leader that loses touch with the majority steps down by
//!   itself and answers its waiting clients, instead of waiting for them to
//!   time out. (Pre-vote is tested in the simulator and in `raft.rs`.)

use raftkv::client::{Client, ClusterClient};
use raftkv::protocol::{Call, Request, Response};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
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

fn start(id: u64, peers: &str, dir: &Path) -> Node {
    start_with(id, peers, dir, &[])
}

fn start_with(id: u64, peers: &str, dir: &Path, extra: &[&str]) -> Node {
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

/// Send one plain (unnumbered) put on a fresh connection, retrying until the
/// node has elected itself and answers. The caller waits for the election
/// first, so the put is normally the first request on the node's first
/// connection.
fn plain_put(addr: &str, key: &str, value: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(mut c) = Client::connect_timeout(addr, Duration::from_secs(2)) {
            if let Ok(Response::Value(_)) = c.put(key, value) {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("{addr} never accepted the put");
}

fn plain_get(addr: &str, key: &str) -> Option<String> {
    let mut c = Client::connect_timeout(addr, Duration::from_secs(2)).unwrap();
    match c.get(key).unwrap() {
        Response::Value(v) => v,
        other => panic!("unexpected reply {other:?}"),
    }
}

/// Long enough for a one-node cluster to elect itself (150-300 ms).
const ELECTED: Duration = Duration::from_millis(1500);

#[test]
fn plain_requests_after_a_restart_are_not_taken_for_repeats() {
    // A one-node cluster: the first connection after each start is connection
    // number 1, and its first plain request is request number 1. Before the
    // fix both got client id (1<<62)|1, so the second put came back with the
    // first one's saved answer and never ran.
    let dir = temp_dir("anon-ids");
    let addr = format!("127.0.0.1:{}", free_port());
    let peers = format!("1={addr}");

    let node = start(1, &peers, &dir);
    std::thread::sleep(ELECTED);
    plain_put(&addr, "first", "1");
    drop(node);

    let _node = start(1, &peers, &dir);
    std::thread::sleep(ELECTED);
    plain_put(&addr, "second", "2");
    assert_eq!(plain_get(&addr, "first").as_deref(), Some("1"));
    assert_eq!(plain_get(&addr, "second").as_deref(), Some("2"), "the second put was taken for a repeat");
}

/// Wait until one of `addrs` reports being leader; return its index.
fn find_leader(addrs: &[String]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        for (i, a) in addrs.iter().enumerate() {
            if ClusterClient::status(a).is_ok_and(|s| s.role == "Leader") {
                return i;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("no leader was elected");
}

#[test]
fn leader_that_loses_the_majority_steps_down_by_itself() {
    let dir = temp_dir("check-quorum");
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let peers = addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",");
    // A long request timeout, so only stepping down can explain a quick answer.
    let extra = ["--request-timeout-ms", "60000"];
    let mut nodes: Vec<Option<Node>> = (1..=3).map(|id| Some(start_with(id, &peers, &dir, &extra))).collect();
    let l = find_leader(&addrs);
    for (i, n) in nodes.iter_mut().enumerate() {
        if i != l {
            *n = None; // Kill both followers.
        }
    }
    let mut c = Client::connect_with(&addrs[l], Duration::from_secs(1), Duration::from_secs(60)).unwrap();
    let call = Call { client: 5, seq: 0, req: Request::Put { key: "k".into(), value: "v".into() } };
    let t = Instant::now();
    let resp = c.call_numbered(&call);
    let took = t.elapsed();
    eprintln!("cut-off leader answered after {took:?}: {resp:?}");
    assert!(matches!(resp, Ok(Response::NotLeader { .. })), "got {resp:?}");
    // An election timeout is 150-300 ms; allow plenty for a slow machine.
    assert!(took < Duration::from_secs(3), "took {took:?}");
    let s = ClusterClient::status(&addrs[l]).unwrap();
    assert_ne!(s.role, "Leader");
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}
