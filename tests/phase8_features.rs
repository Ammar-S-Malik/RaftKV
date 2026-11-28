//! Phase 8: bug fixes from the review, then new features.
//!
//! - Connections that don't number their requests get a client id that never
//!   repeats on another node or after a restart, so a plain request is never
//!   mistaken for a repeat of an old one.
//! - Check-quorum: a leader that loses touch with the majority steps down by
//!   itself and answers its waiting clients, instead of waiting for them to
//!   time out. (Pre-vote is tested in the simulator and in `raft.rs`.)
//! - ReadIndex: gets are answered by the leader after a heartbeat round,
//!   without writing to the log (`--read-path log` keeps the old way), and a
//!   leader cut off from the majority never answers a read.
//! - Snapshots are binary and travel in chunks: a node that missed everything
//!   catches up through a snapshot sent as 100+ small chunks over real TCP.
//! - Membership changes: a 3-node cluster grows to 5 and shrinks back to 3
//!   under a steady stream of writes, with the leader killed in between, and
//!   every acknowledged write is still there at the end.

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

/// Set RAFTKV_TEST_LOGS to a folder to keep each server's log there.
fn start_with(id: u64, peers: &str, dir: &Path, extra: &[&str]) -> Node {
    let stderr = match std::env::var_os("RAFTKV_TEST_LOGS") {
        Some(logs) => {
            let name = format!("{}-n{id}.log", dir.file_name().unwrap().to_string_lossy());
            let file = std::fs::OpenOptions::new().create(true).append(true).open(Path::new(&logs).join(name));
            Stdio::from(file.expect("open the log file"))
        }
        None => Stdio::null(),
    };
    Node(
        Command::new(env!("CARGO_BIN_EXE_raftkv-server"))
            .args(["--id", &id.to_string(), "--peers", peers, "--data"])
            .arg(dir.join(format!("n{id}")))
            .args(extra)
            .stdout(Stdio::null())
            .stderr(stderr)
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

fn cluster(name: &str, extra: &[&str]) -> (PathBuf, Vec<String>, Vec<Option<Node>>) {
    let dir = temp_dir(name);
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let peers = addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",");
    let nodes = (1..=3).map(|id| Some(start_with(id, &peers, &dir, extra))).collect();
    (dir, addrs, nodes)
}

/// How much the leader's log grows while 200 gets are answered.
fn log_growth_for_reads(read_path: &str) -> u64 {
    let (dir, addrs, nodes) = cluster(&format!("reads-{read_path}"), &["--read-path", read_path]);
    let l = find_leader(&addrs);
    let mut c = ClusterClient::new(addrs.clone());
    assert!(matches!(c.put("k", "v"), Ok(Response::Value(_))));
    let before = ClusterClient::status(&addrs[l]).unwrap();
    for _ in 0..200 {
        match c.get("k") {
            Ok(Response::Value(v)) => assert_eq!(v.as_deref(), Some("v")),
            other => panic!("get failed: {other:?}"),
        }
    }
    let after = ClusterClient::status(&addrs[l]).unwrap();
    assert_eq!(after.term, before.term, "leadership changed during the test");
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
    after.last_log_index - before.last_log_index
}

#[test]
fn read_index_gets_do_not_write_to_the_log() {
    assert_eq!(log_growth_for_reads("index"), 0);
    assert!(log_growth_for_reads("log") >= 200, "with --read-path log every get is a log entry");
}

#[test]
fn cut_off_leader_does_not_answer_reads() {
    // Check-quorum off, so the old leader keeps believing it leads; the reads
    // must still never be answered from its (possibly stale) map.
    let (dir, addrs, mut nodes) = cluster("read-cut-off", &["--no-check-quorum", "--request-timeout-ms", "1500"]);
    let l = find_leader(&addrs);
    let mut c = Client::connect_with(&addrs[l], Duration::from_secs(1), Duration::from_secs(10)).unwrap();
    assert!(matches!(c.put("k", "v"), Ok(Response::Value(_))));
    for (i, n) in nodes.iter_mut().enumerate() {
        if i != l {
            *n = None;
        }
    }
    let resp = c.get("k");
    assert!(matches!(resp, Ok(Response::Error(_))), "a leader with no majority answered a read: {resp:?}");
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn far_behind_node_catches_up_through_a_chunked_snapshot() {
    let dir = temp_dir("chunked-snapshot");
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let peers = addrs.iter().enumerate().map(|(i, a)| format!("{}={a}", i + 1)).collect::<Vec<_>>().join(",");
    let extra = ["--snapshot-every", "200", "--snapshot-chunk", "4096"];
    let mut nodes: Vec<Option<Node>> =
        vec![Some(start_with(1, &peers, &dir, &extra)), Some(start_with(2, &peers, &dir, &extra)), None];
    // 2,000 keys of 200 bytes: a snapshot of about 450 KB, so 100+ chunks.
    let writers: Vec<_> = (0..16)
        .map(|w| {
            let addrs = addrs[..2].to_vec();
            std::thread::spawn(move || {
                let mut c = ClusterClient::new(addrs);
                for n in 0..125 {
                    let key = format!("k{}", w * 125 + n);
                    assert!(matches!(c.put(&key, &"x".repeat(200)), Ok(Response::Value(_))));
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    let t0 = Instant::now();
    nodes[2] = Some(start_with(3, &peers, &dir, &extra));
    let target = (0..2).filter_map(|i| ClusterClient::status(&addrs[i]).ok()).map(|s| s.commit_index).max().unwrap();
    loop {
        let s = ClusterClient::status(&addrs[2]).ok();
        if let Some(s) = s.as_ref().filter(|s| s.last_applied >= target) {
            eprintln!("node 3 caught up to {target} in {:?} (snapshot at {})", t0.elapsed(), s.snapshot_index);
            assert!(s.snapshot_index > 0, "node 3 should have caught up through a snapshot");
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(20), "node 3 never caught up: {s:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    // With node 1 down, the cluster of 2 and 3 still has every key.
    nodes[0] = None;
    let mut c = ClusterClient::new(addrs.clone());
    for key in ["k0", "k999", "k1999"] {
        assert!(matches!(c.get(key), Ok(Response::Value(Some(_)))), "{key} missing");
    }
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}

/// Wait until every node in `addrs` reports `want` committed members.
fn wait_for_members(addrs: &[&String], want: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let ok = addrs
            .iter()
            .all(|a| ClusterClient::status(a).is_ok_and(|s| s.members.len() == want && s.members_committed));
        if ok {
            return;
        }
        assert!(Instant::now() < deadline, "the nodes never agreed on {want} members");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn change(admin: &mut ClusterClient, req: Request) -> String {
    match admin.call(req.clone()) {
        Ok(Response::Value(Some(members))) => members,
        other => panic!("{req:?} failed: {other:?}"),
    }
}

#[test]
fn grow_to_five_and_shrink_to_three_without_losing_writes() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    let dir = temp_dir("membership");
    let addrs: Vec<String> = (0..5).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let first3 = (0..3).map(|i| format!("{}={}", i + 1, addrs[i])).collect::<Vec<_>>().join(",");
    let mut nodes: Vec<Option<Node>> = (0..5).map(|_| None).collect();
    for (i, n) in nodes.iter_mut().enumerate().take(3) {
        *n = Some(start(i as u64 + 1, &first3, &dir));
    }
    find_leader(&addrs[..3]);

    // A writer that keeps going the whole time, remembering what was acknowledged.
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(Mutex::new(Vec::new()));
    let writer = {
        let (stop, acked, addrs) = (stop.clone(), acked.clone(), addrs.clone());
        std::thread::spawn(move || {
            let mut c = ClusterClient::new(addrs);
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let (k, v) = (format!("k{i}"), format!("v{i}"));
                if let Ok(Response::Value(_)) = c.put(&k, &v) {
                    acked.lock().unwrap().push((k, v));
                }
                i += 1;
            }
        })
    };
    // Wait (by progress, not by a fixed count: fsync speed varies a lot
    // between machines) until writes are getting through, at each stage.
    let wait_for_writes = |stage: &str| {
        let before = acked.lock().unwrap().len();
        let deadline = Instant::now() + Duration::from_secs(10);
        while acked.lock().unwrap().len() <= before {
            assert!(Instant::now() < deadline, "no write got through {stage}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    wait_for_writes("before the membership changes");

    // Grow: start nodes 4 and 5 as joiners and add them one at a time,
    // killing the leader between the two.
    for i in 3..5 {
        let peers = format!("{first3},{}={}", i + 1, addrs[i]);
        nodes[i] = Some(start_with(i as u64 + 1, &peers, &dir, &["--join"]));
    }
    let mut admin = ClusterClient::new(addrs.clone());
    let members = change(&mut admin, Request::AddNode { id: 4, addr: addrs[3].clone() });
    eprintln!("after adding 4: {members}");
    let old = find_leader(&addrs);
    nodes[old] = None;
    eprintln!("killed the leader, node {}", old + 1);
    wait_for_writes("after the leader was killed");
    let members = change(&mut admin, Request::AddNode { id: 5, addr: addrs[4].clone() });
    eprintln!("after adding 5: {members}");
    let alive: Vec<&String> = (0..5).filter(|&i| i != old).map(|i| &addrs[i]).collect();
    wait_for_members(&alive, 5);

    // Shrink: remove the dead node, then one live node that isn't the leader.
    change(&mut admin, Request::RemoveNode { id: old as u64 + 1 });
    let l = find_leader(&addrs);
    let gone = (0..5).find(|&i| i != old && i != l).unwrap();
    let members = change(&mut admin, Request::RemoveNode { id: gone as u64 + 1 });
    eprintln!("after removing {} and {}: {members}", old + 1, gone + 1);
    nodes[gone] = None;
    let rest: Vec<&String> = (0..5).filter(|&i| i != old && i != gone).map(|i| &addrs[i]).collect();
    wait_for_members(&rest, 3);
    wait_for_writes("after shrinking to three nodes");
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    // Every acknowledged write is there.
    let acked = acked.lock().unwrap();
    eprintln!("{} writes acknowledged", acked.len());
    let mut c = ClusterClient::new(rest.iter().map(|a| a.to_string()).collect());
    for (k, v) in acked.iter() {
        match c.get(k) {
            Ok(Response::Value(Some(got))) => assert_eq!(&got, v, "{k} has the wrong value"),
            other => panic!("acknowledged write {k} is missing: {other:?}"),
        }
    }
    drop(nodes);
    std::fs::remove_dir_all(&dir).ok();
}

/// A client may send many requests without waiting: they're answered in the
/// order sent, and a read sees the writes sent before it.
#[test]
fn pipelined_requests_are_answered_in_order() {
    use std::io::{BufRead, BufReader, Write};
    let dir = temp_dir("pipeline");
    let addr = format!("127.0.0.1:{}", free_port());
    let _node = start(1, &format!("1={addr}"), &dir);
    std::thread::sleep(ELECTED);
    plain_put(&addr, "warm", "up");

    let sock = std::net::TcpStream::connect(&addr).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut w = sock.try_clone().unwrap();
    // Every put of k overwrites the one before, so each answer names the
    // request just before it: answers out of order would show.
    let n = 200;
    let mut batch = String::new();
    for i in 0..n {
        batch.push_str(&serde_json::to_string(&Request::Put { key: "k".into(), value: format!("v{i}") }).unwrap());
        batch.push('\n');
    }
    batch.push_str("not json\n");
    batch.push_str(&serde_json::to_string(&Request::Get { key: "k".into() }).unwrap());
    batch.push('\n');
    w.write_all(batch.as_bytes()).unwrap();

    let mut r = BufReader::new(sock);
    let mut answer = || {
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        serde_json::from_str::<Response>(&line).unwrap()
    };
    for i in 0..n {
        let before = if i == 0 { None } else { Some(format!("v{}", i - 1)) };
        assert_eq!(answer(), Response::Value(before), "answer {i}");
    }
    assert!(matches!(answer(), Response::Error(_)), "a bad line gets an error in its place");
    assert_eq!(answer(), Response::Value(Some(format!("v{}", n - 1))));
    std::fs::remove_dir_all(&dir).ok();
}
