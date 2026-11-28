//! Phase 8: bug fixes from the review, then new features.
//!
//! - Connections that don't number their requests get a client id that never
//!   repeats on another node or after a restart, so a plain request is never
//!   mistaken for a repeat of an old one.

use raftkv::client::Client;
use raftkv::protocol::Response;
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
