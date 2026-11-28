//! Phase 1 "done when": the store survives `kill -9` without losing acknowledged writes.
//!
//! Several client threads hammer the server with puts and deletes. Mid-stream the
//! server process is force-killed (`TerminateProcess` on Windows, `SIGKILL` on Unix:
//! no cleanup, no flush). It is restarted on the same data directory, and every
//! write the server acknowledged must be visible. This repeats for several rounds,
//! so recovery is also tested on top of a previously recovered log.
//!
//! Only the one operation each thread had in flight at the moment of the kill is
//! ambiguous (it may or may not have landed), so that key is dropped from the
//! expectations. Everything else must match exactly.

use raftkv::client::Client;
use raftkv::protocol::Response;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ROUNDS: usize = 5;
const WRITERS: usize = 8;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// The server process. It is force-killed when dropped, so a failing
/// assertion never leaves a stray server running.
struct Server(Child);

impl Server {
    fn kill_9(&mut self) {
        self.0.kill().expect("kill -9 the server");
        self.0.wait().unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_server(addr: &str, data: &Path) -> Server {
    Server(
        Command::new(env!("CARGO_BIN_EXE_raftkv-single"))
            .args(["--addr", addr, "--data"])
            .arg(data)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start server"),
    )
}

fn connect(addr: &str) -> Client {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match Client::connect(addr) {
            Ok(c) => return c,
            Err(e) if Instant::now() > deadline => panic!("server never came up: {e}"),
            Err(_) => thread::sleep(Duration::from_millis(20)),
        }
    }
}

fn temp_dir() -> PathBuf {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("raftkv-crash-{}-{nanos}", std::process::id()))
}

/// What we know for certain about each key: `Some(v)` = must equal v, `None` = must be absent.
type Expected = HashMap<String, Option<String>>;

#[test]
fn acknowledged_writes_survive_kill_9() {
    let data = temp_dir();
    let addr = format!("127.0.0.1:{}", free_port());
    let expected: Arc<Mutex<Expected>> = Arc::new(Mutex::new(HashMap::new()));
    let mut total_acked = 0usize;

    for round in 0..ROUNDS {
        let mut server = start_server(&addr, &data);
        let mut check = connect(&addr);

        // 1. Everything acknowledged in earlier rounds must still be there.
        for (key, want) in expected.lock().unwrap().iter() {
            let got = check.get(key).expect("get after restart");
            assert_eq!(got, Response::Value(want.clone()), "round {round}: key {key} lost or wrong");
        }

        // 2. Hammer the server, then kill -9 it while writes are in flight.
        let writers: Vec<_> = (0..WRITERS)
            .map(|t| {
                let addr = addr.clone();
                let expected = expected.clone();
                thread::spawn(move || {
                    let mut c = connect(&addr);
                    let mut acked = 0usize;
                    for n in 0.. {
                        let key = format!("r{round}-t{t}-k{}", n % 50);
                        let delete = n % 7 == 6;
                        let value = format!("v{n}");
                        let result = if delete { c.delete(&key) } else { c.put(&key, &value) };
                        let mut exp = expected.lock().unwrap();
                        match result {
                            Ok(Response::Value(_)) => {
                                exp.insert(key, if delete { None } else { Some(value) });
                                acked += 1;
                            }
                            _ => {
                                // In flight when the server died: outcome unknown.
                                exp.remove(&key);
                                return acked;
                            }
                        }
                    }
                    unreachable!()
                })
            })
            .collect();

        thread::sleep(Duration::from_millis(400 + 150 * round as u64));
        server.kill_9();
        let acked: usize = writers.into_iter().map(|w| w.join().unwrap()).sum();
        assert!(acked > 0, "round {round}: no writes were acknowledged before the kill");
        total_acked += acked;
    }

    // Final restart: verify everything from the last round too.
    let server = start_server(&addr, &data);
    let mut check = connect(&addr);
    let exp = expected.lock().unwrap();
    for (key, want) in exp.iter() {
        assert_eq!(check.get(key).unwrap(), Response::Value(want.clone()), "final: key {key} lost or wrong");
    }
    eprintln!("verified {} keys after {ROUNDS} kill -9 crashes ({total_acked} acknowledged writes)", exp.len());
    drop(server);
    std::fs::remove_dir_all(&data).ok();
}
