//! Blocking clients, used by the CLI, the tests and the benchmark.
//!
//! - `Client` talks to one server and sends plain requests.
//! - `ClusterClient` talks to a Raft cluster: it finds the leader, follows
//!   "not the leader" redirects, survives nodes dying, and numbers its requests
//!   so a retry never runs twice.

use crate::protocol::{Call, Request, Response, Status};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

/// One connection to one server.
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    pub fn connect(addr: &str) -> io::Result<Client> {
        Self::connect_timeout(addr, Duration::from_secs(5))
    }

    /// Connect, giving up after `timeout`. Reads also time out after `timeout`.
    pub fn connect_timeout(addr: &str, timeout: Duration) -> io::Result<Client> {
        Self::connect_with(addr, timeout, timeout)
    }

    /// Connect with separate limits for connecting and for waiting on a reply.
    pub fn connect_with(addr: &str, connect: Duration, read: Duration) -> io::Result<Client> {
        let sock = addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("can't resolve {addr}")))?;
        let stream = TcpStream::connect_timeout(&sock, connect)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(read))?;
        let writer = stream.try_clone()?;
        Ok(Client { reader: BufReader::new(stream), writer })
    }

    /// How long to wait for each reply from now on.
    pub fn set_reply_timeout(&self, timeout: Duration) -> io::Result<()> {
        self.writer.set_read_timeout(Some(timeout.max(Duration::from_millis(1))))
    }

    /// Send one request and wait for its response.
    pub fn call(&mut self, req: &Request) -> io::Result<Response> {
        self.send_line(&serde_json::to_string(req)?)
    }

    /// Send a numbered request (see `Call`) and wait for its response.
    pub fn call_numbered(&mut self, call: &Call) -> io::Result<Response> {
        self.send_line(&serde_json::to_string(call)?)
    }

    fn send_line(&mut self, json: &str) -> io::Result<Response> {
        let mut line = String::with_capacity(json.len() + 1);
        line.push_str(json);
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        let mut resp = String::new();
        if self.reader.read_line(&mut resp)? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection"));
        }
        serde_json::from_str(&resp).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    pub fn get(&mut self, key: &str) -> io::Result<Response> {
        self.call(&Request::Get { key: key.into() })
    }

    pub fn put(&mut self, key: &str, value: &str) -> io::Result<Response> {
        self.call(&Request::Put { key: key.into(), value: value.into() })
    }

    pub fn delete(&mut self, key: &str) -> io::Result<Response> {
        self.call(&Request::Delete { key: key.into() })
    }
}

/// How long a cluster client waits for a TCP connection before trying another node.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(300);

/// How long a cluster client waits for one reply by default. A server gives up
/// on a request it can't commit after `--request-timeout-ms` (5 s by default)
/// and says so; waiting a little longer than that means the client gets that
/// answer, instead of hanging up on a request that is merely slow and sending
/// it again elsewhere.
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(6);

/// A client for a Raft cluster.
pub struct ClusterClient {
    nodes: Vec<String>,
    /// Address we currently send to (our best guess at the leader).
    target: String,
    conn: Option<Client>,
    id: u64,
    seq: u64,
    /// Give up on a request after this long.
    pub timeout: Duration,
    /// Wait this long for each reply before trying another node. Keep it above
    /// the servers' `--request-timeout-ms`.
    pub reply_timeout: Duration,
}

impl ClusterClient {
    /// `nodes` is every node's address. Nothing connects until the first request.
    pub fn new(nodes: Vec<String>) -> ClusterClient {
        assert!(!nodes.is_empty(), "a cluster needs at least one node");
        ClusterClient {
            target: nodes[0].clone(),
            nodes,
            conn: None,
            id: random_id(),
            seq: 0,
            timeout: Duration::from_secs(15),
            reply_timeout: REPLY_TIMEOUT,
        }
    }

    /// Run a get, put or delete on the cluster. Retries the same numbered
    /// request until a leader answers or `timeout` passes, so it runs at most once.
    ///
    /// Either way the next call gets the next number. (Reusing a number after a
    /// timeout would be wrong: if the timed-out request did run, the cluster
    /// would take the next request for a retry of it, answer with the old
    /// result and never run the new one.)
    pub fn call(&mut self, req: Request) -> io::Result<Response> {
        let call = Call { client: self.id, seq: self.seq, req };
        self.seq += 1;
        let deadline = Instant::now() + self.timeout;
        let mut last_err = String::from("no node answered");
        while Instant::now() < deadline {
            match self.try_once(&call, deadline) {
                Ok(Response::NotLeader { leader: Some(addr) }) if addr != self.target => {
                    self.switch_to(addr);
                }
                Ok(Response::NotLeader { .. }) => {
                    // Nobody knows who leads yet (an election is running).
                    last_err = "no leader".into();
                    self.next_node();
                    std::thread::sleep(Duration::from_millis(50));
                }
                Ok(Response::Error(e)) => {
                    // e.g. the leader changed before our entry committed: retry.
                    last_err = e;
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(resp) => return Ok(resp),
                Err(e) => {
                    // Node down, connection dropped, or no answer in time.
                    last_err = format!("{}: {e}", self.target);
                    self.next_node();
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
        Err(io::Error::new(io::ErrorKind::TimedOut, format!("request timed out ({last_err})")))
    }

    pub fn get(&mut self, key: &str) -> io::Result<Response> {
        self.call(Request::Get { key: key.into() })
    }

    pub fn put(&mut self, key: &str, value: &str) -> io::Result<Response> {
        self.call(Request::Put { key: key.into(), value: value.into() })
    }

    pub fn delete(&mut self, key: &str) -> io::Result<Response> {
        self.call(Request::Delete { key: key.into() })
    }

    /// Ask one specific node for its status.
    pub fn status(addr: &str) -> io::Result<Status> {
        let mut c = Client::connect_with(addr, CONNECT_TIMEOUT, Duration::from_secs(2))?;
        match c.call(&Request::Status)? {
            Response::Status(s) => Ok(s),
            other => Err(io::Error::new(io::ErrorKind::InvalidData, format!("unexpected reply {other:?}"))),
        }
    }

    /// The address we're currently sending to.
    pub fn target(&self) -> &str {
        &self.target
    }

    fn try_once(&mut self, call: &Call, deadline: Instant) -> io::Result<Response> {
        let wait = self.reply_timeout.min(deadline.saturating_duration_since(Instant::now()));
        if self.conn.is_none() {
            // Connecting to a live node is quick; a dead one should be skipped fast.
            self.conn = Some(Client::connect_with(&self.target, CONNECT_TIMEOUT, wait)?);
        }
        let conn = self.conn.as_mut().unwrap();
        let result = conn.set_reply_timeout(wait).and_then(|_| conn.call_numbered(call));
        if result.is_err() {
            self.conn = None;
        }
        result
    }

    fn switch_to(&mut self, addr: String) {
        if addr != self.target {
            self.target = addr;
            self.conn = None;
        }
    }

    fn next_node(&mut self) {
        let i = self.nodes.iter().position(|n| *n == self.target).map_or(0, |i| i + 1);
        let next = self.nodes[i % self.nodes.len()].clone();
        self.target = next;
        self.conn = None;
    }
}

/// A client id that is very unlikely to clash with any other client's.
///
/// It is always below 2^62: the server gives connections that don't number
/// their requests ids with bit 62 set, so the two kinds can never collide.
fn random_id() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    h.write_u32(std::process::id());
    h.finish() >> 2
}
