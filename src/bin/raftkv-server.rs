//! A Raft cluster node, talking to its peers and clients over TCP.
//!
//!     raftkv-server --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 --data data/n1
//!
//! Every node listens on one port for both peers and clients (by default its own
//! address from `--peers`; override with `--listen`). A connection that starts
//! with `{"peer":N}` is node N; anything else is a client.
//!
//! A peer connection is only accepted from a member of the cluster, and every
//! message on it must come from that member and be addressed to this node. With
//! `--cluster-token` (or the `RAFTKV_CLUSTER_TOKEN` environment variable, which
//! keeps it out of the process list), a peer must also present the same token.
//! That stops a stray or mistaken process from joining in, not a determined
//! attacker: the token and everything else travel unencrypted.
//!
//! Inside, one task (the "driver") owns the `RaftNode` from `raft.rs`, the same
//! code that was tested in the simulator. Everything else just moves bytes:
//!
//! ```text
//!   clients ──┐                          ┌──> peer 2 (one sender task each,
//!   peer 2 ───┼──> channel ──> driver ───┤       reconnects when the link drops)
//!   peer 3 ───┘     (+ a 10 ms tick)     └──> peer 3
//! ```
//!
//! The driver handles a batch of events, fsyncs once for the whole batch, then
//! sends messages and answers clients. One fsync is shared by every request in
//! the batch (group commit, as in Phase 1).
//!
//! Nothing grows without bound: peer messages and client requests wait in two
//! bounded queues (a full queue makes the sender wait, which slows the TCP
//! connection behind it), peer messages are handled first so heartbeats never
//! queue behind a crowd of clients, there's a cap on open client connections,
//! and a request line has a maximum length.

use raftkv::kv::Command;
use raftkv::protocol::{Call, Request, Response, Status};
use raftkv::raft::{Config, Envelope, Index, NodeId, RaftNode, ReadOutcome, Role, Term};
use raftkv::storage::FileDisk;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Semaphore};

/// One tick of the Raft clock. Elections after 150-300 ms of silence,
/// heartbeats every 50 ms (see `Config::new`).
const TICK: Duration = Duration::from_millis(10);

/// Peer messages waiting for the driver.
const PEER_QUEUE: usize = 16_384;
/// Client requests waiting for the driver.
const CLIENT_QUEUE: usize = 4_096;
/// Most events the driver takes from each queue per batch.
const MAX_BATCH: usize = 4_096;
/// Most client connections open at once (peers don't count).
const MAX_CLIENTS: usize = 4_096;
/// Longest request line a client may send.
const MAX_CLIENT_LINE: usize = 1 << 20;
/// Longest line a peer may send. Snapshots travel in chunks of at most
/// `MAX_SNAPSHOT_CHUNK` bytes, which base64 makes a third bigger, so this
/// leaves room for a full chunk or a full batch of entries.
const MAX_PEER_LINE: usize = 8 << 20;
/// Largest `--snapshot-chunk` allowed.
const MAX_SNAPSHOT_CHUNK: usize = 4 << 20;

/// The first line a peer sends on a new connection.
#[derive(Serialize, Deserialize)]
struct Hello {
    peer: NodeId,
    /// The shared cluster token, if the cluster uses one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<String>,
}

/// What this node needs to know to decide whether to trust a peer connection.
struct PeerCheck {
    id: NodeId,
    members: Vec<NodeId>,
    token: Option<String>,
}

impl PeerCheck {
    /// Why a peer's hello is refused, if it is.
    fn refuse(&self, hello: &Hello) -> Option<String> {
        if hello.peer == self.id || !self.members.contains(&hello.peer) {
            return Some(format!("node {} is not another member of this cluster", hello.peer));
        }
        match (&self.token, &hello.token) {
            (None, _) => None,
            (Some(want), Some(got)) if same_secret(want.as_bytes(), got.as_bytes()) => None,
            _ => Some(format!("node {} did not present the cluster token", hello.peer)),
        }
    }
}

/// Compare two secrets in time that doesn't depend on where they first differ.
fn same_secret(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

struct Args {
    id: NodeId,
    peers: BTreeMap<NodeId, String>,
    listen: Option<String>,
    data: PathBuf,
    snapshot_every: u64,
    snapshot_chunk: usize,
    request_timeout: Duration,
    cluster_token: Option<String>,
    pre_vote: bool,
    check_quorum: bool,
    /// Answer gets with ReadIndex (true, the default) or through the log.
    read_index: bool,
}

fn usage(err: &str) -> ! {
    if !err.is_empty() {
        eprintln!("error: {err}");
    }
    eprintln!("usage: raftkv-server --id N --peers 1=HOST:PORT,2=HOST:PORT,... [--listen HOST:PORT] [--data DIR] [--snapshot-every N] [--snapshot-chunk BYTES] [--request-timeout-ms N] [--cluster-token TOKEN] [--no-pre-vote] [--no-check-quorum] [--read-path index|log]");
    std::process::exit(2);
}

fn parse_args() -> Args {
    let (mut id, mut peers, mut listen, mut data) = (None, BTreeMap::new(), None, None);
    let mut snapshot_every = 10_000u64;
    let mut snapshot_chunk = 1usize << 20;
    let mut request_timeout = Duration::from_secs(5);
    let (mut pre_vote, mut check_quorum, mut read_index) = (true, true, true);
    let mut cluster_token = std::env::var("RAFTKV_CLUSTER_TOKEN").ok().filter(|t| !t.is_empty());
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().unwrap_or_else(|| usage(&format!("{flag} needs a value")));
        match flag.as_str() {
            "--id" => id = Some(value().parse().unwrap_or_else(|_| usage("--id must be a number"))),
            "--peers" => {
                for part in value().split(',') {
                    let (n, addr) = part.split_once('=').unwrap_or_else(|| usage("--peers wants ID=HOST:PORT,..."));
                    let n: NodeId = n.trim().parse().unwrap_or_else(|_| usage("peer ids must be numbers"));
                    peers.insert(n, addr.trim().to_string());
                }
            }
            "--listen" => listen = Some(value()),
            "--data" => data = Some(PathBuf::from(value())),
            "--snapshot-every" => {
                snapshot_every = value().parse().unwrap_or_else(|_| usage("--snapshot-every must be a number"))
            }
            "--snapshot-chunk" => {
                snapshot_chunk = value().parse().unwrap_or_else(|_| usage("--snapshot-chunk must be a number"));
                if snapshot_chunk == 0 || snapshot_chunk > MAX_SNAPSHOT_CHUNK {
                    usage("--snapshot-chunk must be between 1 and 4194304 bytes");
                }
            }
            "--request-timeout-ms" => {
                let ms = value().parse().unwrap_or_else(|_| usage("--request-timeout-ms must be a number"));
                request_timeout = Duration::from_millis(ms);
            }
            "--cluster-token" => cluster_token = Some(value()),
            "--no-pre-vote" => pre_vote = false,
            "--no-check-quorum" => check_quorum = false,
            "--read-path" => {
                read_index = match value().as_str() {
                    "index" => true,
                    "log" => false,
                    _ => usage("--read-path must be index or log"),
                }
            }
            "-h" | "--help" => usage(""),
            other => usage(&format!("unknown argument {other}")),
        }
    }
    let id = id.unwrap_or_else(|| usage("--id is required"));
    if !peers.contains_key(&id) {
        usage("--peers must include this node's own id and address");
    }
    let data = data.unwrap_or_else(|| PathBuf::from(format!("data/n{id}")));
    Args {
        id,
        peers,
        listen,
        data,
        snapshot_every,
        snapshot_chunk,
        request_timeout,
        cluster_token,
        pre_vote,
        check_quorum,
        read_index,
    }
}

/// A client request on its way to the driver, with where to send the answer.
struct ClientRequest {
    call: Call,
    reply: oneshot::Sender<Response>,
}

/// The two ways into the driver.
#[derive(Clone)]
struct Inbox {
    peers: mpsc::Sender<Envelope>,
    clients: mpsc::Sender<ClientRequest>,
}

fn log(id: NodeId, msg: impl std::fmt::Display) {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    eprintln!("[{}.{:03}] node {id}: {msg}", t.as_secs() % 100_000, t.subsec_millis());
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = parse_args();
    let id = args.id;
    let disk = FileDisk::open(&args.data)?;
    let seed = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64 ^ id;
    let mut cfg = Config::new(id, args.peers.keys().copied().collect(), seed);
    cfg.snapshot_every = args.snapshot_every;
    cfg.snapshot_chunk = args.snapshot_chunk;
    cfg.pre_vote = args.pre_vote;
    cfg.check_quorum = args.check_quorum;
    let node = RaftNode::new(cfg, Box::new(disk));
    log(
        id,
        format!(
            "started: term {}, snapshot up to {}, log up to {}",
            node.term(),
            node.snapshot_index(),
            node.last_index()
        ),
    );

    let (peers_tx, peers_rx) = mpsc::channel::<Envelope>(PEER_QUEUE);
    let (clients_tx, clients_rx) = mpsc::channel::<ClientRequest>(CLIENT_QUEUE);
    let inbox = Inbox { peers: peers_tx, clients: clients_tx };

    // One sender task per peer.
    let mut outboxes = BTreeMap::new();
    for (&peer, addr) in &args.peers {
        if peer != id {
            let (tx, rx) = mpsc::channel::<Envelope>(10_000);
            outboxes.insert(peer, tx);
            tokio::spawn(peer_sender(id, args.cluster_token.clone(), addr.clone(), rx));
        }
    }

    let listen = args.listen.clone().unwrap_or_else(|| args.peers[&id].clone());
    let listener = TcpListener::bind(&listen).await?;
    log(id, format!("listening on {listen}"));
    let check =
        Arc::new(PeerCheck { id, members: args.peers.keys().copied().collect(), token: args.cluster_token.clone() });
    tokio::spawn(accept_loop(listener, inbox, check));

    driver(node, peers_rx, clients_rx, outboxes, args.peers, args.request_timeout, args.read_index).await;
    Ok(())
}

/// The one task that owns the Raft node.
async fn driver(
    mut node: RaftNode,
    mut peer_msgs: mpsc::Receiver<Envelope>,
    mut requests: mpsc::Receiver<ClientRequest>,
    outboxes: BTreeMap<NodeId, mpsc::Sender<Envelope>>,
    addrs: BTreeMap<NodeId, String>,
    request_timeout: Duration,
    read_index: bool,
) {
    let id = node.id();
    let mut ticker = tokio::time::interval(TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Client requests waiting for their log entry to be applied, with the time
    // to give up on them. Later indexes were proposed later, so the deadlines
    // are in order too.
    let mut waiting: BTreeMap<Index, (Term, Instant, oneshot::Sender<Response>)> = BTreeMap::new();
    // Gets handed to `RaftNode::read`, by the number we gave them (which only
    // goes up, so the deadlines are in order too).
    let mut reads: BTreeMap<u64, (Instant, oneshot::Sender<Response>)> = BTreeMap::new();
    let mut next_read = 0u64;
    let mut last_role = (node.role(), node.term());

    loop {
        // 1. Wait for something to happen, then grab everything else that's
        //    queued, peer messages first.
        let (mut msgs, mut reqs) = (Vec::new(), Vec::new());
        tokio::select! {
            biased;
            _ = ticker.tick() => node.tick(),
            env = peer_msgs.recv() => match env {
                Some(env) => msgs.push(env),
                None => return,
            },
            req = requests.recv() => match req {
                Some(req) => reqs.push(req),
                None => return,
            },
        }
        while msgs.len() < MAX_BATCH {
            let Ok(env) = peer_msgs.try_recv() else { break };
            msgs.push(env);
        }
        while reqs.len() < MAX_BATCH {
            let Ok(req) = requests.try_recv() else { break };
            reqs.push(req);
        }

        // 2. Feed the batch to the Raft node.
        for env in msgs {
            node.step(env);
        }
        for ClientRequest { call, reply } in reqs {
            match call.req.into_command() {
                None => {
                    let _ = reply.send(Response::Status(status(&node)));
                }
                // A get needs no log entry: the leader checks it's still the
                // leader and answers from its map (ReadIndex).
                Some(Command::Get { key }) if read_index => {
                    next_read += 1;
                    if node.read(next_read, key) {
                        reads.insert(next_read, (Instant::now() + request_timeout, reply));
                    } else {
                        let leader = node.leader().filter(|&l| l != id).and_then(|l| addrs.get(&l).cloned());
                        let _ = reply.send(Response::NotLeader { leader });
                    }
                }
                Some(cmd) => match node.propose_at(call.client, call.seq, cmd, now_ms()) {
                    Some((index, term)) => {
                        waiting.insert(index, (term, Instant::now() + request_timeout, reply));
                    }
                    None => {
                        let leader = node.leader().filter(|&l| l != id).and_then(|l| addrs.get(&l).cloned());
                        let _ = reply.send(Response::NotLeader { leader });
                    }
                },
            }
        }

        // 3. fsync once for the whole batch, then let messages out.
        let messages = tokio::task::block_in_place(|| node.take_messages());
        for env in messages {
            if let Some(tx) = outboxes.get(&env.to) {
                let _ = tx.try_send(env); // A full queue drops the message; Raft re-sends.
            }
        }

        // 4. Answer clients whose commands have now been applied.
        for applied in node.take_applied() {
            if let Some((term, _, reply)) = waiting.remove(&applied.index) {
                let resp = if term == applied.term {
                    Response::Value(applied.result)
                } else {
                    // Another leader's entry won this slot; ours was dropped.
                    Response::Error("leadership changed before the request committed; retry".into())
                };
                let _ = reply.send(resp);
            }
        }
        for done in node.take_reads() {
            if let Some((_, reply)) = reads.remove(&done.ctx) {
                let resp = match done.outcome {
                    ReadOutcome::Value(v) => Response::Value(v),
                    ReadOutcome::NotLeader => Response::NotLeader {
                        leader: node.leader().filter(|&l| l != id).and_then(|l| addrs.get(&l).cloned()),
                    },
                };
                let _ = reply.send(resp);
            }
        }
        // Requests whose entries were skipped over by an installed snapshot never
        // show up above. Tell those clients to retry: the request numbering makes
        // the retry safe, and it gets the saved answer if the command already ran.
        if node.take_snapshot_installed().is_some() {
            let done = node.last_applied();
            let skipped: Vec<Index> = waiting.range(..=done).map(|(&i, _)| i).collect();
            for i in skipped {
                if let Some((_, _, reply)) = waiting.remove(&i) {
                    let _ = reply.send(Response::Error("state replaced by a snapshot; retry".into()));
                }
            }
        }

        // 5. No longer the leader: whatever is still waiting may never be
        // applied here. Send those clients to the new leader now rather than
        // leaving them hanging. If an entry does commit later anyway, the retry
        // gets its saved answer instead of running it twice.
        if node.role() != Role::Leader && !waiting.is_empty() {
            let leader = node.leader().filter(|&l| l != id).and_then(|l| addrs.get(&l).cloned());
            for (_, (_, _, reply)) in std::mem::take(&mut waiting) {
                let _ = reply.send(Response::NotLeader { leader: leader.clone() });
            }
        }
        // A leader that has lost touch with the others never finds out that it
        // was replaced, and its entries never commit. Give up on requests that
        // have waited too long; the client retries elsewhere, safely.
        let now = Instant::now();
        while let Some(entry) = waiting.first_entry() {
            if entry.get().1 > now {
                break;
            }
            let (_, _, reply) = entry.remove();
            let _ = reply.send(Response::Error("timed out waiting for the entry to commit; retry".into()));
        }
        // A read stays waiting if this leader can't reach a majority. (The
        // node still holds it; when it finishes later there's no one to tell.)
        while let Some(entry) = reads.first_entry() {
            if entry.get().0 > now {
                break;
            }
            let (_, reply) = entry.remove();
            let _ = reply.send(Response::Error("timed out confirming leadership for the read; retry".into()));
        }

        if (node.role(), node.term()) != last_role {
            last_role = (node.role(), node.term());
            match node.role() {
                Role::Leader => log(id, format!("became LEADER of term {}", node.term())),
                Role::Candidate => log(id, format!("started an election for term {}", node.term())),
                Role::PreCandidate => log(id, format!("asking for pre-votes in term {}", node.term())),
                Role::Follower => log(id, format!("follower in term {}", node.term())),
            }
        }
    }
}

/// This node's clock in milliseconds, stamped on commands it accepts as leader.
fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

fn status(node: &RaftNode) -> Status {
    Status {
        id: node.id(),
        role: format!("{:?}", node.role()),
        term: node.term(),
        leader: node.leader(),
        commit_index: node.commit_index(),
        last_applied: node.last_applied(),
        last_log_index: node.last_index(),
        snapshot_index: node.snapshot_index(),
    }
}

/// Keep a connection open to one peer and stream it messages. If the link is
/// down, messages are dropped (Raft re-sends what matters) and we reconnect.
async fn peer_sender(me: NodeId, token: Option<String>, addr: String, mut rx: mpsc::Receiver<Envelope>) {
    loop {
        // Cap the connect time: a dead peer can otherwise hold this up for
        // seconds, and a restarted peer would miss heartbeats meanwhile.
        let attempt = tokio::time::timeout(Duration::from_millis(300), TcpStream::connect(&addr)).await;
        match attempt.unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into())) {
            Ok(sock) => {
                let _ = sock.set_nodelay(true);
                let mut w = BufWriter::new(sock);
                let hello = serde_json::to_string(&Hello { peer: me, token: token.clone() }).unwrap() + "\n";
                if w.write_all(hello.as_bytes()).await.is_err() {
                    continue;
                }
                loop {
                    let Some(env) = rx.recv().await else { return };
                    let mut buf = serde_json::to_string(&env).unwrap() + "\n";
                    while let Ok(env) = rx.try_recv() {
                        buf.push_str(&serde_json::to_string(&env).unwrap());
                        buf.push('\n');
                    }
                    if w.write_all(buf.as_bytes()).await.is_err() || w.flush().await.is_err() {
                        break; // Link dropped: reconnect.
                    }
                }
            }
            Err(_) => {
                while rx.try_recv().is_ok() {} // Can't deliver these; drop them.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn accept_loop(listener: TcpListener, inbox: Inbox, check: Arc<PeerCheck>) {
    let nonce = process_nonce();
    let mut next_conn: u64 = 0;
    let client_slots = Arc::new(Semaphore::new(MAX_CLIENTS));
    loop {
        let Ok((sock, _)) = listener.accept().await else { continue };
        let _ = sock.set_nodelay(true);
        next_conn += 1;
        let anon = anon_client_id(nonce, next_conn);
        tokio::spawn(handle_connection(sock, inbox.clone(), anon, check.clone(), client_slots.clone()));
    }
}

/// A random number picked once per server process.
fn process_nonce() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    h.write_u32(std::process::id());
    h.finish()
}

/// The client id given to a connection that doesn't number its requests.
///
/// Sessions live in the replicated map, so this id must not repeat on another
/// node or after a restart: if it did, a new connection's first request would
/// look like a repeat of an old one, get the old answer and never run. So it
/// mixes a per-process random number (30 bits) with the connection number (32
/// bits). Bit 62 is always set and bit 63 never is, which keeps it apart from
/// `ClusterClient` ids (always below 2^62).
fn anon_client_id(nonce: u64, conn: u64) -> u64 {
    (1u64 << 62) | ((nonce & 0x3FFF_FFFF) << 32) | (conn & 0xFFFF_FFFF)
}

/// Read one line of at most `max` bytes (without its line ending). `Ok(None)`
/// at the end of the stream; an error if the line is longer than `max`.
async fn read_line<R: AsyncBufRead + Unpin>(r: &mut R, max: usize) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    if (&mut *r).take(max as u64 + 1).read_until(b'\n', &mut buf).await? == 0 {
        return Ok(None);
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    } else if buf.len() > max {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "line too long"));
    }
    String::from_utf8(buf).map(Some).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

async fn handle_connection(
    sock: TcpStream,
    inbox: Inbox,
    anon_client: u64,
    check: Arc<PeerCheck>,
    client_slots: Arc<Semaphore>,
) {
    let (r, mut w) = sock.into_split();
    let mut r = BufReader::new(r);
    let Ok(Some(first)) = read_line(&mut r, MAX_CLIENT_LINE).await else { return };

    // A peer introduces itself; after that it only sends Raft messages, all
    // from itself and all to us. Anything else ends the connection.
    if let Ok(hello) = serde_json::from_str::<Hello>(&first) {
        if let Some(why) = check.refuse(&hello) {
            log(check.id, format!("refused a peer connection: {why}"));
            return;
        }
        while let Ok(Some(line)) = read_line(&mut r, MAX_PEER_LINE).await {
            let Ok(env) = serde_json::from_str::<Envelope>(&line) else { return };
            if env.from != hello.peer || env.to != check.id {
                log(
                    check.id,
                    format!(
                        "dropped the connection from node {}: it sent a message from {} to {}",
                        hello.peer, env.from, env.to
                    ),
                );
                return;
            }
            if inbox.peers.send(env).await.is_err() {
                return;
            }
        }
        return;
    }

    // A client, if there's room for one more.
    let Ok(_slot) = client_slots.try_acquire_owned() else {
        let out = serde_json::to_string(&Response::Error("too many client connections".into())).unwrap() + "\n";
        let _ = w.write_all(out.as_bytes()).await;
        return;
    };
    // Plain requests (no number) get one made up per connection, so they
    // still run at most once each, but can't be safely retried elsewhere.
    let mut anon_seq = 0u64;
    let mut line = Some(first);
    while let Some(text) = line {
        let call = match serde_json::from_str::<Call>(&text) {
            Ok(call) => Some(call),
            Err(_) => serde_json::from_str::<Request>(&text).ok().map(|req| {
                anon_seq += 1;
                Call { client: anon_client, seq: anon_seq, req }
            }),
        };
        let resp = match call {
            None => Response::Error("bad request".into()),
            Some(call) => {
                let (tx, rx) = oneshot::channel();
                if inbox.clients.send(ClientRequest { call, reply: tx }).await.is_err() {
                    return;
                }
                rx.await.unwrap_or_else(|_| Response::Error("node shutting down".into()))
            }
        };
        let out = serde_json::to_string(&resp).unwrap() + "\n";
        if w.write_all(out.as_bytes()).await.is_err() {
            return;
        }
        line = match read_line(&mut r, MAX_CLIENT_LINE).await {
            Ok(line) => line,
            Err(e) => {
                let out = serde_json::to_string(&Response::Error(format!("bad request: {e}"))).unwrap() + "\n";
                let _ = w.write_all(out.as_bytes()).await;
                return;
            }
        };
    }
}
