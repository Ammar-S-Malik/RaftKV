//! A Raft cluster node, talking to its peers and clients over TCP.
//!
//!     raftkv-server --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 --data data/n1
//!
//! To grow a running cluster, start the new node with `--join` and the
//! existing cluster plus itself in `--peers`, then add it with
//! `raftkv-cli add-node 4 127.0.0.1:7004`. It catches up first and only then
//! becomes a voting member. `raftkv-cli remove-node N` takes a node out.
//!
//! Every node listens on one port for both peers and clients (by default its own
//! address from `--peers`; override with `--listen`). A connection that starts
//! with a JSON hello line, `{"peer":N,"proto":2,...}`, is node N, and after it
//! sends only binary frames (see `raftkv::wire`); anything else is a client.
//!
//! A peer connection is only accepted from a node this one knows of (from
//! `--peers` or a membership change), and every message on it must come from
//! that node and be addressed to this one. The exception: while this node
//! isn't a member yet (it's waiting to be added) or has no leader, a node it
//! hasn't heard of is let in too, because that may be a newly added member
//! that has become leader. With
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

use raftkv::kv::{Command, ANONYMOUS_CLIENT};
use raftkv::protocol::{Call, Request, Response, Status};
use raftkv::raft::{ConfChange, Config, Envelope, Index, NodeId, RaftNode, ReadOutcome, Role, Term};
use raftkv::storage::FileDisk;
use raftkv::wire::{self, MAX_PEER_FRAME, PEER_PROTOCOL};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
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
/// Most requests one client connection may have waiting for answers.
const MAX_IN_FLIGHT: usize = 256;
/// Largest `--snapshot-chunk` allowed (well inside `MAX_PEER_FRAME`).
const MAX_SNAPSHOT_CHUNK: usize = 4 << 20;

/// The first line a peer sends on a new connection.
#[derive(Serialize, Deserialize)]
struct Hello {
    peer: NodeId,
    /// The peer protocol the sender speaks (`PEER_PROTOCOL`). Missing in
    /// hellos from older versions, which sent JSON messages instead.
    #[serde(default)]
    proto: u32,
    /// The shared cluster token, if the cluster uses one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    /// Where the sender can be reached. A node that has only just been added
    /// may not have this sender in its config yet, but it still has to answer
    /// it (a new leader, say).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    addr: Option<String>,
}

/// What this node needs to know to decide whether to trust a peer connection.
struct PeerCheck {
    id: NodeId,
    /// Every node this one knows of: those in `--peers`, plus any that
    /// membership changes have added (and nodes being added, on a leader).
    known: RwLock<BTreeSet<NodeId>>,
    /// Let in nodes not in `known` (see the top of this file).
    open: std::sync::atomic::AtomicBool,
    /// Addresses peers gave in their hello.
    heard: RwLock<BTreeMap<NodeId, String>>,
    token: Option<String>,
}

impl PeerCheck {
    /// Why a peer's hello is refused, if it is.
    fn refuse(&self, hello: &Hello) -> Option<String> {
        let open = self.open.load(std::sync::atomic::Ordering::Relaxed);
        if hello.peer == self.id || !(open || self.known.read().unwrap().contains(&hello.peer)) {
            return Some(format!("node {} is not another member of this cluster", hello.peer));
        }
        if hello.proto != PEER_PROTOCOL {
            return Some(format!(
                "node {} speaks peer protocol {}, not {PEER_PROTOCOL} (upgrade every node)",
                hello.peer, hello.proto
            ));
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
    /// Start as a node waiting to be added to an existing cluster: `--peers`
    /// lists that cluster (and this node), but this node isn't a member yet.
    join: bool,
}

fn usage(err: &str) -> ! {
    if !err.is_empty() {
        eprintln!("error: {err}");
    }
    eprintln!("usage: raftkv-server --id N --peers 1=HOST:PORT,2=HOST:PORT,... [--listen HOST:PORT] [--data DIR] [--snapshot-every N] [--snapshot-chunk BYTES] [--request-timeout-ms N] [--cluster-token TOKEN] [--no-pre-vote] [--no-check-quorum] [--read-path index|log] [--join]");
    std::process::exit(2);
}

fn parse_args() -> Args {
    let (mut id, mut peers, mut listen, mut data) = (None, BTreeMap::new(), None, None);
    let mut snapshot_every = 10_000u64;
    let mut snapshot_chunk = 1usize << 20;
    let mut request_timeout = Duration::from_secs(5);
    let (mut pre_vote, mut check_quorum, mut read_index, mut join) = (true, true, true, false);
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
            "--join" => join = true,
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
        join,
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
    // A joining node starts with the existing cluster as its config, which
    // doesn't include it: it won't stand for election, just wait for the
    // leader to add it. Once any membership change is in its log (or its
    // snapshot), that's what it goes by, whatever `--peers` says.
    let initial = args.peers.keys().copied().filter(|&n| !args.join || n != id).collect();
    let mut cfg = Config::new(id, initial, seed);
    cfg.addrs = args.peers.clone();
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

    let listen = args.listen.clone().unwrap_or_else(|| args.peers[&id].clone());
    let listener = TcpListener::bind(&listen).await?;
    log(id, format!("listening on {listen}"));
    let known = RwLock::new(args.peers.keys().copied().collect());
    let open = std::sync::atomic::AtomicBool::new(true);
    let heard = RwLock::new(BTreeMap::new());
    let check = Arc::new(PeerCheck { id, known, open, heard, token: args.cluster_token.clone() });
    tokio::spawn(accept_loop(listener, inbox, check.clone()));

    let (my_addr, token) = (args.peers[&id].clone(), args.cluster_token.clone());
    let mut peers = Peers { me: id, my_addr, token, senders: BTreeMap::new(), check, addrs: args.peers };
    peers.update(&node);
    driver(node, peers_rx, clients_rx, peers, args.request_timeout, args.read_index).await;
    Ok(())
}

/// The sender tasks, one per node we send to, kept in step with the Raft
/// node's config as members come and go.
struct Peers {
    me: NodeId,
    /// This node's address, as the others know it.
    my_addr: String,
    token: Option<String>,
    senders: BTreeMap<NodeId, (String, mpsc::Sender<Envelope>)>,
    check: Arc<PeerCheck>,
    /// Addresses from `--peers`.
    addrs: BTreeMap<NodeId, String>,
}

impl Peers {
    /// Start a sender for each new peer and stop those for peers that are
    /// gone (dropping the channel ends its task).
    fn update(&mut self, node: &RaftNode) {
        let open = !node.is_voter() || node.leader().is_none();
        self.check.open.store(open, std::sync::atomic::Ordering::Relaxed);
        let mut wanted: BTreeMap<NodeId, String> =
            node.peer_addrs().into_iter().filter(|(_, a)| !a.is_empty()).collect();
        // Answers go to the leader even if this node's config doesn't list it
        // yet (this node is catching up, or was just added).
        if let Some(l) = node.leader().filter(|&l| l != self.me && !wanted.contains_key(&l)) {
            if let Some(addr) = self.addr(node, l) {
                wanted.insert(l, addr);
            }
        }
        if wanted.len() == self.senders.len()
            && wanted.iter().all(|(p, a)| self.senders.get(p).is_some_and(|s| &s.0 == a))
        {
            return;
        }
        self.senders.retain(|p, s| wanted.get(p) == Some(&s.0));
        for (p, addr) in wanted {
            if !self.senders.contains_key(&p) {
                let (tx, rx) = mpsc::channel::<Envelope>(10_000);
                let hello = Hello {
                    peer: self.me,
                    proto: PEER_PROTOCOL,
                    token: self.token.clone(),
                    addr: Some(self.my_addr.clone()),
                };
                tokio::spawn(peer_sender(hello, addr.clone(), rx));
                self.senders.insert(p, (addr, tx));
            }
        }
        let mut known = self.check.known.write().unwrap();
        known.extend(self.senders.keys().copied());
        known.extend(node.members().keys().copied());
    }

    fn send(&self, env: Envelope) {
        if let Some((_, tx)) = self.senders.get(&env.to) {
            let _ = tx.try_send(env); // A full queue drops the message; Raft re-sends.
        }
    }

    /// The address of node `id`, for redirecting clients to it.
    fn addr(&self, node: &RaftNode, id: NodeId) -> Option<String> {
        let known = node.members().get(&id).or_else(|| self.addrs.get(&id)).filter(|a| !a.is_empty()).cloned();
        known.or_else(|| self.check.heard.read().unwrap().get(&id).cloned())
    }

    /// Where the leader is, if this node knows and it isn't this node.
    fn leader(&self, node: &RaftNode) -> Option<String> {
        node.leader().filter(|&l| l != self.me).and_then(|l| self.addr(node, l))
    }
}

/// A membership change waiting to be committed.
struct PendingChange {
    change: ConfChange,
    deadline: Instant,
    reply: oneshot::Sender<Response>,
}

impl PendingChange {
    /// Done once a committed config has (or no longer has) the node.
    fn done(&self, node: &RaftNode) -> bool {
        let Some(members) = node.committed_members() else { return false };
        match &self.change {
            ConfChange::Add { id, .. } => members.contains_key(id),
            ConfChange::Remove { id } => !members.contains_key(id),
        }
    }
}

fn describe(members: &BTreeMap<NodeId, String>) -> String {
    members.iter().map(|(id, a)| format!("{id}={a}")).collect::<Vec<_>>().join(",")
}

/// The one task that owns the Raft node.
async fn driver(
    mut node: RaftNode,
    mut peer_msgs: mpsc::Receiver<Envelope>,
    mut requests: mpsc::Receiver<ClientRequest>,
    mut peers: Peers,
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
    let mut changes: Vec<PendingChange> = Vec::new();
    let mut last_role = (node.role(), node.term());
    let mut last_members = node.members().clone();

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
            let change = match &call.req {
                Request::AddNode { id, addr } => Some(ConfChange::Add { id: *id, addr: addr.clone() }),
                Request::RemoveNode { id } => Some(ConfChange::Remove { id: *id }),
                _ => None,
            };
            if let Some(change) = change {
                match node.propose_change(change.clone()) {
                    Ok(()) => changes.push(PendingChange { change, deadline: Instant::now() + request_timeout, reply }),
                    Err(_) if node.role() != Role::Leader => {
                        let _ = reply.send(Response::NotLeader { leader: peers.leader(&node) });
                    }
                    Err(e) => {
                        let _ = reply.send(Response::Error(e));
                    }
                }
                continue;
            }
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
                        let _ = reply.send(Response::NotLeader { leader: peers.leader(&node) });
                    }
                }
                Some(cmd) => match node.propose_at(call.client, call.seq, cmd, now_ms()) {
                    Some((index, term)) => {
                        waiting.insert(index, (term, Instant::now() + request_timeout, reply));
                    }
                    None => {
                        let _ = reply.send(Response::NotLeader { leader: peers.leader(&node) });
                    }
                },
            }
        }

        // 3. fsync once for the whole batch, then let messages out.
        let messages = tokio::task::block_in_place(|| node.take_messages());
        peers.update(&node); // Members may have come or gone.
        for env in messages {
            peers.send(env);
        }

        // 4. Answer clients whose commands have now been applied.
        for applied in node.take_applied() {
            if let Some((term, _, reply)) = waiting.remove(&applied.index) {
                let resp = if term == applied.term && applied.superseded {
                    Response::Error("superseded: this client has already sent a newer request; not run".into())
                } else if term == applied.term {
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
                    ReadOutcome::NotLeader => Response::NotLeader { leader: peers.leader(&node) },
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
            let leader = peers.leader(&node);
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

        // Membership changes: answer the ones now committed, send the rest
        // to the leader if this node no longer is it, and give up on any that
        // took too long (an added node that never caught up, say).
        let mut still = Vec::new();
        for c in changes.drain(..) {
            if c.done(&node) {
                let _ = c.reply.send(Response::Value(Some(describe(node.members()))));
            } else if node.role() != Role::Leader {
                let _ = c.reply.send(Response::NotLeader { leader: peers.leader(&node) });
            } else if c.deadline <= now {
                let msg = format!("membership change {:?} not done in time; retry", c.change);
                let _ = c.reply.send(Response::Error(msg));
            } else {
                still.push(c);
            }
        }
        changes = still;
        if node.members() != &last_members {
            last_members = node.members().clone();
            log(id, format!("members are now {}", describe(&last_members)));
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
        members: node.members().clone(),
        members_committed: node.committed_members().is_some(),
        learners: node.learners().keys().copied().collect(),
    }
}

/// Keep a connection open to one peer and stream it messages. If the link is
/// down, messages are dropped (Raft re-sends what matters) and we reconnect.
async fn peer_sender(hello: Hello, addr: String, mut rx: mpsc::Receiver<Envelope>) {
    let hello = serde_json::to_string(&hello).unwrap() + "\n";
    loop {
        // Cap the connect time: a dead peer can otherwise hold this up for
        // seconds, and a restarted peer would miss heartbeats meanwhile.
        let attempt = tokio::time::timeout(Duration::from_millis(300), TcpStream::connect(&addr)).await;
        match attempt.unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into())) {
            Ok(sock) => {
                let _ = sock.set_nodelay(true);
                let mut w = BufWriter::new(sock);
                if w.write_all(hello.as_bytes()).await.is_err() {
                    continue;
                }
                let mut buf = Vec::new();
                loop {
                    let Some(env) = rx.recv().await else { return };
                    buf.clear();
                    wire::frame_envelope(&env, &mut buf);
                    while let Ok(env) = rx.try_recv() {
                        wire::frame_envelope(&env, &mut buf);
                    }
                    if w.write_all(&buf).await.is_err() || w.flush().await.is_err() {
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
/// Bit 62 (`ANONYMOUS_CLIENT`) is always set and bit 63 never is, which
/// keeps it apart from `ClusterClient` ids (always below 2^62), and tells the
/// state machine not to keep a session for it (these requests are never
/// retried, so a session would only take up room for an hour). The rest
/// mixes a per-process random number (30 bits) with the connection number
/// (32 bits), so ids differ between connections, nodes and restarts anyway.
fn anon_client_id(nonce: u64, conn: u64) -> u64 {
    ANONYMOUS_CLIENT | ((nonce & 0x3FFF_FFFF) << 32) | (conn & 0xFFFF_FFFF)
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

/// Read one peer frame (a u32 little-endian length, then that many bytes)
/// into `buf`. An error at the end of the stream or for an oversized frame.
async fn read_frame<R: AsyncBufRead + Unpin>(r: &mut R, buf: &mut Vec<u8>) -> std::io::Result<()> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_PEER_FRAME {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "peer frame too long"));
    }
    buf.resize(len, 0);
    r.read_exact(buf).await?;
    Ok(())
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
        if let Some(addr) = hello.addr.clone().filter(|a| !a.is_empty()) {
            check.heard.write().unwrap().insert(hello.peer, addr);
        }
        let mut frame = Vec::new();
        while read_frame(&mut r, &mut frame).await.is_ok() {
            let env = match wire::decode_envelope(&frame) {
                Ok(env) => env,
                Err(e) => {
                    log(check.id, format!("dropped the connection from node {}: bad message: {e}", hello.peer));
                    return;
                }
            };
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
    let Ok(slot) = client_slots.try_acquire_owned() else {
        let out = serde_json::to_string(&Response::Error("too many client connections".into())).unwrap() + "\n";
        let _ = w.write_all(out.as_bytes()).await;
        return;
    };
    // Requests are pipelined: this task keeps reading and handing them to
    // the driver, up to MAX_IN_FLIGHT at a time, while the writer below sends
    // the answers back in the order the requests came. Requests in flight
    // together are concurrent: a get sent right after a put, without waiting
    // for the put's answer, may or may not see it.
    let (order_tx, mut order_rx) = mpsc::channel::<oneshot::Receiver<Response>>(MAX_IN_FLIGHT);
    let writer = tokio::spawn(async move {
        let _slot = slot;
        let mut w = BufWriter::new(w);
        while let Some(rx) = order_rx.recv().await {
            let resp = rx.await.unwrap_or_else(|_| Response::Error("node shutting down".into()));
            let out = serde_json::to_string(&resp).unwrap() + "\n";
            if w.write_all(out.as_bytes()).await.is_err() {
                return;
            }
            // Flush once nothing more is ready, so answers that finish
            // together go out in one write.
            if order_rx.is_empty() && w.flush().await.is_err() {
                return;
            }
        }
        let _ = w.flush().await;
    });
    // Plain requests (no number) get an id made up per connection; see
    // `anon_client_id`.
    let mut anon_seq = 0u64;
    let mut line = Ok(Some(first));
    loop {
        let text = match line {
            Ok(Some(text)) => text,
            Ok(None) => break,
            Err(e) => {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Response::Error(format!("bad request: {e}")));
                let _ = order_tx.send(rx).await;
                break;
            }
        };
        let call = match serde_json::from_str::<Call>(&text) {
            Ok(call) => Some(call),
            Err(_) => serde_json::from_str::<Request>(&text).ok().map(|req| {
                anon_seq += 1;
                Call { client: anon_client, seq: anon_seq, req }
            }),
        };
        let (tx, rx) = oneshot::channel();
        if order_tx.send(rx).await.is_err() {
            return; // The writer stopped: the client went away.
        }
        match call {
            None => {
                let _ = tx.send(Response::Error("bad request".into()));
            }
            Some(call) => {
                if inbox.clients.send(ClientRequest { call, reply: tx }).await.is_err() {
                    break;
                }
            }
        }
        line = read_line(&mut r, MAX_CLIENT_LINE).await;
    }
    drop(order_tx);
    let _ = writer.await; // Send every answer still owed before closing.
}
