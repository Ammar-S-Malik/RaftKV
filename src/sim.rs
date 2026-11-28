//! A deterministic simulator for a Raft cluster and its clients.
//!
//! Everything (the network, the clocks, the faults, what the clients do) is
//! driven by one random number generator seeded from a single `u64`. The same
//! seed always produces exactly the same run, message for message, so any
//! failure can be replayed.
//!
//! The simulated network can:
//! - delay messages by a random number of ticks (which also reorders them),
//! - drop messages,
//! - deliver a message twice,
//! - split the nodes into groups that can't hear each other (a partition).
//!
//! Nodes can also **crash**: everything in memory is lost, the disk survives,
//! and the node restarts from its disk some time later. A crash can land in the
//! middle of a step, after the node has changed its state but before it has
//! synced its disk and sent anything. Writes that were never synced may then be
//! lost, all of them or just the newest few, as on a real machine.
//!
//! Clients send get/put/delete requests over that network to whichever node
//! they think is the leader, and record exactly what they saw: when they asked,
//! when (and whether) they got an answer, and what it was. That history is fed
//! to the linearizability checker at the end.
//!
//! The run has two halves. During the **chaos** half all of the above happen.
//! During the **calm** half the network is healthy (no loss, no partitions,
//! 1-3 tick delays), and every node must end up with one leader and the exact
//! same applied log.
//!
//! All collections here are ordered (`BTreeMap`, `Vec`), never `HashMap`,
//! because `HashMap` iteration order changes from run to run and would break
//! determinism.

use crate::kv::Command;
use crate::linearizability::{self, Op, OpKind, Outcome};
use crate::raft::{
    Bugs, ConfChange, Config, Envelope, Index, Message, NodeId, Payload, RaftNode, ReadOutcome, Role, Term,
};
use crate::storage::MemDisk;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

pub type ClientId = u64;

/// Most states the linearizability checker may explore per key.
const CHECK_BUDGET: usize = 2_000_000;

/// Clients send nothing new during the last this-many ticks of a run.
const QUIET_TICKS: u64 = 200;

/// Settings for one simulated run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    /// Ticks of chaos (lossy, partitioned network).
    pub chaos_ticks: u64,
    /// Ticks of calm (healthy network) at the end.
    pub calm_ticks: u64,
    pub drop_rate: f64,
    pub duplicate_rate: f64,
    pub min_delay: u64,
    pub max_delay: u64,
    /// Chance per tick that the partition layout changes.
    pub partition_rate: f64,
    /// Chance per tick (during chaos) that a random node crashes.
    pub crash_rate: f64,
    /// Number of clients sending requests.
    pub clients: usize,
    /// Number of distinct keys the clients use. Fewer keys, more conflicts.
    pub keys: usize,
    /// A client re-sends a request it got no answer to after this many ticks.
    pub client_timeout: u64,
    /// A client stops retrying a request after this many ticks and moves on to
    /// its next one, as real clients do. The request's outcome stays unknown.
    pub client_give_up: u64,
    /// Client sessions expire after this many milliseconds unused (a tick is
    /// 10 ms of leader clock). Must be well above `client_give_up`.
    pub session_ttl: Option<u64>,
    /// Chance that a client pauses for a long time (longer than a session
    /// lives) after an operation.
    pub long_pause_rate: f64,
    /// Nodes snapshot and compact their logs every this many applied entries.
    pub snapshot_every: u64,
    /// Print what happens, tick by tick.
    pub verbose: bool,
    /// Nodes ask for pre-votes before elections.
    pub pre_vote: bool,
    /// Leaders that lose touch with a majority step down.
    pub check_quorum: bool,
    /// Gets are answered by ReadIndex (no log entry) instead of going
    /// through the log like writes.
    pub read_index: bool,
    /// Most snapshot bytes per InstallSnapshot message. Small values split
    /// even the simulator's small maps into many chunks.
    pub snapshot_chunk: usize,
    /// The cluster starts with nodes 1..=initial_members; the others are
    /// running but not members until a membership change adds them.
    pub initial_members: usize,
    /// Chance per tick (during chaos) that an operator asks the leader to add
    /// or remove a node.
    pub change_rate: f64,
    /// Deliberate bugs to switch on (for testing the checks).
    pub bugs: Bugs,
}

impl SimConfig {
    /// A configuration whose shape (cluster size, loss rate, latency, ...) is
    /// itself chosen by the seed, so many seeds cover many kinds of network.
    pub fn random(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0x5EED_CAFE);
        let min_delay = rng.gen_range(1..=3);
        SimConfig {
            seed,
            nodes: [3, 5, 7][rng.gen_range(0..3)],
            chaos_ticks: 1500,
            calm_ticks: 500,
            drop_rate: rng.gen_range(0.0..0.3),
            duplicate_rate: rng.gen_range(0.0..0.1),
            min_delay,
            max_delay: min_delay + rng.gen_range(0..=8),
            partition_rate: rng.gen_range(0.0..0.02),
            crash_rate: rng.gen_range(0.0..0.005),
            clients: rng.gen_range(1..=6),
            keys: rng.gen_range(1..=4),
            client_timeout: 100,
            // Small thresholds, so snapshots (and sending them) happen constantly.
            snapshot_every: [u64::MAX, 5, 20, 100][rng.gen_range(0..4)],
            verbose: false,
            bugs: Bugs::default(),
            client_give_up: 1000,
            session_ttl: [None, Some(15_000)][rng.gen_range(0..2)],
            long_pause_rate: rng.gen_range(0.0..0.03),
            // Mostly on (the default), sometimes off, so both paths stay tested.
            // Taken from the seed directly so the draws above don't change.
            pre_vote: !seed.is_multiple_of(4),
            check_quorum: !seed.is_multiple_of(3),
            read_index: !seed.is_multiple_of(5),
            snapshot_chunk: [16, 64, 1 << 20][(seed / 7 % 3) as usize],
            initial_members: 0,
            change_rate: 0.0,
        }
        .with_membership_changes(matches!(seed % 4, 1 | 2))
    }

    /// Start with about two thirds of the nodes as members and add and remove
    /// nodes during the chaos half (or, with `false`, all members, no changes).
    pub fn with_membership_changes(mut self, on: bool) -> Self {
        self.initial_members = if on { self.nodes - self.nodes / 3 } else { self.nodes };
        self.change_rate = if on { 0.004 } else { 0.0 };
        self
    }
}

/// What happened during a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimReport {
    pub seed: u64,
    /// Broken rules. Empty means the run passed.
    pub violations: Vec<String>,
    /// How many different terms had a leader.
    pub terms_with_leader: usize,
    pub highest_term: Term,
    /// The leader everyone agreed on at the end, if any.
    pub final_leader: Option<NodeId>,
    /// Commands accepted by a leader.
    pub proposals: u64,
    /// Log entries committed by the end (including leaders' no-ops).
    pub committed: Index,
    /// Applies checked against the cluster-wide record, summed over all nodes.
    pub applies_checked: u64,
    /// Client operations that got an answer.
    pub ops_ok: u64,
    /// Gets answered by ReadIndex, without a log entry.
    pub index_reads: u64,
    /// Membership changes (config entries) committed.
    pub config_changes: u64,
    /// Client operations that timed out (outcome unknown).
    pub ops_unknown: u64,
    /// Times a client re-sent a request after a timeout or a redirect.
    pub retries: u64,
    /// Node crashes (including the mid-step ones).
    pub crashes: u64,
    /// Crashes that hit a node after it changed state but before it synced.
    pub mid_step_crashes: u64,
    /// Snapshots a leader sent to a follower that was too far behind for entries.
    pub snapshots_installed: u64,
    /// Snapshot transfers leaders started (each one sends the whole map, in chunks).
    pub snapshots_sent: u64,
    /// Client sessions that expired (on the most advanced node).
    pub sessions_expired: u64,
    /// `Some(true)` linearizable, `Some(false)` not, `None` checker out of budget.
    pub linearizable: Option<bool>,
    pub messages_delivered: u64,
    /// A fingerprint of every delivery, used to prove two runs were identical.
    pub trace_hash: u64,
}

impl SimReport {
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }

    /// The report for a run cut short by a panic.
    fn panicked(seed: u64, violation: String) -> SimReport {
        SimReport {
            seed,
            violations: vec![violation],
            terms_with_leader: 0,
            highest_term: 0,
            final_leader: None,
            proposals: 0,
            committed: 0,
            applies_checked: 0,
            ops_ok: 0,
            index_reads: 0,
            config_changes: 0,
            ops_unknown: 0,
            retries: 0,
            crashes: 0,
            mid_step_crashes: 0,
            snapshots_installed: 0,
            snapshots_sent: 0,
            sessions_expired: 0,
            linearizable: None,
            messages_delivered: 0,
            trace_hash: 0,
        }
    }
}

/// Anything travelling over the simulated network.
#[derive(Clone, Debug)]
enum NetMsg {
    Raft(Envelope),
    Request { client: ClientId, req: u64, node: NodeId, cmd: Command },
    Response { client: ClientId, req: u64, from: NodeId, reply: Reply },
}

#[derive(Clone, Debug)]
enum Reply {
    /// Done; carries what the map returned.
    Done(Option<String>),
    /// "I'm not the leader; try this one."
    NotLeader(Option<NodeId>),
}

#[derive(Clone, Debug)]
enum ClientState {
    Idle {
        until: u64,
    },
    /// `since`: when the operation started (for giving up on it).
    Waiting {
        req: u64,
        op: usize,
        deadline: u64,
        since: u64,
    },
}

#[derive(Clone, Debug)]
struct Client {
    id: ClientId,
    /// The node this client thinks is the leader.
    target: NodeId,
    next_req: u64,
    /// The command being worked on, kept so it can be re-sent.
    cmd: Option<Command>,
    /// Whether the current command has been sent at least once.
    sent_once: bool,
    state: ClientState,
}

pub struct Sim {
    cfg: SimConfig,
    rng: ChaCha8Rng,
    now: u64,
    nodes: Vec<RaftNode>,
    /// Each node's config and disk, to restart it after a crash.
    configs: Vec<Config>,
    disks: Vec<MemDisk>,
    /// Whether each node is running. A crashed node's `RaftNode` is stale and ignored.
    up: Vec<bool>,
    /// When each crashed node comes back.
    restart_at: Vec<u64>,
    crashes: u64,
    mid_step_crashes: u64,
    snapshots_installed: u64,
    snapshots_sent: u64,
    /// Messages in flight, keyed by (delivery time, sequence number).
    in_flight: BTreeMap<(u64, u64), NetMsg>,
    next_seq: u64,
    /// Partition group of each node. Nodes only hear nodes in the same group.
    /// Clients can always reach every node.
    group: Vec<u8>,
    /// The leader seen in each term. Election safety says there can only be one.
    leaders: BTreeMap<Term, NodeId>,
    /// What was applied at each log index, by whichever node applied it first.
    /// State machine safety says every node must apply exactly the same thing.
    applied_log: BTreeMap<Index, (Term, Payload, NodeId)>,
    /// Last index each node applied, to check nothing is skipped or repeated.
    node_applied: Vec<Index>,
    /// Per node: client requests proposed at a log index, waiting to be applied.
    pending: Vec<BTreeMap<Index, (Term, ClientId, u64)>>,
    /// Per node: ReadIndex reads handed to it, by the ctx it was given.
    pending_reads: Vec<BTreeMap<u64, (ClientId, u64)>>,
    next_read: u64,
    index_reads: u64,
    config_changes: u64,
    clients: Vec<Client>,
    /// Every client operation, in the order they were started.
    history: Vec<Op>,
    /// Times a client re-sent a request (after a timeout or a redirect).
    retries: u64,
    /// Logical clock for the history: ticks once per client send or receive.
    events: u64,
    violations: Vec<String>,
    proposals: u64,
    applies_checked: u64,
    delivered: u64,
    trace_hash: u64,
    last_role: Vec<(Role, Term)>,
}

impl Sim {
    pub fn new(cfg: SimConfig) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let ids: Vec<NodeId> = (1..=cfg.nodes as NodeId).collect();
        let members: Vec<NodeId> = (1..=cfg.initial_members.clamp(1, cfg.nodes) as NodeId).collect();
        let configs: Vec<Config> = ids
            .iter()
            .map(|&id| {
                let mut c = Config::new(id, members.clone(), rng.gen());
                c.bugs = cfg.bugs.clone();
                c.snapshot_every = cfg.snapshot_every;
                c.session_ttl = cfg.session_ttl;
                c.pre_vote = cfg.pre_vote;
                c.check_quorum = cfg.check_quorum;
                c.snapshot_chunk = cfg.snapshot_chunk;
                c
            })
            .collect();
        let disks: Vec<MemDisk> = ids.iter().map(|_| MemDisk::new()).collect();
        let nodes = configs.iter().zip(&disks).map(|(c, d)| RaftNode::new(c.clone(), Box::new(d.clone()))).collect();
        let clients = (0..cfg.clients as ClientId)
            .map(|id| Client {
                id,
                target: rng.gen_range(1..=cfg.nodes as NodeId),
                next_req: 0,
                cmd: None,
                sent_once: false,
                state: ClientState::Idle { until: rng.gen_range(0..50) },
            })
            .collect();
        Sim {
            group: vec![0; cfg.nodes],
            last_role: vec![(Role::Follower, 0); cfg.nodes],
            node_applied: vec![0; cfg.nodes],
            pending: vec![BTreeMap::new(); cfg.nodes],
            pending_reads: vec![BTreeMap::new(); cfg.nodes],
            next_read: 0,
            index_reads: 0,
            config_changes: 0,
            up: vec![true; cfg.nodes],
            restart_at: vec![u64::MAX; cfg.nodes],
            configs,
            disks,
            crashes: 0,
            mid_step_crashes: 0,
            snapshots_installed: 0,
            snapshots_sent: 0,
            cfg,
            rng,
            now: 0,
            nodes,
            in_flight: BTreeMap::new(),
            next_seq: 0,
            leaders: BTreeMap::new(),
            applied_log: BTreeMap::new(),
            clients,
            history: Vec::new(),
            retries: 0,
            events: 0,
            violations: Vec::new(),
            proposals: 0,
            applies_checked: 0,
            delivered: 0,
            trace_hash: 0xcbf2_9ce4_8422_2325,
        }
    }

    /// Run to the end and report.
    pub fn run(mut self) -> SimReport {
        let total = self.cfg.chaos_ticks + self.cfg.calm_ticks;
        while self.now < total {
            self.step_tick();
            if !self.violations.is_empty() {
                break; // Stop at the first broken rule; the seed replays it.
            }
        }
        let final_leader = self.check_converged();
        let linearizable = self.check_history();
        let answered = self.history.iter().filter(|op| op.ret.is_some()).count() as u64;
        SimReport {
            seed: self.cfg.seed,
            terms_with_leader: self.leaders.len(),
            highest_term: self.nodes.iter().map(|n| n.term()).max().unwrap_or(0),
            final_leader,
            proposals: self.proposals,
            committed: self.nodes.iter().map(|n| n.commit_index()).max().unwrap_or(0),
            applies_checked: self.applies_checked,
            ops_ok: answered,
            index_reads: self.index_reads,
            config_changes: self.config_changes,
            ops_unknown: self.history.len() as u64 - answered,
            retries: self.retries,
            crashes: self.crashes,
            mid_step_crashes: self.mid_step_crashes,
            snapshots_installed: self.snapshots_installed,
            snapshots_sent: self.snapshots_sent,
            sessions_expired: self.nodes.iter().map(|n| n.kv().expired_sessions()).max().unwrap_or(0),
            linearizable,
            messages_delivered: self.delivered,
            trace_hash: self.trace_hash,
            violations: self.violations,
        }
    }

    fn calm(&self) -> bool {
        self.now >= self.cfg.chaos_ticks
    }

    fn step_tick(&mut self) {
        // 1. Maybe rearrange the partition (chaos only); heal everything in calm.
        if self.calm() {
            if self.group.iter().any(|&g| g != 0) {
                self.group.iter_mut().for_each(|g| *g = 0);
                self.log(|| "network healed".to_string());
            }
        } else if self.rng.gen_bool(self.cfg.partition_rate) {
            let groups = self.rng.gen_range(1..=3u8);
            for g in self.group.iter_mut() {
                *g = self.rng.gen_range(0..groups);
            }
            let layout = format!("{:?}", self.group);
            self.log(|| format!("partition changed: groups {layout}"));
        }

        // 2. Maybe crash a node (chaos only). Restart crashed nodes when due,
        //    and all of them once the calm half begins.
        if !self.calm() && self.rng.gen_bool(self.cfg.crash_rate) {
            let i = self.rng.gen_range(0..self.nodes.len());
            if self.up[i] {
                self.crash(i);
            }
        }
        for i in 0..self.nodes.len() {
            if !self.up[i] && (self.now >= self.restart_at[i] || self.calm()) {
                self.restart(i);
            }
        }

        // 2b. Maybe ask the leader for a membership change (chaos only).
        if !self.calm() && self.cfg.change_rate > 0.0 && self.rng.gen_bool(self.cfg.change_rate) {
            self.change_membership();
        }

        // 3. Clients start new requests and retry old ones.
        for c in 0..self.clients.len() {
            self.client_tick(c);
        }

        // 4. Deliver every message that is due.
        while let Some(entry) = self.in_flight.first_entry() {
            if entry.key().0 > self.now {
                break;
            }
            let msg = entry.remove();
            self.deliver(msg);
        }

        // 5. Every running node's clock moves forward one tick.
        for i in 0..self.nodes.len() {
            if !self.up[i] {
                continue;
            }
            self.nodes[i].tick();
            if self.maybe_crash_mid_step(i) {
                continue;
            }
            self.collect(i);
        }
        self.observe();
        self.now += 1;
    }

    fn deliver(&mut self, msg: NetMsg) {
        self.fingerprint(&msg);
        match msg {
            NetMsg::Raft(env) => {
                let (from, to) = ((env.from - 1) as usize, (env.to - 1) as usize);
                if self.group[from] != self.group[to] || !self.up[to] {
                    return; // Cut off by the partition, or the node is down.
                }
                self.delivered += 1;
                self.nodes[to].step(env);
                if self.maybe_crash_mid_step(to) {
                    return;
                }
                self.collect(to);
                self.observe();
            }
            NetMsg::Request { client, req, node, cmd } => {
                if !self.up[(node - 1) as usize] {
                    return;
                }
                self.delivered += 1;
                self.handle_request((node - 1) as usize, client, req, cmd);
            }
            NetMsg::Response { client, req, from, reply } => {
                self.delivered += 1;
                self.handle_response(client as usize, req, from, reply);
            }
        }
    }

    // ----- Crashes ----------------------------------------------------------

    /// The node loses everything in memory (including which clients it owed an
    /// answer). Its disk survives.
    fn crash(&mut self, i: usize) {
        // Some prefix of the writes that were never synced reaches the disk;
        // the rest is lost.
        let unsynced = self.disks[i].unsynced();
        let keep = if unsynced == 0 { 0 } else { self.rng.gen_range(0..=unsynced) };
        let compactions_finished = unsynced == 0 || self.rng.gen_bool(0.5);
        self.disks[i].crash(keep, compactions_finished);
        self.up[i] = false;
        self.crashes += 1;
        self.pending[i].clear();
        self.pending_reads[i].clear();
        self.restart_at[i] = self.now + self.rng.gen_range(10..=400);
        let (id, back) = (self.nodes[i].id(), self.restart_at[i]);
        self.log(|| format!("node {id} CRASHED (back at t={back})"));
    }

    /// Maybe crash node `i` right after it handled something, before its disk
    /// is synced and before anything it wants to send leaves (chaos only).
    /// Returns whether it crashed.
    fn maybe_crash_mid_step(&mut self, i: usize) -> bool {
        if self.calm() || self.cfg.crash_rate == 0.0 || !self.rng.gen_bool(self.cfg.crash_rate / 4.0) {
            return false;
        }
        self.mid_step_crashes += 1;
        let (id, unsynced) = (self.nodes[i].id(), self.disks[i].unsynced());
        self.log(|| format!("node {id} crashing mid-step with {unsynced} unsynced writes"));
        // What it applied in memory still has to agree with everyone else, even
        // though it dies before telling anyone. (It may also have saved a
        // snapshot of those entries, which is durable at once.)
        self.record_applied(i, false);
        self.crash(i);
        true
    }

    /// Start the node again from what's on its disk. It rebuilds its key-value
    /// map by re-applying entries as it learns they're committed.
    fn restart(&mut self, i: usize) {
        self.configs[i].seed = self.rng.gen();
        self.nodes[i] = RaftNode::new(self.configs[i].clone(), Box::new(self.disks[i].clone()));
        self.up[i] = true;
        self.restart_at[i] = u64::MAX;
        // It restarts from its snapshot (if any): applying resumes right after it.
        self.node_applied[i] = self.nodes[i].last_applied();
        self.last_role[i] = (self.nodes[i].role(), self.nodes[i].term());
        let (id, term) = (self.nodes[i].id(), self.nodes[i].term());
        self.log(|| format!("node {id} restarted from disk (term {term})"));
    }

    /// An operator asks a node that thinks it leads to add a node that isn't
    /// a member, or remove one that is. The leader may refuse (another change
    /// is in progress); then nothing happens.
    fn change_membership(&mut self) {
        let leaders: Vec<usize> =
            (0..self.nodes.len()).filter(|&i| self.up[i] && self.nodes[i].role() == Role::Leader).collect();
        if leaders.is_empty() {
            return;
        }
        let i = leaders[self.rng.gen_range(0..leaders.len())];
        let members: Vec<NodeId> = self.nodes[i].members().keys().copied().collect();
        let others: Vec<NodeId> = (1..=self.nodes.len() as NodeId).filter(|n| !members.contains(n)).collect();
        let add = !others.is_empty() && (members.len() == 1 || self.rng.gen_bool(0.5));
        let change = if add {
            ConfChange::Add { id: others[self.rng.gen_range(0..others.len())], addr: String::new() }
        } else {
            ConfChange::Remove { id: members[self.rng.gen_range(0..members.len())] }
        };
        let (id, text) = (self.nodes[i].id(), format!("{change:?}"));
        let result = self.nodes[i].propose_change(change);
        self.log(|| format!("operator asks node {id}: {text} -> {result:?}"));
        if self.maybe_crash_mid_step(i) {
            return;
        }
        self.collect(i);
    }

    // ----- The server side: what a node does with a client request -------

    fn handle_request(&mut self, i: usize, client: ClientId, req: u64, cmd: Command) {
        let id = self.nodes[i].id();
        if self.cfg.bugs.stale_reads {
            if let Command::Get { key } = &cmd {
                let value = self.nodes[i].kv().get(key).cloned();
                return self.respond(client, req, id, Reply::Done(value));
            }
        }
        if self.cfg.read_index {
            if let Command::Get { key } = &cmd {
                let ctx = self.next_read;
                self.next_read += 1;
                if !self.nodes[i].read(ctx, key.clone()) {
                    let hint = self.nodes[i].leader();
                    return self.respond(client, req, id, Reply::NotLeader(hint));
                }
                self.pending_reads[i].insert(ctx, (client, req));
                if self.maybe_crash_mid_step(i) {
                    return;
                }
                return self.collect(i);
            }
        }
        // The leader stamps the command with its clock: 10 ms per tick.
        match self.nodes[i].propose_at(client, req, cmd, self.now * 10) {
            Some((index, term)) => {
                self.proposals += 1;
                self.pending[i].insert(index, (term, client, req));
                if self.maybe_crash_mid_step(i) {
                    return;
                }
                self.collect(i);
            }
            None => {
                let hint = self.nodes[i].leader();
                self.respond(client, req, id, Reply::NotLeader(hint));
            }
        }
    }

    fn respond(&mut self, client: ClientId, req: u64, from: NodeId, reply: Reply) {
        self.send(NetMsg::Response { client, req, from, reply });
    }

    // ----- The client side ------------------------------------------------

    fn client_tick(&mut self, c: usize) {
        // Clients go quiet for the last stretch of the run so the cluster can
        // finish copying their final requests before the end-of-run checks.
        // (They still retry the request they're waiting on.)
        let quiet = self.now + QUIET_TICKS >= self.cfg.chaos_ticks + self.cfg.calm_ticks;
        match self.clients[c].state {
            ClientState::Idle { until } if until <= self.now && !quiet => self.client_start(c),
            ClientState::Waiting { deadline, req, since, .. } if deadline <= self.now => {
                let id = self.clients[c].id;
                if self.now - since >= self.cfg.client_give_up {
                    // Waited too long: give up and move on, like a real client.
                    // The operation may or may not have happened; the history
                    // keeps it open-ended, and the next request gets a new number.
                    self.log(|| format!("client {id} gives up on request {req}"));
                    let client = &mut self.clients[c];
                    client.cmd = None;
                    client.sent_once = false;
                    client.state = ClientState::Idle { until: self.now };
                    return;
                }
                // No answer in time, or told to wait. Send the same request again
                // (same number) to another node. If an earlier copy already ran,
                // the store recognises the number and won't run it twice.
                self.log(|| format!("client {id} retries request {req}"));
                self.client_resend(c);
            }
            _ => {}
        }
    }

    /// Start a new operation.
    fn client_start(&mut self, c: usize) {
        let key = format!("k{}", self.rng.gen_range(0..self.cfg.keys));
        let id = self.clients[c].id;
        let (kind, cmd) = match self.rng.gen_range(0..10) {
            0..=3 => {
                // Unique values make the history much easier to check.
                let value = format!("c{id}-{}", self.clients[c].next_req);
                (OpKind::Put(value.clone()), Command::Put { key: key.clone(), value })
            }
            4..=7 => (OpKind::Get, Command::Get { key: key.clone() }),
            _ => (OpKind::Delete, Command::Delete { key: key.clone() }),
        };
        self.events += 1;
        let op = self.history.len();
        self.history.push(Op { client: id, key, kind, call: self.events, ret: None, output: None });
        let client = &mut self.clients[c];
        let req = client.next_req;
        client.next_req += 1;
        client.cmd = Some(cmd);
        client.state = ClientState::Waiting { req, op, deadline: 0, since: self.now };
        self.client_resend(c);
    }

    /// Send (or re-send) the operation this client is waiting on.
    fn client_resend(&mut self, c: usize) {
        let ClientState::Waiting { req, op, since, .. } = self.clients[c].state else { return };
        if self.clients[c].sent_once {
            self.retries += 1;
        }
        let client = &mut self.clients[c];
        client.sent_once = true;
        client.state = ClientState::Waiting { req, op, deadline: self.now + self.cfg.client_timeout, since };
        let (id, node, cmd) = (client.id, client.target, client.cmd.clone().expect("a command"));
        self.send(NetMsg::Request { client: id, req, node, cmd });
    }

    fn handle_response(&mut self, c: usize, req: u64, from: NodeId, reply: Reply) {
        let ClientState::Waiting { req: waiting, op, since, .. } = self.clients[c].state else { return };
        if waiting != req {
            return; // A late answer to an operation that's already finished.
        }
        match reply {
            Reply::Done(output) => {
                self.events += 1;
                self.history[op].ret = Some(self.events);
                self.history[op].output = output;
                let pause = if self.rng.gen_bool(self.cfg.long_pause_rate) {
                    // Long enough for the client's session to expire.
                    self.cfg.session_ttl.map_or(0, |ttl| ttl / 10) + self.rng.gen_range(50..=200)
                } else {
                    self.rng.gen_range(0..=5)
                };
                let client = &mut self.clients[c];
                client.target = from;
                client.cmd = None;
                client.sent_once = false;
                client.state = ClientState::Idle { until: self.now + pause };
            }
            Reply::NotLeader(hint) => {
                // This copy wasn't accepted, but another copy of the same request
                // might have been, so the op stays open. Retry where we're told
                // the leader is, or, if nobody knows, somewhere else shortly.
                match hint {
                    Some(leader) => {
                        self.clients[c].target = leader;
                        self.client_resend(c);
                    }
                    None => {
                        self.clients[c].target = self.rng.gen_range(1..=self.cfg.nodes as NodeId);
                        self.clients[c].state = ClientState::Waiting { req, op, deadline: self.now + 5, since };
                    }
                }
            }
        }
    }
    // ----- The network ----------------------------------------------------

    fn send(&mut self, msg: NetMsg) {
        if let NetMsg::Raft(Envelope { msg: Message::InstallSnapshot { offset: 0, .. }, .. }) = &msg {
            self.snapshots_sent += 1;
        }
        let lossy = !self.calm();
        if lossy && self.rng.gen_bool(self.cfg.drop_rate) {
            return;
        }
        let copies = if lossy && self.rng.gen_bool(self.cfg.duplicate_rate) { 2 } else { 1 };
        // Raft only promises progress when messages arrive much faster than
        // the election timeout (15+ ticks). Chaos ignores that on purpose;
        // calm is a healthy network, with fast messages.
        let (lo, hi) = if lossy { (self.cfg.min_delay, self.cfg.max_delay) } else { (1, 3) };
        for _ in 0..copies {
            let at = self.now + self.rng.gen_range(lo..=hi);
            self.in_flight.insert((at, self.next_seq), msg.clone());
            self.next_seq += 1;
        }
    }

    /// Put a node's outgoing messages on the network, check what it applied,
    /// and answer the clients whose commands it applied.
    fn collect(&mut self, i: usize) {
        for env in self.nodes[i].take_messages() {
            self.send(NetMsg::Raft(env));
        }
        self.record_applied(i, true);
        let id = self.nodes[i].id();
        for done in self.nodes[i].take_reads() {
            let Some((client, req)) = self.pending_reads[i].remove(&done.ctx) else { continue };
            let reply = match done.outcome {
                ReadOutcome::Value(v) => {
                    self.index_reads += 1;
                    Reply::Done(v)
                }
                ReadOutcome::NotLeader => Reply::NotLeader(self.nodes[i].leader()),
            };
            self.respond(client, req, id, reply);
        }
    }

    /// Check what node `i` applied (and any snapshot it installed) against the
    /// cluster-wide record. With `answer`, also reply to the clients whose
    /// commands it applied; a node that crashed before syncing answers no one.
    fn record_applied(&mut self, i: usize, answer: bool) {
        if let Some(index) = self.nodes[i].take_snapshot_installed() {
            // The node jumped to the leader's snapshot. A snapshot only holds
            // committed entries, so someone must already have applied up to it.
            let id = self.nodes[i].id();
            self.snapshots_installed += 1;
            self.log(|| format!("node {id} installed a snapshot up to index {index}"));
            if index > 0 && !self.applied_log.contains_key(&index) {
                self.violate(format!("node {id} installed a snapshot at {index}, which no node has applied"));
            }
            self.node_applied[i] = index;
            self.pending[i].retain(|&idx, _| idx > index); // Those clients will retry.
        }
        for a in self.nodes[i].take_applied() {
            let id = self.nodes[i].id();
            self.applies_checked += 1;
            if a.index != self.node_applied[i] + 1 {
                self.violate(format!(
                    "node {id} applied index {} right after index {}: entries skipped or repeated",
                    a.index, self.node_applied[i]
                ));
            }
            self.node_applied[i] = a.index;
            match self.applied_log.get(&a.index) {
                None => {
                    if let Payload::Config { members } = &a.payload {
                        self.config_changes += 1;
                        let ids: Vec<&NodeId> = members.keys().collect();
                        self.log(|| format!("members are now {ids:?} (index {})", a.index));
                    }
                    self.applied_log.insert(a.index, (a.term, a.payload.clone(), id));
                }
                Some((term, payload, first)) => {
                    if (*term, payload) != (a.term, &a.payload) {
                        let msg = format!(
                            "index {}: node {first} applied {payload:?} (term {term}) \
                             but node {id} applied {:?} (term {})",
                            a.index, a.payload, a.term
                        );
                        self.violate(msg);
                    }
                }
            }
            // Answer the client, but only if this is the entry its command went
            // into. A different term here means another leader overwrote it.
            if let Some((term, client, req)) = self.pending[i].remove(&a.index) {
                // A superseded request didn't run; its client has moved on.
                if answer && term == a.term && !a.superseded {
                    self.respond(client, req, id, Reply::Done(a.result));
                }
            }
        }
    }

    // ----- Checks ---------------------------------------------------------

    /// Check election safety after every event: at most one leader per term.
    fn observe(&mut self) {
        if !self.violations.is_empty() {
            return; // Report only the first broken rule.
        }
        for i in 0..self.nodes.len() {
            if !self.up[i] {
                continue;
            }
            let (id, role, term) = (self.nodes[i].id(), self.nodes[i].role(), self.nodes[i].term());
            if self.last_role[i] != (role, term) {
                self.last_role[i] = (role, term);
                match role {
                    Role::Leader => self.log(|| format!("node {id} became leader of term {term}")),
                    Role::Candidate => self.log(|| format!("node {id} started an election for term {term}")),
                    Role::Follower | Role::PreCandidate => {}
                }
            }
            if role == Role::Leader {
                let first = *self.leaders.entry(term).or_insert(id);
                if first != id {
                    self.violate(format!("tick {}: two leaders in term {term}: node {first} and node {id}", self.now));
                }
            }
        }
    }

    /// After the calm period: one leader that everyone follows, and every node
    /// has applied the leader's whole log and holds the identical map.
    fn check_converged(&mut self) -> Option<NodeId> {
        if !self.violations.is_empty() {
            return None;
        }
        // Only the members count: a node that was removed (or never added)
        // may be anywhere, as long as it doesn't disturb the members.
        let leaders: Vec<usize> = (0..self.nodes.len())
            .filter(|&i| self.nodes[i].role() == Role::Leader && self.nodes[i].is_voter())
            .collect();
        if leaders.len() != 1 {
            if self.cfg.verbose {
                for n in &self.nodes {
                    let members: Vec<&NodeId> = n.members().keys().collect();
                    let committed = n.committed_members().is_some();
                    println!(
                        "  node {}: {:?} term {} members {members:?} (committed: {committed}), log up to {} (term {}), commit {}",
                        n.id(),
                        n.role(),
                        n.term(),
                        n.last_index(),
                        n.last_term(),
                        n.commit_index()
                    );
                }
            }
            self.violate(format!(
                "after {} calm ticks there are {} leaders, expected exactly 1",
                self.cfg.calm_ticks,
                leaders.len()
            ));
            return None;
        }
        let l = &self.nodes[leaders[0]];
        let (leader, term, last) = (l.id(), l.term(), l.last_index());
        let members = l.members().clone();
        let mut problems = Vec::new();
        for n in self.nodes.iter().filter(|n| members.contains_key(&n.id())) {
            if n.members() != &members {
                problems.push(format!(
                    "after calm: node {} has members {:?}, the leader {:?}",
                    n.id(),
                    n.members(),
                    members
                ));
            } else if n.term() != term || n.leader() != Some(leader) {
                problems.push(format!(
                    "after calm: node {} is in term {} following {:?}, but node {leader} leads term {term}",
                    n.id(),
                    n.term(),
                    n.leader()
                ));
            } else if n.last_applied() != last {
                problems.push(format!(
                    "after calm: node {} applied up to {} but the leader's log ends at {last}",
                    n.id(),
                    n.last_applied()
                ));
            } else if n.kv() != l.kv() {
                problems.push(format!("after calm: node {} has a different key-value map", n.id()));
            }
        }
        for p in problems {
            self.violate(p);
        }
        self.violations.is_empty().then_some(leader)
    }

    /// Feed what the clients saw to the linearizability checker.
    fn check_history(&mut self) -> Option<bool> {
        match linearizability::check(&self.history, CHECK_BUDGET) {
            Outcome::Linearizable => Some(true),
            Outcome::Unknown { key } => {
                self.log(|| format!("linearizability check of key {key} ran out of budget"));
                None
            }
            Outcome::Violation { key, ops } => {
                if self.cfg.verbose {
                    println!("history of key {key} (call, return, client, op, answer):");
                    for op in &ops {
                        let ret = op.ret.map_or("never".to_string(), |r| r.to_string());
                        println!("  {:>6} {:>6}  client {}  {:?} -> {:?}", op.call, ret, op.client, op.kind, op.output);
                    }
                }
                self.violate(format!(
                    "not linearizable: the {} operations on key {key} can't be put in any valid order",
                    ops.len()
                ));
                Some(false)
            }
        }
    }

    fn violate(&mut self, msg: String) {
        self.log(|| format!("VIOLATION: {msg}"));
        self.violations.push(msg);
    }

    fn fingerprint(&mut self, msg: &NetMsg) {
        let parts = match msg {
            NetMsg::Raft(env) => {
                let kind = match &env.msg {
                    Message::RequestVote { .. } => 1,
                    Message::RequestVoteResponse { granted } => 2 + *granted as u64,
                    Message::AppendEntries { entries, .. } => 4 + 16 * entries.len() as u64,
                    Message::AppendEntriesResponse { match_index, .. } => 5 + 16 * match_index,
                    Message::InstallSnapshot { last_index, offset, .. } => 9 + 16 * last_index + (offset << 32),
                    Message::InstallSnapshotResponse { last_index, next_offset } => {
                        13 + 16 * last_index + (next_offset << 32)
                    }
                    Message::PreVote { .. } => 10,
                    Message::PreVoteResponse { granted } => 11 + *granted as u64,
                };
                [env.from, env.to, env.term, kind]
            }
            NetMsg::Request { client, req, node, .. } => [100 + client, *node, *req, 6],
            NetMsg::Response { client, req, from, reply } => {
                let kind = match reply {
                    Reply::Done(_) => 7,
                    Reply::NotLeader(_) => 8,
                };
                [100 + client, *from, *req, kind]
            }
        };
        for v in std::iter::once(self.now).chain(parts) {
            self.trace_hash = (self.trace_hash ^ v).wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn log(&self, line: impl FnOnce() -> String) {
        if self.cfg.verbose {
            println!("[t={:>5}] {}", self.now, line());
        }
    }
}

/// Run many seeds in parallel across all CPU cores. Returns every report.
/// Run one seed. A node that panics (one of its own internal checks failed)
/// counts as a violation for that seed, rather than stopping every other run.
fn run_one(seed: u64, cfg: SimConfig) -> SimReport {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Sim::new(cfg).run())) {
        Ok(report) => report,
        Err(e) => {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            SimReport::panicked(seed, format!("a node panicked: {msg}"))
        }
    }
}

pub fn run_seeds(seeds: std::ops::Range<u64>, make: impl Fn(u64) -> SimConfig + Sync) -> Vec<SimReport> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()) as u64;
    let (start, len) = (seeds.start, seeds.end - seeds.start);
    let mut reports: Vec<SimReport> = std::thread::scope(|s| {
        let make = &make;
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    (start + t..start + len)
                        .step_by(threads as usize)
                        .map(|seed| run_one(seed, make(seed)))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    reports.sort_by_key(|r| r.seed);
    reports
}
