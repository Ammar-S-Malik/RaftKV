//! A deterministic simulator for a Raft cluster.
//!
//! Everything (the network, the clocks, the faults) is driven by one random
//! number generator seeded from a single `u64`. The same seed always produces
//! exactly the same run, message for message, so any failure can be replayed.
//!
//! The simulated network can:
//! - delay messages by a random number of ticks (which also reorders them),
//! - drop messages,
//! - deliver a message twice,
//! - split the nodes into groups that can't hear each other (a partition).
//!
//! The run has two halves. During the **chaos** half all of the above happen.
//! During the **calm** half the network is perfect, and a single leader must
//! emerge and stay.
//!
//! All collections here are ordered (`BTreeMap`, `Vec`), never `HashMap`,
//! because `HashMap` iteration order changes from run to run and would break
//! determinism.

use crate::raft::{Config, Envelope, Message, NodeId, RaftNode, Role, Term};
use crate::storage::MemDisk;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

/// Settings for one simulated run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    /// Ticks of chaos (lossy, partitioned network).
    pub chaos_ticks: u64,
    /// Ticks of calm (perfect network) at the end.
    pub calm_ticks: u64,
    pub drop_rate: f64,
    pub duplicate_rate: f64,
    pub min_delay: u64,
    pub max_delay: u64,
    /// Chance per tick that the partition layout changes.
    pub partition_rate: f64,
    /// Print what happens, tick by tick.
    pub verbose: bool,
    /// Turn on the deliberate voting bug in every node (for testing the checks).
    pub bug_vote_twice: bool,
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
            verbose: false,
            bug_vote_twice: false,
        }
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
    pub messages_delivered: u64,
    /// A fingerprint of every delivery, used to prove two runs were identical.
    pub trace_hash: u64,
}

impl SimReport {
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }
}

pub struct Sim {
    cfg: SimConfig,
    rng: ChaCha8Rng,
    now: u64,
    nodes: Vec<RaftNode>,
    /// Messages in flight, keyed by (delivery time, sequence number).
    in_flight: BTreeMap<(u64, u64), Envelope>,
    next_seq: u64,
    /// Partition group of each node. Nodes only hear nodes in the same group.
    group: Vec<u8>,
    /// The leader seen in each term. Election safety says there can only be one.
    leaders: BTreeMap<Term, NodeId>,
    violations: Vec<String>,
    delivered: u64,
    trace_hash: u64,
    last_role: Vec<(Role, Term)>,
}

impl Sim {
    pub fn new(cfg: SimConfig) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let ids: Vec<NodeId> = (1..=cfg.nodes as NodeId).collect();
        let nodes = ids
            .iter()
            .map(|&id| {
                let mut c = Config::new(id, ids.clone(), rng.gen());
                c.bug_vote_twice = cfg.bug_vote_twice;
                RaftNode::new(c, Box::new(MemDisk::new()))
            })
            .collect();
        Sim {
            group: vec![0; cfg.nodes],
            last_role: vec![(Role::Follower, 0); cfg.nodes],
            cfg,
            rng,
            now: 0,
            nodes,
            in_flight: BTreeMap::new(),
            next_seq: 0,
            leaders: BTreeMap::new(),
            violations: Vec::new(),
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
        let final_leader = self.check_stable_leader();
        SimReport {
            seed: self.cfg.seed,
            terms_with_leader: self.leaders.len(),
            highest_term: self.nodes.iter().map(|n| n.term()).max().unwrap_or(0),
            final_leader,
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

        // 2. Deliver every message that is due.
        while let Some(entry) = self.in_flight.first_entry() {
            if entry.key().0 > self.now {
                break;
            }
            let env = entry.remove();
            if self.group[(env.from - 1) as usize] != self.group[(env.to - 1) as usize] {
                continue; // Cut off by the partition.
            }
            self.fingerprint(&env);
            self.delivered += 1;
            let to = (env.to - 1) as usize;
            self.nodes[to].step(env);
            self.collect(to);
            self.observe();
        }

        // 3. Every node's clock moves forward one tick.
        for i in 0..self.nodes.len() {
            self.nodes[i].tick();
            self.collect(i);
        }
        self.observe();
        self.now += 1;
    }

    /// Put a node's outgoing messages onto the simulated network.
    fn collect(&mut self, i: usize) {
        for env in self.nodes[i].take_messages() {
            let lossy = !self.calm();
            if lossy && self.rng.gen_bool(self.cfg.drop_rate) {
                continue;
            }
            let copies = if lossy && self.rng.gen_bool(self.cfg.duplicate_rate) { 2 } else { 1 };
            for _ in 0..copies {
                let at = self.now + self.rng.gen_range(self.cfg.min_delay..=self.cfg.max_delay);
                self.in_flight.insert((at, self.next_seq), env.clone());
                self.next_seq += 1;
            }
        }
    }

    /// Check the safety rule after every event: at most one leader per term.
    fn observe(&mut self) {
        if !self.violations.is_empty() {
            return; // Report only the first broken rule.
        }
        for i in 0..self.nodes.len() {
            let (id, role, term) = (self.nodes[i].id(), self.nodes[i].role(), self.nodes[i].term());
            if self.last_role[i] != (role, term) {
                self.last_role[i] = (role, term);
                if role == Role::Leader {
                    self.log(|| format!("node {id} became leader of term {term}"));
                }
            }
            if role == Role::Leader {
                let first = *self.leaders.entry(term).or_insert(id);
                if first != id {
                    let msg = format!(
                        "tick {}: two leaders in term {term}: node {first} and node {id}",
                        self.now
                    );
                    self.log(|| msg.clone());
                    self.violations.push(msg);
                }
            }
        }
    }

    /// After the calm period, every node must agree on one leader in one term.
    fn check_stable_leader(&mut self) -> Option<NodeId> {
        if !self.violations.is_empty() {
            return None;
        }
        let leaders: Vec<&RaftNode> = self.nodes.iter().filter(|n| n.role() == Role::Leader).collect();
        if leaders.len() != 1 {
            self.violations.push(format!(
                "after {} calm ticks there are {} leaders, expected exactly 1",
                self.cfg.calm_ticks,
                leaders.len()
            ));
            return None;
        }
        let (leader, term) = (leaders[0].id(), leaders[0].term());
        for n in &self.nodes {
            if n.term() != term || n.leader() != Some(leader) {
                self.violations.push(format!(
                    "after calm: node {} is in term {} following {:?}, but node {leader} leads term {term}",
                    n.id(),
                    n.term(),
                    n.leader()
                ));
            }
        }
        self.violations.is_empty().then_some(leader)
    }

    fn fingerprint(&mut self, env: &Envelope) {
        let kind = match env.msg {
            Message::RequestVote { .. } => 1,
            Message::RequestVoteResponse { granted } => 2 + granted as u64,
            Message::AppendEntries { .. } => 4,
            Message::AppendEntriesResponse { .. } => 5,
        };
        for v in [self.now, env.from, env.to, env.term, kind] {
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
                        .map(|seed| Sim::new(make(seed)).run())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    reports.sort_by_key(|r| r.seed);
    reports
}
