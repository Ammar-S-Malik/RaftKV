//! The Raft consensus algorithm, as a pure state machine.
//!
//! A `RaftNode` does no I/O of its own. Time passes only when someone calls
//! `tick()`, messages arrive only when someone calls `step()`, and messages leave
//! only when someone calls `take_messages()`. Because of that, the exact same code
//! runs inside the deterministic simulator (Phases 2 to 4) and the real TCP
//! cluster (Phase 5).

use crate::kv::Command;
use crate::storage::{Disk, HardState};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub type NodeId = u64;
pub type Term = u64;
pub type Index = u64;

/// What a log entry carries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// Written by every new leader at the start of its term.
    Noop,
    Cmd(Command),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub index: Index,
    pub term: Term,
    pub payload: Payload,
}

/// The messages nodes send each other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// "Please vote for me." Sent by a candidate.
    RequestVote { last_log_index: Index, last_log_term: Term },
    RequestVoteResponse { granted: bool },
    /// New log entries from the leader. With no entries, it's a heartbeat:
    /// "I'm still the leader, don't start an election."
    AppendEntries {
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
    },
    AppendEntriesResponse { success: bool, match_index: Index },
}

/// A message plus who sent it, who it's for, and the sender's term.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term,
    pub msg: Message,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// Every node in the cluster, including this one.
    pub nodes: Vec<NodeId>,
    /// A follower that hears nothing from a leader for a random number of
    /// ticks in this range (inclusive) starts an election.
    pub election_timeout: (u64, u64),
    /// How often, in ticks, a leader sends heartbeats.
    pub heartbeat_interval: u64,
    /// Seed for this node's random election timeouts.
    pub seed: u64,
    /// TESTING ONLY. Breaks the one-vote-per-term rule, so the simulator's
    /// checks can be shown to catch a real safety bug. Never set in production.
    pub bug_vote_twice: bool,
}

impl Config {
    /// Defaults assume one tick is about 10 ms: elections after 150 to 300 ms
    /// of silence, heartbeats every 50 ms.
    pub fn new(id: NodeId, nodes: Vec<NodeId>, seed: u64) -> Self {
        Config { id, nodes, election_timeout: (15, 30), heartbeat_interval: 5, seed, bug_vote_twice: false }
    }
}

/// One member of a Raft cluster.
pub struct RaftNode {
    cfg: Config,
    peers: Vec<NodeId>,
    disk: Box<dyn Disk + Send>,
    hs: HardState,
    log: Vec<Entry>,
    role: Role,
    leader: Option<NodeId>,
    commit_index: Index,
    election_elapsed: u64,
    election_deadline: u64,
    heartbeat_elapsed: u64,
    votes: BTreeSet<NodeId>,
    rng: ChaCha8Rng,
    outbox: Vec<Envelope>,
}

impl RaftNode {
    /// Start a node (or restart it after a crash) from whatever is on its disk.
    pub fn new(cfg: Config, mut disk: Box<dyn Disk + Send>) -> Self {
        let (hs, log) = disk.load();
        let peers = cfg.nodes.iter().copied().filter(|&n| n != cfg.id).collect();
        let rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let mut node = RaftNode {
            cfg,
            peers,
            disk,
            hs,
            log,
            role: Role::Follower,
            leader: None,
            commit_index: 0,
            election_elapsed: 0,
            election_deadline: 0,
            heartbeat_elapsed: 0,
            votes: BTreeSet::new(),
            rng,
            outbox: Vec::new(),
        };
        node.reset_election_timer();
        node
    }

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    pub fn term(&self) -> Term {
        self.hs.term
    }

    pub fn role(&self) -> Role {
        self.role
    }

    /// Who this node currently believes is the leader.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.hs.voted_for
    }

    pub fn commit_index(&self) -> Index {
        self.commit_index
    }

    pub fn last_index(&self) -> Index {
        self.log.last().map_or(0, |e| e.index)
    }

    pub fn last_term(&self) -> Term {
        self.log.last().map_or(0, |e| e.term)
    }

    /// How many votes (or copies) make a majority.
    fn quorum(&self) -> usize {
        self.cfg.nodes.len() / 2 + 1
    }

    /// Messages this node wants to send. Its disk is synced first, so nothing
    /// leaves the node before the state it depends on is durable.
    pub fn take_messages(&mut self) -> Vec<Envelope> {
        if !self.outbox.is_empty() {
            self.disk.sync();
        }
        std::mem::take(&mut self.outbox)
    }

    /// Advance this node's clock by one tick.
    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_heartbeat();
                }
            }
            Role::Follower | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_deadline {
                    self.campaign();
                }
            }
        }
    }

    /// Handle one incoming message.
    pub fn step(&mut self, env: Envelope) {
        if env.to != self.cfg.id {
            return;
        }
        // Rule 1: anyone with a newer term wins. Adopt it and become a follower.
        if env.term > self.hs.term {
            let leader = match env.msg {
                Message::AppendEntries { .. } => Some(env.from),
                _ => None,
            };
            self.become_follower(env.term, leader);
        }
        // Rule 2: ignore messages from old terms, but tell the sender the
        // current term so it steps down.
        if env.term < self.hs.term {
            match env.msg {
                Message::RequestVote { .. } => {
                    self.send(env.from, Message::RequestVoteResponse { granted: false })
                }
                Message::AppendEntries { .. } => self.send(
                    env.from,
                    Message::AppendEntriesResponse { success: false, match_index: 0 },
                ),
                _ => {}
            }
            return;
        }
        match env.msg {
            Message::RequestVote { last_log_index, last_log_term } => {
                self.handle_request_vote(env.from, last_log_index, last_log_term)
            }
            Message::RequestVoteResponse { granted } => {
                if self.role == Role::Candidate && granted {
                    self.votes.insert(env.from);
                    if self.votes.len() >= self.quorum() {
                        self.become_leader();
                    }
                }
            }
            Message::AppendEntries { .. } => self.handle_append_entries(env.from),
            Message::AppendEntriesResponse { .. } => {
                // Used for log replication (Phase 3).
            }
        }
    }

    /// Nobody has heard from a leader in a while: stand for election.
    fn campaign(&mut self) {
        self.hs = HardState { term: self.hs.term + 1, voted_for: Some(self.cfg.id) };
        self.disk.save_hard_state(&self.hs);
        self.role = Role::Candidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id);
        self.reset_election_timer();
        if self.votes.len() >= self.quorum() {
            self.become_leader();
            return;
        }
        let (last_log_index, last_log_term) = (self.last_index(), self.last_term());
        for p in self.peers.clone() {
            self.send(p, Message::RequestVote { last_log_index, last_log_term });
        }
    }

    fn handle_request_vote(&mut self, candidate: NodeId, last_log_index: Index, last_log_term: Term) {
        // Only vote for a candidate whose log is at least as up to date as ours,
        // so a new leader always has every committed entry.
        let log_ok = last_log_term > self.last_term()
            || (last_log_term == self.last_term() && last_log_index >= self.last_index());
        // One vote per term. Saying yes again to the same candidate is fine
        // (its first request or our first answer may have been lost).
        let vote_ok = match self.hs.voted_for {
            None => true,
            Some(c) => c == candidate || self.cfg.bug_vote_twice,
        };
        let granted = log_ok && vote_ok;
        if granted {
            if self.hs.voted_for.is_none() {
                self.hs.voted_for = Some(candidate);
                self.disk.save_hard_state(&self.hs);
            }
            self.reset_election_timer();
        }
        self.send(candidate, Message::RequestVoteResponse { granted });
    }

    fn handle_append_entries(&mut self, leader: NodeId) {
        // Same term as ours, so the sender is the one leader of this term.
        // A candidate that hears from it has lost the election.
        self.role = Role::Follower;
        self.leader = Some(leader);
        self.reset_election_timer();
        let match_index = self.last_index();
        self.send(leader, Message::AppendEntriesResponse { success: true, match_index });
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.hs.term {
            self.hs = HardState { term, voted_for: None };
            self.disk.save_hard_state(&self.hs);
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.reset_election_timer();
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.cfg.id);
        self.heartbeat_elapsed = 0;
        self.broadcast_heartbeat();
    }

    fn broadcast_heartbeat(&mut self) {
        let (prev_log_index, prev_log_term) = (self.last_index(), self.last_term());
        for p in self.peers.clone() {
            self.send(
                p,
                Message::AppendEntries {
                    prev_log_index,
                    prev_log_term,
                    entries: Vec::new(),
                    leader_commit: self.commit_index,
                },
            );
        }
    }

    fn reset_election_timer(&mut self) {
        let (lo, hi) = self.cfg.election_timeout;
        self.election_elapsed = 0;
        self.election_deadline = self.rng.gen_range(lo..=hi);
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.outbox.push(Envelope { from: self.cfg.id, to, term: self.hs.term, msg });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemDisk;

    fn node(id: NodeId, n: u64) -> RaftNode {
        RaftNode::new(Config::new(id, (1..=n).collect(), id), Box::new(MemDisk::new()))
    }

    fn deliver(nodes: &mut [RaftNode], msgs: Vec<Envelope>) {
        let mut queue = msgs;
        while !queue.is_empty() {
            let mut next = Vec::new();
            for env in queue {
                let to = &mut nodes[(env.to - 1) as usize];
                to.step(env);
                next.extend(to.take_messages());
            }
            queue = next;
        }
    }

    #[test]
    fn single_node_elects_itself() {
        let mut n = node(1, 1);
        for _ in 0..40 {
            n.tick();
        }
        assert_eq!(n.role(), Role::Leader);
    }

    #[test]
    fn three_nodes_elect_one_leader() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        for _ in 0..100 {
            let mut msgs = Vec::new();
            for n in nodes.iter_mut() {
                n.tick();
                msgs.extend(n.take_messages());
            }
            deliver(&mut nodes, msgs);
        }
        let leaders: Vec<_> = nodes.iter().filter(|n| n.role() == Role::Leader).collect();
        assert_eq!(leaders.len(), 1);
        let l = leaders[0].id();
        assert!(nodes.iter().all(|n| n.leader() == Some(l) && n.term() == nodes[0].term()));
    }

    #[test]
    fn votes_once_per_term_and_remembers_after_restart() {
        let disk = MemDisk::new();
        let cfg = Config::new(1, vec![1, 2, 3], 1);
        let mut n = RaftNode::new(cfg.clone(), Box::new(disk.clone()));
        let rv = |from| Envelope {
            from,
            to: 1,
            term: 5,
            msg: Message::RequestVote { last_log_index: 0, last_log_term: 0 },
        };
        n.step(rv(2));
        assert_eq!(n.take_messages()[0].msg, Message::RequestVoteResponse { granted: true });
        // Crash and restart: the vote for node 2 in term 5 must be remembered.
        let mut n = RaftNode::new(cfg, Box::new(disk));
        n.step(rv(3));
        assert_eq!(n.take_messages()[0].msg, Message::RequestVoteResponse { granted: false });
    }
}
