//! The Raft consensus algorithm, as a pure state machine.
//!
//! A `RaftNode` does no I/O of its own. Time passes only when someone calls
//! `tick()`, messages arrive only when someone calls `step()`, and messages leave
//! only when someone calls `take_messages()`. Because of that, the exact same code
//! runs inside the deterministic simulator (Phases 2 to 4) and the real TCP
//! cluster (Phase 5).

use crate::kv::Command;
use serde::{Deserialize, Serialize};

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
}

impl Config {
    /// Defaults assume one tick is about 10 ms: elections after 150 to 300 ms
    /// of silence, heartbeats every 50 ms.
    pub fn new(id: NodeId, nodes: Vec<NodeId>, seed: u64) -> Self {
        Config { id, nodes, election_timeout: (15, 30), heartbeat_interval: 5, seed }
    }
}
