//! Client protocol: newline-delimited JSON over TCP.
//!
//! The client writes one request per line; the server answers each with one
//! `Response` line, in order. Example:
//!
//! ```text
//! -> {"Put":{"key":"color","value":"blue"}}
//! <- {"Value":null}
//! -> {"Get":{"key":"color"}}
//! <- {"Value":"blue"}
//! ```
//!
//! A cluster client wraps each request in a `Call`, which adds its client id
//! and a request number. If the client has to retry (the leader changed, or
//! the connection dropped), it sends the same number again, and the cluster
//! makes sure the request runs at most once:
//!
//! ```text
//! -> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
//! <- {"NotLeader":{"leader":"127.0.0.1:7002"}}
//! ```

use crate::kv::Command;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: String,
    },
    Delete {
        key: String,
    },
    /// Ask a cluster node about itself (role, term, leader, log position).
    Status,
    /// Add a node to the cluster (it must be running, started with `--join`).
    /// Answered once it has caught up and a config with it is committed.
    AddNode {
        id: u64,
        addr: String,
    },
    /// Take a node out of the cluster. Answered once that is committed.
    RemoveNode {
        id: u64,
    },
}

impl Request {
    /// The key-value command this request runs, if any.
    pub fn into_command(self) -> Option<Command> {
        match self {
            Request::Get { key } => Some(Command::Get { key }),
            Request::Put { key, value } => Some(Command::Put { key, value }),
            Request::Delete { key } => Some(Command::Delete { key }),
            Request::Status | Request::AddNode { .. } | Request::RemoveNode { .. } => None,
        }
    }
}

/// A request plus who sent it and its number, for at-most-once retries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Call {
    pub client: u64,
    pub seq: u64,
    pub req: Request,
}

/// What a cluster node says about itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub id: u64,
    pub role: String,
    pub term: u64,
    pub leader: Option<u64>,
    pub commit_index: u64,
    pub last_applied: u64,
    pub last_log_index: u64,
    /// Entries up to here have been folded into a snapshot and dropped.
    pub snapshot_index: u64,
    /// The cluster's members (id and address) by this node's latest config.
    #[serde(default)]
    pub members: BTreeMap<u64, String>,
    /// Whether that config is committed (no change in progress).
    #[serde(default)]
    pub members_committed: bool,
    /// Leader only: nodes being added that are still catching up.
    #[serde(default)]
    pub learners: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    /// Success. For Get, the value; for Put and Delete, the previous value.
    Value(Option<String>),
    /// This node isn't the leader. `leader` is the leader's address, if known.
    NotLeader {
        leader: Option<String>,
    },
    Status(Status),
    Error(String),
}
