//! The state machine: an in-memory map from string keys to string values.
//!
//! Later, every node in the cluster keeps one of these. Raft's whole job will be to
//! make sure every node feeds the same commands into `apply`, in the same order.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Command {
    Get { key: String },
    Put { key: String, value: String },
    Delete { key: String },
}

impl Command {
    pub fn key(&self) -> &str {
        match self {
            Command::Get { key } | Command::Put { key, .. } | Command::Delete { key } => key,
        }
    }

    pub fn is_read(&self) -> bool {
        matches!(self, Command::Get { .. })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvStore {
    data: BTreeMap<String, String>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply a command. `Get` returns the current value; `Put` and `Delete`
    /// return the value that was there before.
    pub fn apply(&mut self, cmd: &Command) -> Option<String> {
        match cmd {
            Command::Get { key } => self.data.get(key).cloned(),
            Command::Put { key, value } => self.data.insert(key.clone(), value.clone()),
            Command::Delete { key } => self.data.remove(key),
        }
    }

    /// Answer a read-only command without needing `&mut self`.
    /// Returns `None` for write commands, which must go through `apply`.
    pub fn apply_read(&self, cmd: &Command) -> Option<String> {
        match cmd {
            Command::Get { key } => self.data.get(key).cloned(),
            _ => None,
        }
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.data.get(key)
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_delete() {
        let mut kv = KvStore::new();
        let put = |k: &str, v: &str| Command::Put { key: k.into(), value: v.into() };
        assert_eq!(kv.apply(&put("a", "1")), None);
        assert_eq!(kv.apply(&put("a", "2")), Some("1".into()));
        assert_eq!(kv.apply(&Command::Get { key: "a".into() }), Some("2".into()));
        assert_eq!(kv.apply(&Command::Delete { key: "a".into() }), Some("2".into()));
        assert_eq!(kv.apply(&Command::Get { key: "a".into() }), None);
    }
}
