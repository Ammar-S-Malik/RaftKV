//! Client protocol: newline-delimited JSON over TCP.
//!
//! The client writes one `Request` per line; the server answers each with one
//! `Response` line, in order. Example:
//!
//! ```text
//! -> {"Put":{"key":"color","value":"blue"}}
//! <- {"Value":null}
//! -> {"Get":{"key":"color"}}
//! <- {"Value":"blue"}
//! ```

use crate::kv::Command;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    Get { key: String },
    Put { key: String, value: String },
    Delete { key: String },
}

impl Request {
    pub fn into_command(self) -> Command {
        match self {
            Request::Get { key } => Command::Get { key },
            Request::Put { key, value } => Command::Put { key, value },
            Request::Delete { key } => Command::Delete { key },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    /// Success. For Get, the value; for Put and Delete, the previous value.
    Value(Option<String>),
    Error(String),
}
