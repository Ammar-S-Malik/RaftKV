//! Binary encodings for what nodes write to their logs and send each other.
//!
//! Log entries and peer messages used to be JSON, with snapshot chunks in
//! base64 on top. That spent most of a node's time on text. This is the same
//! data in the varint format of `codec`: integers as varints, strings as a
//! length and bytes, and each enum as a one-byte tag followed by its fields.
//!
//! ```text
//!   Command:  0 key | 1 key value | 2 key                    (Get, Put, Delete)
//!   Payload:  0 | 1 client seq time Command | 2 count (id addr)*   (Noop, Cmd, Config)
//!   Entry:    index term Payload
//!   Envelope: from to term Message      (Message tags: see `encode_message`)
//! ```
//!
//! Peers send each `Envelope` as one frame: its length (u32 little-endian),
//! then the bytes. Decoding never panics: damaged input is an error.

use crate::codec::{Reader, Writer};
use crate::kv::Command;
use crate::raft::{Entry, Envelope, Message, Payload};
use std::collections::BTreeMap;

/// The version of the peer protocol, sent in every peer's hello. A node
/// refuses peers that speak another one (older nodes sent JSON lines).
pub const PEER_PROTOCOL: u32 = 2;

/// Longest peer frame. Snapshot chunks are at most 4 MiB and a batch of
/// entries at most about 1 MiB, so this leaves plenty of room.
pub const MAX_PEER_FRAME: usize = 8 << 20;

pub fn encode_command(w: &mut Writer, cmd: &Command) {
    match cmd {
        Command::Get { key } => {
            w.u8(0);
            w.bytes(key.as_bytes());
        }
        Command::Put { key, value } => {
            w.u8(1);
            w.bytes(key.as_bytes());
            w.bytes(value.as_bytes());
        }
        Command::Delete { key } => {
            w.u8(2);
            w.bytes(key.as_bytes());
        }
    }
}

pub fn decode_command(r: &mut Reader) -> Result<Command, String> {
    Ok(match r.u8()? {
        0 => Command::Get { key: r.string()? },
        1 => Command::Put { key: r.string()?, value: r.string()? },
        2 => Command::Delete { key: r.string()? },
        t => return Err(format!("unknown command tag {t}")),
    })
}

pub fn encode_entry(w: &mut Writer, e: &Entry) {
    w.varint(e.index);
    w.varint(e.term);
    match &e.payload {
        Payload::Noop => w.u8(0),
        Payload::Cmd { client, seq, cmd, time } => {
            w.u8(1);
            w.varint(*client);
            w.varint(*seq);
            w.varint(*time);
            encode_command(w, cmd);
        }
        Payload::Config { members } => {
            w.u8(2);
            w.varint(members.len() as u64);
            for (&id, addr) in members {
                w.varint(id);
                w.bytes(addr.as_bytes());
            }
        }
    }
}

pub fn decode_entry(r: &mut Reader) -> Result<Entry, String> {
    let (index, term) = (r.varint()?, r.varint()?);
    let payload = match r.u8()? {
        0 => Payload::Noop,
        1 => {
            let (client, seq, time) = (r.varint()?, r.varint()?, r.varint()?);
            Payload::Cmd { client, seq, time, cmd: decode_command(r)? }
        }
        2 => {
            let mut members = BTreeMap::new();
            for _ in 0..r.count(2)? {
                let id = r.varint()?;
                members.insert(id, r.string()?);
            }
            Payload::Config { members }
        }
        t => return Err(format!("unknown payload tag {t}")),
    };
    Ok(Entry { index, term, payload })
}

/// A list of entries: a count, then each one.
pub fn encode_entries(w: &mut Writer, entries: &[Entry]) {
    w.varint(entries.len() as u64);
    for e in entries {
        encode_entry(w, e);
    }
}

pub fn decode_entries(r: &mut Reader) -> Result<Vec<Entry>, String> {
    // An entry is at least 3 bytes (index, term, tag).
    (0..r.count(3)?).map(|_| decode_entry(r)).collect()
}

fn encode_message(w: &mut Writer, m: &Message) {
    match m {
        Message::RequestVote { last_log_index, last_log_term } => {
            w.u8(0);
            w.varint(*last_log_index);
            w.varint(*last_log_term);
        }
        Message::RequestVoteResponse { granted } => {
            w.u8(1);
            w.u8(*granted as u8);
        }
        Message::PreVote { last_log_index, last_log_term } => {
            w.u8(2);
            w.varint(*last_log_index);
            w.varint(*last_log_term);
        }
        Message::PreVoteResponse { granted } => {
            w.u8(3);
            w.u8(*granted as u8);
        }
        Message::AppendEntries { prev_log_index, prev_log_term, entries, leader_commit, read_round } => {
            w.u8(4);
            w.varint(*prev_log_index);
            w.varint(*prev_log_term);
            w.varint(*leader_commit);
            w.varint(*read_round);
            encode_entries(w, entries);
        }
        Message::AppendEntriesResponse { success, match_index, read_round } => {
            w.u8(5);
            w.u8(*success as u8);
            w.varint(*match_index);
            w.varint(*read_round);
        }
        Message::InstallSnapshot { last_index, last_term, offset, data, done } => {
            w.u8(6);
            w.varint(*last_index);
            w.varint(*last_term);
            w.varint(*offset);
            w.u8(*done as u8);
            w.bytes(data);
        }
        Message::InstallSnapshotResponse { last_index, next_offset } => {
            w.u8(7);
            w.varint(*last_index);
            w.varint(*next_offset);
        }
    }
}

fn bool(r: &mut Reader) -> Result<bool, String> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        b => Err(format!("bad bool {b}")),
    }
}

fn decode_message(r: &mut Reader) -> Result<Message, String> {
    Ok(match r.u8()? {
        0 => Message::RequestVote { last_log_index: r.varint()?, last_log_term: r.varint()? },
        1 => Message::RequestVoteResponse { granted: bool(r)? },
        2 => Message::PreVote { last_log_index: r.varint()?, last_log_term: r.varint()? },
        3 => Message::PreVoteResponse { granted: bool(r)? },
        4 => {
            let (prev_log_index, prev_log_term) = (r.varint()?, r.varint()?);
            let (leader_commit, read_round) = (r.varint()?, r.varint()?);
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries: decode_entries(r)?,
                leader_commit,
                read_round,
            }
        }
        5 => Message::AppendEntriesResponse { success: bool(r)?, match_index: r.varint()?, read_round: r.varint()? },
        6 => {
            let (last_index, last_term, offset) = (r.varint()?, r.varint()?, r.varint()?);
            let done = bool(r)?;
            Message::InstallSnapshot { last_index, last_term, offset, done, data: r.bytes()?.to_vec() }
        }
        7 => Message::InstallSnapshotResponse { last_index: r.varint()?, next_offset: r.varint()? },
        t => return Err(format!("unknown message tag {t}")),
    })
}

pub fn encode_envelope(env: &Envelope) -> Vec<u8> {
    let mut w = Writer::default();
    w.varint(env.from);
    w.varint(env.to);
    w.varint(env.term);
    encode_message(&mut w, &env.msg);
    w.buf
}

pub fn decode_envelope(data: &[u8]) -> Result<Envelope, String> {
    let mut r = Reader::new(data);
    let (from, to, term) = (r.varint()?, r.varint()?, r.varint()?);
    let msg = decode_message(&mut r)?;
    if r.remaining() != 0 {
        return Err(format!("{} bytes left over after a message", r.remaining()));
    }
    Ok(Envelope { from, to, term, msg })
}

/// Append `env` to `out` as one peer frame.
pub fn frame_envelope(env: &Envelope, out: &mut Vec<u8>) {
    let body = encode_envelope(env);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples() -> Vec<Envelope> {
        let put = Command::Put { key: "k".into(), value: "v\n\u{e9}".into() };
        let entries = vec![
            Entry { index: 7, term: 2, payload: Payload::Noop },
            Entry { index: 8, term: 2, payload: Payload::Cmd { client: u64::MAX, seq: 3, cmd: put, time: 99 } },
            Entry {
                index: 9,
                term: 3,
                payload: Payload::Cmd { client: 1, seq: 0, cmd: Command::Get { key: "".into() }, time: 0 },
            },
            Entry {
                index: 10,
                term: 3,
                payload: Payload::Cmd { client: 1, seq: 1, cmd: Command::Delete { key: "x".into() }, time: 1 },
            },
            Entry {
                index: 11,
                term: 3,
                payload: Payload::Config { members: [(1, "a:1".to_string()), (9, String::new())].into() },
            },
        ];
        let msgs = vec![
            Message::RequestVote { last_log_index: 5, last_log_term: 1 },
            Message::RequestVoteResponse { granted: true },
            Message::PreVote { last_log_index: 0, last_log_term: 0 },
            Message::PreVoteResponse { granted: false },
            Message::AppendEntries { prev_log_index: 6, prev_log_term: 2, entries, leader_commit: 6, read_round: 4 },
            Message::AppendEntriesResponse { success: false, match_index: 3, read_round: 0 },
            Message::InstallSnapshot {
                last_index: 40,
                last_term: 3,
                offset: 1 << 20,
                data: (0..=255).collect(),
                done: true,
            },
            Message::InstallSnapshotResponse { last_index: 40, next_offset: 12 },
        ];
        msgs.into_iter().map(|msg| Envelope { from: 1, to: 300, term: 1 << 40, msg }).collect()
    }

    #[test]
    fn every_message_round_trips() {
        for env in samples() {
            assert_eq!(decode_envelope(&encode_envelope(&env)).unwrap(), env);
        }
    }

    #[test]
    fn damaged_messages_are_errors_not_panics() {
        for env in samples() {
            let bytes = encode_envelope(&env);
            for cut in 0..bytes.len() {
                assert!(decode_envelope(&bytes[..cut]).is_err(), "{:?} cut at {cut} was accepted", env.msg);
            }
            let mut longer = bytes.clone();
            longer.push(0);
            assert!(decode_envelope(&longer).is_err());
        }
        assert!(decode_envelope(&[1, 2, 3, 200]).is_err());
    }

    #[test]
    fn binary_is_much_smaller_than_json() {
        let env = &samples()[6]; // A 256-byte snapshot chunk.
        let json = serde_json::to_vec(env).unwrap().len();
        let binary = encode_envelope(env).len();
        assert!(binary * 3 < json * 2, "binary {binary} bytes, JSON {json}");
    }
}
