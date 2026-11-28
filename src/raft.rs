//! The Raft consensus algorithm, as a pure state machine.
//!
//! A `RaftNode` does no I/O of its own. Time passes only when someone calls
//! `tick()`, messages arrive only when someone calls `step()`, and messages leave
//! only when someone calls `take_messages()`. Because of that, the exact same code
//! runs inside the deterministic simulator (Phases 2 to 4) and the real TCP
//! cluster (Phase 5).

use crate::kv::{Command, KvStore};
use crate::storage::{Disk, HardState};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub type NodeId = u64;
pub type Term = u64;
pub type Index = u64;

/// Most entries a leader puts in one AppendEntries message.
const MAX_BATCH: usize = 64;
/// Most key and value bytes in one AppendEntries message (one entry always
/// goes, however big), so a message stays well inside a peer's frame limit.
const MAX_BATCH_BYTES: usize = 1 << 20;

/// Roughly how many bytes an entry adds to a message.
fn entry_size(e: &Entry) -> usize {
    let cmd = match &e.payload {
        Payload::Noop => return 32,
        Payload::Config { members } => return 32 + members.values().map(|a| a.len() + 16).sum::<usize>(),
        Payload::Cmd { cmd, .. } => cmd,
    };
    64 + match cmd {
        Command::Put { key, value } => key.len() + value.len(),
        Command::Get { key } | Command::Delete { key } => key.len(),
    }
}

/// A snapshot goes to a follower one chunk at a time: the next chunk is sent
/// when the follower answers the last one. If no answer comes for this many
/// ticks (a chunk or its answer was lost), the leader sends the chunk the
/// follower last asked for again. About a second with 10 ms ticks.
const SNAPSHOT_RETRY_TICKS: u64 = 100;

/// What a log entry carries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// Written by every new leader at the start of its term. Committing it also
    /// commits everything before it, from earlier terms.
    Noop,
    /// A client's command. client and seq identify the request so a repeat
    /// of it is answered without running it twice. `time` is the leader's
    /// clock when it accepted the command (ms; 0 if none), used to expire
    /// unused client sessions the same way on every node.
    Cmd {
        client: u64,
        seq: u64,
        cmd: Command,
        #[serde(default)]
        time: u64,
    },
    /// The cluster's members from now on (voters, with their addresses).
    /// A node goes by the latest one in its log as soon as it has it, whether
    /// or not it's committed yet (dissertation 4.1).
    Config { members: BTreeMap<NodeId, String> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub index: Index,
    pub term: Term,
    pub payload: Payload,
}

/// A copy of the whole key-value map as of one log index. It stands in for every
/// log entry up to and including that index, so those entries can be thrown away.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub last_index: Index,
    pub last_term: Term,
    /// The `KvStore` (data and client sessions), from `KvStore::encode` (or
    /// JSON, in snapshots written by older versions).
    pub data: Vec<u8>,
}

/// The messages nodes send each other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// "Please vote for me." Sent by a candidate.
    RequestVote {
        last_log_index: Index,
        last_log_term: Term,
    },
    RequestVoteResponse {
        granted: bool,
    },
    /// "Would you vote for me if I stood?" Sent before a real election, with
    /// the term the sender would stand in, which it has not taken yet. Asking
    /// changes nothing on either side, so a node cut off from the cluster can
    /// ask all it likes without pushing terms up (pre-vote, dissertation 9.6).
    PreVote {
        last_log_index: Index,
        last_log_term: Term,
    },
    /// A yes comes back with the term that was asked about; a no with the
    /// answerer's own term.
    PreVoteResponse {
        granted: bool,
    },
    /// "Here are log entries that come after (prev_log_index, prev_log_term)."
    /// With no entries, it's a heartbeat: "I'm still the leader."
    AppendEntries {
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
        /// The leader's latest ReadIndex round (see `RaftNode::read`), echoed
        /// back in the response.
        #[serde(default)]
        read_round: u64,
    },
    /// On success, `match_index` is the last index the follower now shares
    /// with the leader. On failure, it's a hint about where to retry from.
    AppendEntriesResponse {
        success: bool,
        match_index: Index,
        /// The `read_round` of the AppendEntries this answers (0 otherwise).
        /// Answering round r says "you were still my leader when you sent
        /// round r", which is what confirms the reads waiting on it.
        #[serde(default)]
        read_round: u64,
    },
    /// "You're so far behind that the entries you need are gone. Here's the
    /// whole map instead", one chunk at a time: `data` is the snapshot's bytes
    /// from `offset` on, and `done` marks the last chunk. Each chunk is
    /// answered with an `InstallSnapshotResponse`, the last one (once the
    /// snapshot is installed) with an `AppendEntriesResponse`.
    InstallSnapshot {
        last_index: Index,
        last_term: Term,
        offset: u64,
        #[serde(with = "crate::codec::base64_bytes")]
        data: Vec<u8>,
        done: bool,
    },
    /// "For the snapshot up to `last_index`, send me the bytes from
    /// `next_offset` on." After a lost or out-of-order chunk, or a restart,
    /// that may be an earlier offset than the leader expects (0: start over).
    InstallSnapshotResponse {
        last_index: Index,
        next_offset: u64,
    },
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
    /// Asking whether it could win an election, before starting one (pre-vote).
    PreCandidate,
    Candidate,
    Leader,
}

/// A committed entry that this node has just applied to its key-value map.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub index: Index,
    pub term: Term,
    pub payload: Payload,
    /// What the map returned (see `KvStore::apply`). `None` for a `Noop`.
    pub result: Option<String>,
    /// The command was not run: its client had already sent a newer request
    /// (see `KvStore::apply_checked`). `result` is `None`.
    pub superseded: bool,
}

/// How a read handed to `RaftNode::read` ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadOutcome {
    /// The value, read once this node was sure it was still the leader and
    /// had applied everything committed when the read arrived.
    Value(Option<String>),
    /// This node stopped being the leader first: ask the new one.
    NotLeader,
}

/// A finished read, with the `ctx` the caller gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadDone {
    pub ctx: u64,
    pub outcome: ReadOutcome,
}

/// A membership change, one server at a time (dissertation 4.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfChange {
    /// Add a voter. It first catches up as a non-voting learner.
    Add {
        id: NodeId,
        addr: String,
    },
    Remove {
        id: NodeId,
    },
}

/// A snapshot on its way to one follower.
struct SnapshotSend {
    /// The snapshot being sent. A transfer keeps the snapshot it started
    /// with even if the leader takes a newer one meanwhile, so it always
    /// finishes; the follower gets the newer one next if it still needs it.
    snap: Arc<Snapshot>,
    /// Where the last chunk sent started.
    offset: u64,
    /// When it was sent (in ticks).
    sent_at: u64,
}

/// A read waiting for its leadership check and for the map to catch up.
struct PendingRead {
    ctx: u64,
    key: String,
    /// The commit index when it arrived, or `None` if this leader hadn't
    /// committed an entry of its own term yet (then it's taken once it has).
    index: Option<Index>,
    /// The last index in this leader's log when it arrived. The read also
    /// waits for that to be applied, so it sees every write the leader had
    /// taken before it (even ones not committed yet), such as an earlier
    /// write pipelined on the same connection.
    after: Index,
    /// The heartbeat round that confirms it.
    round: u64,
    acks: BTreeSet<NodeId>,
    confirmed: bool,
}

/// Deliberate bugs, for proving that the simulator's checks catch real
/// safety violations. TESTING ONLY: all are off by default.
#[derive(Clone, Debug, Default)]
pub struct Bugs {
    /// Break the one-vote-per-term rule.
    pub vote_twice: bool,
    /// Accept entries without checking that the follower's log matches the
    /// leader's at `prev_log_index`.
    pub skip_log_check: bool,
    /// Answer reads straight from whichever node gets them, without going
    /// through the log. (Used by the server layer, not by `RaftNode` itself.)
    pub stale_reads: bool,
    /// When a snapshot arrives from the leader, keep the old map instead of
    /// loading the snapshot's.
    pub ignore_snapshot_data: bool,
    /// Take every snapshot chunk as the next one, without checking its offset
    /// or which snapshot it belongs to, so a lost, repeated or out-of-order
    /// chunk corrupts the snapshot.
    pub snapshot_chunks_unchecked: bool,
    /// Let messages out without syncing the disk first, so a node can promise
    /// something (a vote, a stored entry) that a crash then makes it forget.
    pub send_before_sync: bool,
    /// Grant pre-votes even while still hearing from a leader, so a node that
    /// rejoins after being cut off can depose a healthy leader.
    pub pre_vote_ignores_leader: bool,
    /// Answer ReadIndex reads without confirming leadership with a majority,
    /// so a deposed leader that doesn't know it yet serves stale values.
    pub read_index_skips_quorum: bool,
    /// Answer an AppendEntries from an old term with that message's read
    /// round, so a leader elected again later can take the answer for one to
    /// its new rounds and confirm a read without a majority hearing of it.
    pub echo_stale_read_round: bool,
    /// Let a leader start a membership change while an earlier one is still
    /// uncommitted.
    pub config_changes_overlap: bool,
    /// Go by the latest committed config instead of the latest one in the log.
    pub config_on_commit: bool,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// Every node in the cluster, including this one. Used until a
    /// membership change replaces it (see `Payload::Config`).
    pub nodes: Vec<NodeId>,
    /// Addresses of those nodes, if known, for the first membership change
    /// to write into the log. (Raft itself never uses them.)
    pub addrs: BTreeMap<NodeId, String>,
    /// A follower that hears nothing from a leader for a random number of
    /// ticks in this range (inclusive) starts an election.
    pub election_timeout: (u64, u64),
    /// How often, in ticks, a leader sends heartbeats.
    pub heartbeat_interval: u64,
    /// Seed for this node's random election timeouts.
    pub seed: u64,
    /// Take a snapshot (and drop the log entries it covers) once this many
    /// entries have been applied since the last one. `u64::MAX`: never.
    pub snapshot_every: u64,
    /// Forget a client's session (what stops its retries running twice) once
    /// it has gone unused this long, in the leader-clock milliseconds that
    /// `propose_at` writes into the log. `None`: never.
    pub session_ttl: Option<u64>,
    /// Ask for pre-votes before starting an election.
    pub pre_vote: bool,
    /// A leader that hasn't heard from a majority for an election timeout
    /// steps down (check-quorum, dissertation 6.2).
    pub check_quorum: bool,
    /// Most snapshot bytes in one InstallSnapshot message.
    pub snapshot_chunk: usize,
    pub bugs: Bugs,
}

impl Config {
    /// Defaults assume one tick is about 10 ms: elections after 150 to 300 ms
    /// of silence, heartbeats every 50 ms.
    pub fn new(id: NodeId, nodes: Vec<NodeId>, seed: u64) -> Self {
        Config {
            id,
            nodes,
            addrs: BTreeMap::new(),
            election_timeout: (15, 30),
            heartbeat_interval: 5,
            seed,
            snapshot_every: 10_000,
            session_ttl: Some(60 * 60 * 1000),
            pre_vote: true,
            check_quorum: true,
            snapshot_chunk: 1 << 20,
            bugs: Bugs::default(),
        }
    }
}

/// One member of a Raft cluster.
pub struct RaftNode {
    cfg: Config,
    /// Everyone this node sends to: the other members, plus (on a leader)
    /// learners catching up.
    peers: Vec<NodeId>,
    /// The cluster's members (voters), from the latest config this node has.
    members: BTreeMap<NodeId, String>,
    voters: BTreeSet<NodeId>,
    /// Index of the log entry that config came from (0: older than the log).
    config_index: Index,
    /// Leader only: nodes being added, catching up before they vote.
    learners: BTreeMap<NodeId, String>,
    disk: Box<dyn Disk + Send>,
    hs: HardState,
    /// The latest snapshot: everything up to `snapshot.last_index`.
    snapshot: Arc<Snapshot>,
    /// The log after the snapshot. `log[i]` holds index `snapshot.last_index + i + 1`.
    log: Vec<Entry>,
    /// Set when a snapshot from the leader replaces our state (for the simulator).
    installed: Option<Index>,
    role: Role,
    leader: Option<NodeId>,
    /// Highest index known to be stored on a majority. Never goes backwards.
    commit_index: Index,
    /// Highest index applied to `kv`. Always <= `commit_index`.
    last_applied: Index,
    kv: KvStore,
    election_elapsed: u64,
    election_deadline: u64,
    heartbeat_elapsed: u64,
    votes: BTreeSet<NodeId>,
    /// Leader only: peers heard from since the last check-quorum round, and
    /// ticks since that round started.
    recent_active: BTreeSet<NodeId>,
    quorum_elapsed: u64,
    // Leader only, reset on every election win:
    /// Next index to send to each follower.
    next_index: BTreeMap<NodeId, Index>,
    /// Highest index known to be on each follower.
    match_index: BTreeMap<NodeId, Index>,
    /// Highest index already sent to each follower (lets new entries stream
    /// out without resending everything that's still in flight).
    sent_index: BTreeMap<NodeId, Index>,
    /// Followers with a snapshot on its way to them.
    snapshot_in_flight: BTreeMap<NodeId, SnapshotSend>,
    /// Follower only: the snapshot being received, as (last index, last term,
    /// the bytes so far). Kept in memory only; a restart starts it over.
    incoming: Option<(Index, Term, Vec<u8>)>,
    /// Ticks since this node started (a clock for the retry above).
    ticks: u64,
    /// New entries were proposed and need to go out.
    pending_broadcast: bool,
    /// Highest log index known to be safely on this node's disk (fsynced).
    /// A leader only counts its own copy of an entry towards a majority once
    /// the entry is durable; otherwise a crash could lose a committed entry.
    durable: Index,
    rng: ChaCha8Rng,
    outbox: Vec<Envelope>,
    applied: Vec<Applied>,
    /// Leader only: reads waiting to be answered, oldest first.
    reads: Vec<PendingRead>,
    /// Leader only: the latest heartbeat round started for reads.
    read_round: u64,
    /// A read is waiting for the next round to start.
    read_round_wanted: bool,
    /// The `read_round` of the message being handled, for its response.
    echo_round: u64,
    /// Reads finished (or failed) since the last `take_reads`.
    reads_done: Vec<ReadDone>,
}

impl RaftNode {
    /// Start a node (or restart it after a crash) from whatever is on its disk.
    /// The key-value map starts from the snapshot (if any) and the rest is
    /// rebuilt by re-applying entries as they're (re)learned to be committed.
    pub fn new(cfg: Config, mut disk: Box<dyn Disk + Send>) -> Self {
        let (hs, snapshot, log) = disk.load();
        let snapshot = Arc::new(snapshot.unwrap_or_default());
        let mut kv = if snapshot.data.is_empty() {
            KvStore::new()
        } else {
            KvStore::decode(&snapshot.data).unwrap_or_else(|e| panic!("snapshot on disk is damaged: {e}"))
        };
        kv.prepare(cfg.session_ttl);
        let rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let durable = log.last().map_or(snapshot.last_index, |e| e.index);
        let applied = snapshot.last_index;
        let mut node = RaftNode {
            cfg,
            peers: Vec::new(),
            members: BTreeMap::new(),
            voters: BTreeSet::new(),
            config_index: 0,
            learners: BTreeMap::new(),
            disk,
            hs,
            snapshot,
            log,
            installed: None,
            role: Role::Follower,
            leader: None,
            commit_index: applied,
            last_applied: applied,
            kv,
            election_elapsed: 0,
            election_deadline: 0,
            heartbeat_elapsed: 0,
            votes: BTreeSet::new(),
            recent_active: BTreeSet::new(),
            quorum_elapsed: 0,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            sent_index: BTreeMap::new(),
            snapshot_in_flight: BTreeMap::new(),
            incoming: None,
            ticks: 0,
            pending_broadcast: false,
            durable,
            rng,
            outbox: Vec::new(),
            applied: Vec::new(),
            reads: Vec::new(),
            read_round: 0,
            read_round_wanted: false,
            echo_round: 0,
            reads_done: Vec::new(),
        };
        node.reset_election_timer();
        node.refresh_config();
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

    pub fn last_applied(&self) -> Index {
        self.last_applied
    }

    pub fn kv(&self) -> &KvStore {
        &self.kv
    }

    pub fn last_index(&self) -> Index {
        self.log.last().map_or(self.snapshot.last_index, |e| e.index)
    }

    pub fn last_term(&self) -> Term {
        self.log.last().map_or(self.snapshot.last_term, |e| e.term)
    }

    /// Index of the latest snapshot (0 if none). Entries up to it are gone.
    pub fn snapshot_index(&self) -> Index {
        self.snapshot.last_index
    }

    /// Number of entries still kept in the log (after the snapshot).
    pub fn log_len(&self) -> usize {
        self.log.len()
    }

    /// An entry still in the log (not yet folded into a snapshot).
    pub fn entry(&self, index: Index) -> Option<&Entry> {
        if index <= self.snapshot.last_index {
            return None;
        }
        self.log.get((index - self.snapshot.last_index - 1) as usize)
    }

    /// The term of the entry at `index`, or `None` if we don't have it (or it
    /// was folded into a snapshot). The snapshot's own last index still has a
    /// known term; with no snapshot that's index 0, term 0.
    fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.snapshot.last_index {
            Some(self.snapshot.last_term)
        } else {
            self.entry(index).map(|e| e.term)
        }
    }

    /// How many votes (or copies) make a majority.
    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// How many of `nodes` are voters, plus this node if it is one and
    /// `with_self`.
    fn voters_in(&self, nodes: &BTreeSet<NodeId>, with_self: bool) -> usize {
        let me = with_self && self.voters.contains(&self.cfg.id) && !nodes.contains(&self.cfg.id);
        nodes.iter().filter(|n| self.voters.contains(n)).count() + me as usize
    }

    pub fn is_voter(&self) -> bool {
        self.voters.contains(&self.cfg.id)
    }

    /// The cluster's members (voters) by this node's latest config, with
    /// their addresses.
    pub fn members(&self) -> &BTreeMap<NodeId, String> {
        &self.members
    }

    /// Leader only: nodes being added that are still catching up.
    pub fn learners(&self) -> &BTreeMap<NodeId, String> {
        &self.learners
    }

    /// The latest config if it's committed (no change is in progress).
    pub fn committed_members(&self) -> Option<&BTreeMap<NodeId, String>> {
        (self.config_index <= self.commit_index).then_some(&self.members)
    }

    /// Everyone this node sends messages to, with their addresses if known.
    pub fn peer_addrs(&self) -> Vec<(NodeId, String)> {
        let addr = |p: &NodeId| {
            self.members.get(p).or_else(|| self.learners.get(p)).or_else(|| self.cfg.addrs.get(p)).cloned()
        };
        self.peers.iter().map(|p| (*p, addr(p).unwrap_or_default())).collect()
    }

    /// The config this node should go by: the latest in its log, or else
    /// the one last applied to the map (it came with a snapshot), or else
    /// the one it was started with.
    fn latest_config(&self) -> (Index, BTreeMap<NodeId, String>) {
        let limit = if self.cfg.bugs.config_on_commit { self.commit_index } else { Index::MAX };
        for e in self.log.iter().rev() {
            if let Payload::Config { members } = &e.payload {
                if e.index <= limit {
                    return (e.index, members.clone());
                }
            }
        }
        if let Some(m) = self.kv.members() {
            return (0, m.clone());
        }
        let addr = |n: &NodeId| self.cfg.addrs.get(n).cloned().unwrap_or_default();
        (0, self.cfg.nodes.iter().map(|n| (*n, addr(n))).collect())
    }

    /// Pick up the latest config after the log (or the map) changed.
    fn refresh_config(&mut self) {
        let (index, members) = self.latest_config();
        self.config_index = index;
        self.voters = members.keys().copied().collect();
        self.members = members;
        let voters = &self.voters;
        self.learners.retain(|id, _| !voters.contains(id));
        self.refresh_peers();
    }

    fn refresh_peers(&mut self) {
        let me = self.cfg.id;
        let peers: BTreeSet<NodeId> =
            self.members.keys().chain(self.learners.keys()).copied().filter(|&n| n != me).collect();
        if self.role == Role::Leader {
            let last = self.last_index();
            for &p in &peers {
                if let std::collections::btree_map::Entry::Vacant(e) = self.next_index.entry(p) {
                    e.insert(last + 1);
                    self.match_index.insert(p, 0);
                    self.sent_index.insert(p, last);
                }
            }
        }
        self.next_index.retain(|p, _| peers.contains(p));
        self.match_index.retain(|p, _| peers.contains(p));
        self.sent_index.retain(|p, _| peers.contains(p));
        self.snapshot_in_flight.retain(|p, _| peers.contains(p));
        self.peers = peers.into_iter().collect();
    }

    /// Ask for a membership change. Only the leader accepts one. Adding a node
    /// makes it a learner first: it gets the log but doesn't vote, and once
    /// it has caught up the leader writes the new config. Removing one writes
    /// the new config at once. Either way the change is done when a config
    /// with (or without) the node is committed (see `committed_members`).
    ///
    /// Refused while another change is still uncommitted (one at a time), and
    /// until this leader has committed an entry of its own term (without that,
    /// a change could overlap one from an earlier leader that it doesn't know
    /// was dropped).
    pub fn propose_change(&mut self, change: ConfChange) -> Result<(), String> {
        if self.role != Role::Leader {
            return Err("not the leader".into());
        }
        match change {
            ConfChange::Add { id, addr } => {
                if !self.voters.contains(&id) {
                    self.learners.insert(id, addr);
                    self.refresh_peers();
                    self.maybe_promote();
                }
                Ok(())
            }
            ConfChange::Remove { id } => {
                self.learners.remove(&id);
                if !self.voters.contains(&id) {
                    self.refresh_peers();
                    return Ok(());
                }
                if self.voters.len() == 1 {
                    return Err("can't remove the last member".into());
                }
                self.can_change()?;
                let mut members = self.members.clone();
                members.remove(&id);
                self.append_own(Payload::Config { members });
                Ok(())
            }
        }
    }

    fn can_change(&self) -> Result<(), String> {
        if self.term_at(self.commit_index) != Some(self.hs.term) {
            return Err("the leader hasn't committed an entry of its term yet; retry".into());
        }
        if self.config_index > self.commit_index && !self.cfg.bugs.config_changes_overlap {
            return Err("another membership change is in progress; retry".into());
        }
        Ok(())
    }

    /// Leader: a learner that has caught up (it has everything committed)
    /// becomes a voter, if no other change is in progress.
    fn maybe_promote(&mut self) {
        if self.role != Role::Leader || self.learners.is_empty() || self.can_change().is_err() {
            return;
        }
        let ready =
            self.learners.iter().find(|(id, _)| self.match_index.get(id).is_some_and(|&m| m >= self.commit_index));
        if let Some((&id, addr)) = ready {
            let mut members = self.members.clone();
            members.insert(id, addr.clone());
            self.append_own(Payload::Config { members });
        }
    }

    /// A leader that isn't in the config any more leads until that config is
    /// committed (so the change itself gets done), then steps down.
    fn step_down_if_removed(&mut self) {
        if self.role == Role::Leader && !self.is_voter() && self.config_index <= self.commit_index {
            let term = self.hs.term;
            self.become_follower(term, None);
        }
    }

    /// Ask the cluster to run a command. Only the leader accepts proposals.
    /// Returns where the command landed in the log; it takes effect once
    /// that entry is committed and shows up in `take_applied()`.
    /// `client` and `seq` identify the request (see `KvStore::apply_once`).
    pub fn propose(&mut self, client: u64, seq: u64, cmd: Command) -> Option<(Index, Term)> {
        self.propose_at(client, seq, cmd, 0)
    }

    /// `propose`, stamping the entry with the caller's clock (ms), which is
    /// what client sessions expire by.
    pub fn propose_at(&mut self, client: u64, seq: u64, cmd: Command, time: u64) -> Option<(Index, Term)> {
        if self.role != Role::Leader {
            return None;
        }
        let index = self.append_own(Payload::Cmd { client, seq, cmd, time });
        Some((index, self.hs.term))
    }

    /// Read `key` without writing to the log (ReadIndex, dissertation 6.4).
    /// Only the leader accepts reads; returns false otherwise. The answer
    /// comes out of `take_reads` with the same `ctx`, once
    ///
    /// 1. this leader has committed an entry of its own term (so its commit
    ///    index covers everything committed before it was elected),
    /// 2. a majority has answered a heartbeat sent after the read arrived (so
    ///    no newer leader can have committed anything yet), and
    /// 3. it has applied everything up to the commit index the read saw, and
    ///    every entry already in its log (so a read never misses a write that
    ///    reached the leader before it).
    ///
    /// Reads that arrive together share one heartbeat round.
    pub fn read(&mut self, ctx: u64, key: String) -> bool {
        if self.role != Role::Leader {
            return false;
        }
        let index = (self.term_at(self.commit_index) == Some(self.hs.term)).then_some(self.commit_index);
        let after = self.last_index();
        let round = self.read_round + 1;
        let mut read = PendingRead { ctx, key, index, after, round, acks: BTreeSet::new(), confirmed: false };
        if self.cfg.bugs.read_index_skips_quorum || (self.is_voter() && self.quorum() == 1) {
            read.confirmed = true;
        } else {
            self.read_round_wanted = true;
        }
        self.reads.push(read);
        self.finish_reads();
        true
    }

    /// Reads finished since the last call: answered, or failed because this
    /// node stopped being the leader.
    pub fn take_reads(&mut self) -> Vec<ReadDone> {
        std::mem::take(&mut self.reads_done)
    }

    /// Answer every read that is now safe to answer, in order of arrival.
    fn finish_reads(&mut self) {
        if self.role != Role::Leader {
            for r in self.reads.drain(..) {
                self.reads_done.push(ReadDone { ctx: r.ctx, outcome: ReadOutcome::NotLeader });
            }
            return;
        }
        let own_term_committed = self.term_at(self.commit_index) == Some(self.hs.term);
        for r in &mut self.reads {
            if r.index.is_none() && own_term_committed {
                r.index = Some(self.commit_index);
            }
        }
        while let Some(r) = self.reads.first() {
            let ready = r.confirmed && r.index.is_some_and(|i| self.last_applied >= i.max(r.after));
            if !ready {
                break;
            }
            let r = self.reads.remove(0);
            let value = self.kv.get(&r.key).cloned();
            self.reads_done.push(ReadDone { ctx: r.ctx, outcome: ReadOutcome::Value(value) });
        }
    }

    /// `peer` answered an AppendEntries from round `round` of this term.
    fn ack_reads(&mut self, peer: NodeId, round: u64) {
        let quorum = self.quorum();
        let mut reads = std::mem::take(&mut self.reads);
        for r in &mut reads {
            if !r.confirmed && r.round <= round {
                r.acks.insert(peer);
                if self.voters_in(&r.acks, true) >= quorum {
                    r.confirmed = true;
                }
            }
        }
        self.reads = reads;
        self.finish_reads();
    }

    /// Messages this node wants to send. The disk is synced (fsynced) first, so
    /// nothing leaves the node before the state it depends on is durable. Call
    /// this before `take_applied` and before answering any client.
    pub fn take_messages(&mut self) -> Vec<Envelope> {
        if self.read_round_wanted && self.role == Role::Leader {
            // One heartbeat to everyone confirms every read that's waiting.
            self.read_round_wanted = false;
            self.pending_broadcast = false;
            self.read_round += 1;
            self.heartbeat_elapsed = 0;
            self.broadcast_append();
        }
        if self.pending_broadcast {
            self.pending_broadcast = false;
            if self.role == Role::Leader {
                for p in self.peers.clone() {
                    self.send_new_entries(p);
                }
            }
        }
        if !self.cfg.bugs.send_before_sync {
            self.disk.sync();
        }
        self.durable = self.last_index();
        self.maybe_commit(); // Our own copies just became durable.
        std::mem::take(&mut self.outbox)
    }

    /// Entries committed and applied since the last call, in log order.
    pub fn take_applied(&mut self) -> Vec<Applied> {
        std::mem::take(&mut self.applied)
    }

    /// If a snapshot from the leader replaced this node's state since the last
    /// call, the index it covers. Entries up to it are never reported by
    /// `take_applied`; the next applied entry follows it.
    pub fn take_snapshot_installed(&mut self) -> Option<Index> {
        self.installed.take()
    }

    /// Advance this node's clock by one tick.
    pub fn tick(&mut self) {
        self.ticks += 1;
        match self.role {
            Role::Leader => {
                if self.cfg.check_quorum {
                    self.quorum_elapsed += 1;
                    if self.quorum_elapsed >= self.cfg.election_timeout.1 {
                        self.quorum_elapsed = 0;
                        let recent = std::mem::take(&mut self.recent_active);
                        if self.voters_in(&recent, true) < self.quorum() {
                            // Cut off from most of the cluster: another leader may
                            // well be serving it by now. Stop acting as leader.
                            let term = self.hs.term;
                            self.become_follower(term, None);
                            self.finish_reads();
                            return;
                        }
                    }
                }
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append();
                }
                self.maybe_promote();
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                self.election_elapsed += 1;
                // Only members stand for election, and a node whose removal
                // isn't committed yet: it may hold the only copy of that
                // change, so the others may need it to lead until it commits.
                // (It counts only the new config's votes, never its own.)
                let may_stand = self.is_voter() || self.config_index > self.commit_index;
                if self.election_elapsed >= self.election_deadline && may_stand {
                    if self.cfg.pre_vote {
                        self.pre_campaign();
                    } else {
                        self.campaign();
                    }
                }
            }
        }
    }

    /// Handle one incoming message.
    pub fn step(&mut self, env: Envelope) {
        if env.to != self.cfg.id {
            return;
        }
        self.echo_round = match env.msg {
            Message::AppendEntries { read_round, .. } => read_round,
            _ => 0,
        };
        self.step_inner(env);
        if self.role != Role::Leader && !self.reads.is_empty() {
            self.finish_reads();
        }
    }

    fn step_inner(&mut self, env: Envelope) {
        // A pre-vote request carries a term nobody has taken yet, and a yes to
        // one carries the term asked about: neither moves anyone's term.
        let pre_vote = match env.msg {
            Message::PreVote { .. } => true,
            Message::PreVoteResponse { granted } => granted,
            _ => false,
        };
        if self.role == Role::Leader && env.term == self.hs.term {
            self.recent_active.insert(env.from);
        }
        // A vote request while we're hearing from a leader is turned down
        // without taking its term (dissertation 4.2.3). A node that was
        // removed and doesn't know it keeps asking; without this, it would
        // push up the term of any member whose config is old enough to still
        // list it, and through that member depose the leader again and again.
        // With no leader around it's handled as usual.
        let leader_active =
            self.role == Role::Leader || (self.leader.is_some() && self.election_elapsed < self.cfg.election_timeout.0);
        // (Pre-votes don't move terms; `handle_pre_vote` checks the same thing.)
        if leader_active && matches!(env.msg, Message::RequestVote { .. }) {
            return self.send(env.from, Message::RequestVoteResponse { granted: false });
        }
        // Rule 1: anyone with a newer term wins. Adopt it and become a follower.
        if env.term > self.hs.term && !pre_vote {
            let leader = match env.msg {
                Message::AppendEntries { .. } | Message::InstallSnapshot { .. } => Some(env.from),
                _ => None,
            };
            self.become_follower(env.term, leader);
        }
        // Rule 2: ignore messages from old terms, but tell the sender the
        // current term so it steps down.
        if env.term < self.hs.term {
            // Never echo the read round of an old term's heartbeat. Rounds start
            // again at 0 each time a node becomes leader, so if the sender has
            // since been elected again, this answer (carrying our current term)
            // would look like an answer to one of its new rounds, and confirm
            // reads that arrived after we sent it.
            let read_round = if self.cfg.bugs.echo_stale_read_round { self.echo_round } else { 0 };
            match env.msg {
                Message::RequestVote { .. } => self.send(env.from, Message::RequestVoteResponse { granted: false }),
                Message::PreVote { .. } => self.send(env.from, Message::PreVoteResponse { granted: false }),
                Message::AppendEntries { .. } | Message::InstallSnapshot { .. } => {
                    self.send(env.from, Message::AppendEntriesResponse { success: false, match_index: 0, read_round })
                }
                _ => {}
            }
            return;
        }
        match env.msg {
            Message::RequestVote { last_log_index, last_log_term } => {
                self.handle_request_vote(env.from, last_log_index, last_log_term)
            }
            Message::PreVote { last_log_index, last_log_term } => {
                self.handle_pre_vote(env.from, env.term, last_log_index, last_log_term)
            }
            Message::PreVoteResponse { granted } => {
                if self.role == Role::PreCandidate && granted && env.term == self.hs.term + 1 {
                    self.votes.insert(env.from);
                    if self.voters_in(&self.votes, false) >= self.quorum() {
                        self.campaign();
                    }
                }
            }
            Message::RequestVoteResponse { granted } => {
                if self.role == Role::Candidate && granted {
                    self.votes.insert(env.from);
                    if self.voters_in(&self.votes, false) >= self.quorum() {
                        self.become_leader();
                    }
                }
            }
            Message::AppendEntries { prev_log_index, prev_log_term, entries, leader_commit, .. } => {
                self.handle_append_entries(env.from, prev_log_index, prev_log_term, entries, leader_commit)
            }
            Message::AppendEntriesResponse { success, match_index, read_round } => {
                if self.role == Role::Leader && read_round > 0 {
                    self.ack_reads(env.from, read_round);
                }
                self.handle_append_response(env.from, success, match_index)
            }
            Message::InstallSnapshot { last_index, last_term, offset, data, done } => {
                self.handle_install_snapshot(env.from, last_index, last_term, offset, data, done)
            }
            Message::InstallSnapshotResponse { last_index, next_offset } => {
                self.handle_snapshot_response(env.from, last_index, next_offset)
            }
        }
    }

    // ----- Elections ------------------------------------------------------

    /// Nobody has heard from a leader in a while: stand for election.
    fn campaign(&mut self) {
        self.hs = HardState { term: self.hs.term + 1, voted_for: Some(self.cfg.id) };
        self.disk.save_hard_state(&self.hs);
        self.role = Role::Candidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id);
        self.reset_election_timer();
        if self.voters_in(&self.votes, false) >= self.quorum() {
            self.become_leader();
            return;
        }
        let (last_log_index, last_log_term) = (self.last_index(), self.last_term());
        for p in self.peers.clone() {
            self.send(p, Message::RequestVote { last_log_index, last_log_term });
        }
    }

    /// Election timeout with pre-vote on: first ask whether we could win.
    /// Nothing durable changes (no new term, no vote), so a node that can't
    /// reach a majority just keeps asking, harmlessly.
    fn pre_campaign(&mut self) {
        self.role = Role::PreCandidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id);
        self.reset_election_timer();
        if self.voters_in(&self.votes, false) >= self.quorum() {
            return self.campaign();
        }
        let (last_log_index, last_log_term) = (self.last_index(), self.last_term());
        let term = self.hs.term + 1;
        for p in self.peers.clone() {
            self.send_at(term, p, Message::PreVote { last_log_index, last_log_term });
        }
    }

    /// Would we vote for this candidate in `term`? Only if its log is at least
    /// as up to date as ours, and we haven't heard from a leader within the
    /// shortest election timeout (if we have, the cluster has a working leader
    /// and doesn't need a new one).
    fn handle_pre_vote(&mut self, candidate: NodeId, term: Term, last_log_index: Index, last_log_term: Term) {
        let log_ok = last_log_term > self.last_term()
            || (last_log_term == self.last_term() && last_log_index >= self.last_index());
        let leader_quiet = self.cfg.bugs.pre_vote_ignores_leader
            || (self.role != Role::Leader
                && (self.leader.is_none() || self.election_elapsed >= self.cfg.election_timeout.0));
        let granted = term > self.hs.term && log_ok && leader_quiet;
        if granted {
            self.send_at(term, candidate, Message::PreVoteResponse { granted: true });
        } else {
            self.send(candidate, Message::PreVoteResponse { granted: false });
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
            Some(c) => c == candidate || self.cfg.bugs.vote_twice,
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

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.hs.term {
            self.hs = HardState { term, voted_for: None };
            self.disk.save_hard_state(&self.hs);
        }
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.reset_election_timer();
        if was_leader && !self.learners.is_empty() {
            self.learners.clear(); // Whoever leads next starts any additions over.
            self.refresh_peers();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.cfg.id);
        self.heartbeat_elapsed = 0;
        self.recent_active.clear();
        self.quorum_elapsed = 0;
        self.read_round = 0;
        self.read_round_wanted = false;
        self.snapshot_in_flight.clear();
        let last = self.last_index();
        for &p in &self.peers {
            self.next_index.insert(p, last + 1);
            self.match_index.insert(p, 0);
            self.sent_index.insert(p, last);
        }
        // A leader can only count copies of entries from its own term to decide
        // what's committed, so it starts its term by writing one.
        self.append_own(Payload::Noop);
        self.broadcast_append();
    }

    fn reset_election_timer(&mut self) {
        let (lo, hi) = self.cfg.election_timeout;
        self.election_elapsed = 0;
        self.election_deadline = self.rng.gen_range(lo..=hi);
    }

    // ----- Replication (leader side) -------------------------------------

    /// Append an entry to the leader's own log.
    fn append_own(&mut self, payload: Payload) -> Index {
        let entry = Entry { index: self.last_index() + 1, term: self.hs.term, payload };
        let config = matches!(entry.payload, Payload::Config { .. });
        self.disk.append_entries(std::slice::from_ref(&entry));
        self.log.push(entry);
        if config {
            self.refresh_config();
        }
        self.pending_broadcast = true;
        self.maybe_commit(); // A one-node cluster commits on its own.
        self.last_index()
    }

    /// Heartbeat: send every follower everything from where it's known to be.
    /// This also re-sends anything that was lost.
    fn broadcast_append(&mut self) {
        for p in self.peers.clone() {
            let from = self.next_index[&p];
            self.send_append(p, from);
        }
    }

    /// Stream entries this follower hasn't been sent yet.
    fn send_new_entries(&mut self, peer: NodeId) {
        // Committing can change who we send to (or end our leadership).
        let Some(&sent) = self.sent_index.get(&peer).filter(|_| self.role == Role::Leader) else { return };
        let from = sent + 1;
        if from <= self.last_index() {
            self.send_append(peer, from);
        }
    }

    /// Send `peer` up to MAX_BATCH entries starting at index `from`, or the
    /// snapshot if those entries have already been folded into it.
    fn send_append(&mut self, peer: NodeId, from: Index) {
        if from <= self.snapshot.last_index {
            let (snap, offset) = match self.snapshot_in_flight.get(&peer) {
                // A chunk is on its way; its answer asks for the next one.
                Some(s) if self.ticks - s.sent_at < SNAPSHOT_RETRY_TICKS => return,
                // No answer for a while: send that chunk again.
                Some(s) if s.snap.last_index == self.snapshot.last_index => (s.snap.clone(), s.offset),
                // None yet, or a silent transfer of an older one: start the latest.
                _ => (self.snapshot.clone(), 0),
            };
            let s = self.sent_index.entry(peer).or_insert(0);
            *s = (*s).max(snap.last_index);
            return self.send_snapshot_chunk(peer, snap, offset);
        }
        let prev_log_index = from - 1;
        let prev_log_term = self.term_at(prev_log_index).expect("leader has its own log");
        let skip = (prev_log_index - self.snapshot.last_index) as usize;
        let mut bytes = 0;
        let entries: Vec<Entry> = self
            .log
            .iter()
            .skip(skip)
            .take(MAX_BATCH)
            .take_while(|e| {
                let first = bytes == 0;
                bytes += entry_size(e);
                first || bytes <= MAX_BATCH_BYTES
            })
            .cloned()
            .collect();
        let sent = prev_log_index + entries.len() as Index;
        let s = self.sent_index.entry(peer).or_insert(0);
        *s = (*s).max(sent);
        let leader_commit = self.commit_index;
        let read_round = self.read_round;
        self.send(peer, Message::AppendEntries { prev_log_index, prev_log_term, entries, leader_commit, read_round });
    }

    /// Send `peer` the chunk of the current snapshot that starts at `offset`.
    fn send_snapshot_chunk(&mut self, peer: NodeId, snap: Arc<Snapshot>, offset: u64) {
        let len = snap.data.len();
        let start = (offset as usize).min(len);
        let end = (start + self.cfg.snapshot_chunk.max(1)).min(len);
        let (last_index, last_term) = (snap.last_index, snap.last_term);
        let data = snap.data[start..end].to_vec();
        self.snapshot_in_flight.insert(peer, SnapshotSend { snap, offset: start as u64, sent_at: self.ticks });
        let msg = Message::InstallSnapshot { last_index, last_term, offset: start as u64, data, done: end == len };
        self.send(peer, msg);
    }

    /// A follower took a chunk (or turned one down) and says where to go on.
    fn handle_snapshot_response(&mut self, peer: NodeId, last_index: Index, next_offset: u64) {
        if self.role != Role::Leader {
            return;
        }
        let Some(s) = self.snapshot_in_flight.get(&peer) else { return };
        if s.snap.last_index == last_index && next_offset < s.snap.data.len() as u64 {
            let snap = s.snap.clone();
            self.send_snapshot_chunk(peer, snap, next_offset);
        } // Otherwise a late or repeated answer.
    }

    fn handle_append_response(&mut self, peer: NodeId, success: bool, match_index: Index) {
        if self.role != Role::Leader || !self.next_index.contains_key(&peer) {
            return; // Not leading, or from a node we no longer send to.
        }
        if success {
            let m = self.match_index.entry(peer).or_insert(0);
            *m = (*m).max(match_index);
            let m = *m;
            if self.snapshot_in_flight.get(&peer).is_some_and(|s| m >= s.snap.last_index) {
                self.snapshot_in_flight.remove(&peer); // It arrived (or wasn't needed).
            }
            self.next_index.insert(peer, m + 1);
            if self.sent_index[&peer] < m {
                self.sent_index.insert(peer, m);
            }
            self.maybe_commit();
            self.send_new_entries(peer);
        } else {
            // The follower's log doesn't match ours at the point we tried.
            // Back up (using its hint) and try again from there.
            let floor = self.match_index[&peer] + 1;
            let next = self.next_index[&peer].saturating_sub(1).min(match_index + 1).max(floor).max(1);
            self.next_index.insert(peer, next);
            self.sent_index.insert(peer, next - 1);
            self.send_append(peer, next);
        }
    }

    /// Commit the highest entry from this term that a majority has stored.
    fn maybe_commit(&mut self) {
        if self.role != Role::Leader || self.last_index() <= self.commit_index {
            return;
        }
        // How far each voter's copy of the log goes (ours only as far as it's
        // durable). The quorum-th highest is the highest index a majority has.
        let mut have: Vec<Index> =
            self.match_index.iter().filter(|(p, _)| self.voters.contains(p)).map(|(_, &m)| m).collect();
        if self.is_voter() {
            have.push(self.durable.min(self.last_index()));
        }
        let quorum = self.quorum();
        if have.len() < quorum {
            return;
        }
        have.sort_unstable_by(|a, b| b.cmp(a));
        let n = have[quorum - 1];
        // Entries from earlier terms are never committed by counting copies
        // (that's unsafe, see Figure 8 of the Raft paper). They're committed
        // indirectly when an entry from this term after them is.
        if n <= self.commit_index || self.term_at(n) != Some(self.hs.term) {
            return;
        }
        self.commit_index = n;
        self.apply_committed();
        self.step_down_if_removed();
    }

    // ----- Replication (follower side) -----------------------------------

    fn handle_append_entries(
        &mut self,
        leader: NodeId,
        mut prev_log_index: Index,
        mut prev_log_term: Term,
        mut entries: Vec<Entry>,
        leader_commit: Index,
    ) {
        // Same term as ours, so the sender is the one leader of this term.
        // A candidate that hears from it has lost the election.
        self.role = Role::Follower;
        self.leader = Some(leader);
        self.reset_election_timer();

        // Part of this may already be inside our snapshot. A snapshot only holds
        // committed entries, which match the leader's, so skip that part.
        let snap = self.snapshot.last_index;
        if prev_log_index < snap {
            let covered = (snap - prev_log_index) as usize;
            if covered >= entries.len() {
                return self.send(
                    leader,
                    Message::AppendEntriesResponse { success: true, match_index: snap, read_round: self.echo_round },
                );
            }
            entries.drain(..covered);
            prev_log_index = snap;
            prev_log_term = self.snapshot.last_term;
        }

        // Consistency check: we must already have the entry just before the
        // new ones, with the same term. If logs match at one index, they match
        // at every index before it too (the Log Matching property).
        if prev_log_index > self.last_index() {
            let hint = self.last_index();
            return self.send(
                leader,
                Message::AppendEntriesResponse { success: false, match_index: hint, read_round: self.echo_round },
            );
        }
        let our_term = self.term_at(prev_log_index);
        if our_term != Some(prev_log_term) && !self.cfg.bugs.skip_log_check {
            // Skip back over every entry from the conflicting term at once.
            let conflict = our_term.unwrap_or(0);
            let mut first = prev_log_index;
            while first > 1 && self.term_at(first - 1) == Some(conflict) {
                first -= 1;
            }
            let hint = (first - 1).max(self.commit_index.min(prev_log_index - 1));
            return self.send(
                leader,
                Message::AppendEntriesResponse { success: false, match_index: hint, read_round: self.echo_round },
            );
        }

        // Skip entries we already have. At the first one we don't (or that
        // conflicts), drop our entry there and everything after, then append.
        let skip = entries.iter().take_while(|e| self.term_at(e.index) == Some(e.term)).count();
        let new = &entries[skip..];
        if let Some(first) = new.first() {
            // Dropping our entries may drop the config we go by; new ones may
            // bring a new one. Either way, look again.
            let config_changed =
                first.index <= self.config_index || new.iter().any(|e| matches!(e.payload, Payload::Config { .. }));
            self.log.truncate((first.index - 1 - snap) as usize);
            self.durable = self.durable.min(first.index - 1);
            self.log.extend_from_slice(new);
            self.disk.append_entries(new);
            if config_changed {
                self.refresh_config();
            }
        }

        let last_new = prev_log_index + entries.len() as Index;
        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(last_new).max(self.commit_index);
            self.apply_committed();
        }
        self.send(
            leader,
            Message::AppendEntriesResponse { success: true, match_index: last_new, read_round: self.echo_round },
        );
    }

    /// The leader is sending its snapshot because we're too far behind for
    /// entries. Chunks must arrive in order, all from the same snapshot; any
    /// other chunk is turned down with the offset we need instead (0 if we
    /// have nothing of that snapshot), and the leader carries on from there.
    fn handle_install_snapshot(
        &mut self,
        leader: NodeId,
        index: Index,
        last_term: Term,
        offset: u64,
        data: Vec<u8>,
        done: bool,
    ) {
        self.role = Role::Follower;
        self.leader = Some(leader);
        self.reset_election_timer();
        if index <= self.commit_index {
            // We already have everything it covers.
            self.incoming = None;
            return self
                .send(leader, Message::AppendEntriesResponse { success: true, match_index: index, read_round: 0 });
        }
        let fits = match &self.incoming {
            _ if offset == 0 => true,
            Some(_) if self.cfg.bugs.snapshot_chunks_unchecked => true,
            Some((i, t, buf)) => (*i, *t) == (index, last_term) && buf.len() as u64 == offset,
            None => false,
        };
        if !fits {
            let next_offset = match &self.incoming {
                Some((i, t, buf)) if (*i, *t) == (index, last_term) => buf.len() as u64,
                _ => 0,
            };
            return self.send(leader, Message::InstallSnapshotResponse { last_index: index, next_offset });
        }
        if offset == 0 {
            self.incoming = Some((index, last_term, Vec::new()));
        }
        let buf = &mut self.incoming.as_mut().expect("a snapshot being received").2;
        buf.extend_from_slice(&data);
        if !done {
            let next_offset = buf.len() as u64;
            return self.send(leader, Message::InstallSnapshotResponse { last_index: index, next_offset });
        }
        let (_, _, data) = self.incoming.take().expect("a snapshot being received");
        let kv = KvStore::decode(&data).unwrap_or_else(|e| panic!("the leader's snapshot is damaged: {e}"));

        // If our log agrees with the snapshot at its last entry, keep whatever we
        // have after it; otherwise our log is no use and goes entirely.
        if self.term_at(index) == Some(last_term) {
            self.log.drain(..(index - self.snapshot.last_index) as usize);
        } else {
            self.log.clear();
        }
        if !self.cfg.bugs.ignore_snapshot_data {
            self.kv = kv;
            self.kv.prepare(self.cfg.session_ttl);
        }
        self.commit_index = index;
        self.last_applied = index;
        self.snapshot = Arc::new(Snapshot { last_index: index, last_term, data });
        self.disk.save_snapshot(&self.snapshot, &self.hs, &self.log);
        self.durable = self.last_index();
        self.installed = Some(index);
        self.refresh_config(); // The snapshot's map carries the config as of its index.
        self.send(leader, Message::AppendEntriesResponse { success: true, match_index: index, read_round: 0 });
    }

    /// Once enough entries have been applied, fold them into a snapshot and
    /// drop them from the log, so the log (and the disk) stop growing.
    fn maybe_snapshot(&mut self) {
        if self.last_applied - self.snapshot.last_index < self.cfg.snapshot_every {
            return;
        }
        let index = self.last_applied;
        let last_term = self.term_at(index).expect("applied entries are still in the log");
        let data = self.kv.encode();
        self.log.drain(..(index - self.snapshot.last_index) as usize);
        self.snapshot = Arc::new(Snapshot { last_index: index, last_term, data });
        // Everything the snapshot covers is already in the log on disk, so the
        // disk may write it in the background. Nothing new is made durable here.
        self.disk.compact(&self.snapshot, &self.hs, &self.log);
    }

    /// Feed newly committed entries into the key-value map, in order.
    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            let index = self.last_applied + 1;
            let Some(entry) = self.entry(index).cloned() else { break };
            let mut superseded = false;
            let result = match &entry.payload {
                Payload::Cmd { client, seq, cmd, time } => {
                    self.kv.apply_checked(*client, *seq, *time, cmd).unwrap_or_else(|_| {
                        superseded = true;
                        None
                    })
                }
                Payload::Noop => None,
                Payload::Config { members } => {
                    // Kept in the map so that a snapshot carries it.
                    self.kv.set_members(members.clone());
                    if self.cfg.bugs.config_on_commit {
                        self.last_applied = index;
                        self.refresh_config();
                    }
                    None
                }
            };
            self.last_applied = index;
            self.applied.push(Applied { index, term: entry.term, payload: entry.payload, result, superseded });
        }
        self.maybe_snapshot();
        if !self.reads.is_empty() {
            self.finish_reads();
        }
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        let term = self.hs.term;
        self.send_at(term, to, msg);
    }

    /// Send with a term other than our own (pre-vote messages only).
    fn send_at(&mut self, term: Term, to: NodeId, msg: Message) {
        self.outbox.push(Envelope { from: self.cfg.id, to, term, msg });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemDisk;

    fn node(id: NodeId, n: u64) -> RaftNode {
        RaftNode::new(Config::new(id, (1..=n).collect(), id), Box::new(MemDisk::new()))
    }

    fn put(k: &str, v: &str) -> Command {
        Command::Put { key: k.into(), value: v.into() }
    }

    /// Deliver messages until the network is quiet.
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

    fn run(nodes: &mut [RaftNode], ticks: usize) {
        for _ in 0..ticks {
            let mut msgs = Vec::new();
            for n in nodes.iter_mut() {
                n.tick();
                msgs.extend(n.take_messages());
            }
            deliver(nodes, msgs);
        }
    }

    fn leader(nodes: &[RaftNode]) -> usize {
        nodes.iter().position(|n| n.role() == Role::Leader).expect("a leader")
    }

    #[test]
    fn single_node_elects_itself_and_commits_alone() {
        let mut n = node(1, 1);
        for _ in 0..40 {
            n.tick();
        }
        assert_eq!(n.role(), Role::Leader);
        n.propose(9, 0, put("a", "1")).unwrap();
        n.take_messages(); // fsync: only now is the leader's own copy durable
        let applied = n.take_applied();
        assert_eq!(applied.last().unwrap().payload, Payload::Cmd { client: 9, seq: 0, cmd: put("a", "1"), time: 0 });
        assert_eq!(n.kv().get("a").map(String::as_str), Some("1"));
    }

    #[test]
    fn three_nodes_elect_one_leader() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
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
        let rv =
            |from| Envelope { from, to: 1, term: 5, msg: Message::RequestVote { last_log_index: 0, last_log_term: 0 } };
        n.step(rv(2));
        assert_eq!(n.take_messages()[0].msg, Message::RequestVoteResponse { granted: true });
        // Crash and restart: the vote for node 2 in term 5 must be remembered.
        let mut n = RaftNode::new(cfg, Box::new(disk));
        n.step(rv(3));
        assert_eq!(n.take_messages()[0].msg, Message::RequestVoteResponse { granted: false });
    }

    #[test]
    fn proposals_replicate_and_apply_everywhere() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        for i in 0..100 {
            nodes[l].propose(9, i, put(&format!("k{}", i % 7), &format!("v{i}"))).unwrap();
        }
        let msgs = nodes[l].take_messages();
        deliver(&mut nodes, msgs);
        run(&mut nodes, 20);
        let want = nodes[l].kv().clone();
        assert_eq!(want.len(), 7);
        for n in &nodes {
            assert_eq!(n.commit_index(), nodes[l].last_index());
            assert_eq!(n.kv(), &want);
        }
    }

    #[test]
    fn follower_rejects_entries_that_do_not_follow_its_log() {
        let mut n = node(2, 3);
        let ae = Envelope {
            from: 1,
            to: 2,
            term: 1,
            msg: Message::AppendEntries {
                prev_log_index: 5,
                prev_log_term: 1,
                entries: vec![],
                leader_commit: 0,
                read_round: 0,
            },
        };
        n.step(ae);
        assert_eq!(
            n.take_messages()[0].msg,
            Message::AppendEntriesResponse { success: false, match_index: 0, read_round: 0 }
        );
    }

    #[test]
    fn conflicting_uncommitted_entries_are_replaced() {
        let mut n = node(2, 3);
        let e = |index, term, v: &str| Entry {
            index,
            term,
            payload: Payload::Cmd { client: 9, seq: index, cmd: put("k", v), time: 0 },
        };
        let ae = |term, prev_log_index, prev_log_term, entries, leader_commit| Envelope {
            from: 1,
            to: 2,
            term,
            msg: Message::AppendEntries { prev_log_index, prev_log_term, entries, leader_commit, read_round: 0 },
        };
        // Old leader (term 1) gave us entries 1..=3; only entry 1 was committed.
        n.step(ae(1, 0, 0, vec![e(1, 1, "a"), e(2, 1, "b"), e(3, 1, "c")], 1));
        // New leader (term 2) has a different entry 2 and nothing after it.
        n.step(ae(2, 1, 1, vec![e(2, 2, "B")], 2));
        assert_eq!(n.last_index(), 2);
        assert_eq!(n.entry(2).unwrap().term, 2);
        assert_eq!(n.kv().get("k").map(String::as_str), Some("B"));
    }

    #[test]
    fn far_behind_follower_gets_a_snapshot() {
        let disks: Vec<MemDisk> = (0..3).map(|_| MemDisk::new()).collect();
        let cfg = |id: NodeId| {
            let mut c = Config::new(id, vec![1, 2, 3], id);
            c.snapshot_every = 10;
            c
        };
        let mut nodes: Vec<RaftNode> =
            (1..=3).map(|id| RaftNode::new(cfg(id), Box::new(disks[(id - 1) as usize].clone()))).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let f = (l + 1) % 3;
        // Cut the follower off while 100 commands commit without it.
        for i in 0..100 {
            nodes[l].propose(9, i, put(&format!("k{}", i % 13), &format!("v{i}"))).unwrap();
            for _ in 0..3 {
                let mut msgs = Vec::new();
                for (j, n) in nodes.iter_mut().enumerate() {
                    if j != f {
                        n.tick();
                        msgs.extend(n.take_messages());
                    }
                }
                msgs.retain(|m| m.to != (f + 1) as NodeId);
                let mut queue = msgs;
                while !queue.is_empty() {
                    let mut next = Vec::new();
                    for env in queue {
                        let to = &mut nodes[(env.to - 1) as usize];
                        to.step(env);
                        next.extend(to.take_messages().into_iter().filter(|m| m.to != (f + 1) as NodeId));
                    }
                    queue = next;
                }
            }
        }
        assert!(nodes[l].snapshot_index() >= 90, "leader should have compacted");
        assert!(nodes[l].log_len() < 20, "leader's log should stay short");
        assert_eq!(nodes[f].kv().len(), 0);
        // Reconnect: the entries it needs are gone, so it must get the snapshot.
        run(&mut nodes, 50);
        assert!(nodes[f].snapshot_index() >= 90, "follower should have installed a snapshot");
        assert_eq!(nodes[f].kv(), nodes[l].kv());
        // And a restart from its disk comes back from that snapshot.
        let snap = nodes[f].snapshot_index();
        nodes[f] = RaftNode::new(cfg((f + 1) as NodeId), Box::new(disks[f].clone()));
        assert_eq!(nodes[f].last_applied(), snap);
        assert_eq!(nodes[f].kv().len(), 13);
    }

    #[test]
    fn snapshot_is_not_resent_while_one_is_in_flight() {
        let cfg = |id: NodeId| {
            let mut c = Config::new(id, vec![1, 2, 3], id);
            c.snapshot_every = 10;
            c
        };
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| RaftNode::new(cfg(id), Box::new(MemDisk::new()))).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let f = ((l + 1) % 3) as NodeId + 1;
        // Everything sent to the follower is lost, so it never answers. Count
        // the snapshots the leader keeps trying to send it.
        let mut snapshots_to_f = 0;
        for i in 0..300u64 {
            if i < 30 {
                nodes[l].propose(9, i, put("k", &format!("v{i}"))).unwrap();
            }
            let mut msgs = Vec::new();
            for (j, n) in nodes.iter_mut().enumerate() {
                if j as NodeId + 1 != f {
                    n.tick();
                    msgs.extend(n.take_messages());
                }
            }
            let mut queue = msgs;
            while !queue.is_empty() {
                let mut next = Vec::new();
                for env in queue {
                    if env.to == f {
                        snapshots_to_f += matches!(env.msg, Message::InstallSnapshot { offset: 0, .. }) as u32;
                        continue;
                    }
                    let to = &mut nodes[(env.to - 1) as usize];
                    to.step(env);
                    next.extend(to.take_messages());
                }
                queue = next;
            }
        }
        assert!(nodes[l].snapshot_index() >= 20);
        // Heartbeats go out every 5 ticks, so re-sending on each would be ~50
        // copies. One per SNAPSHOT_RETRY_TICKS (100) is about 3.
        assert!((1..=4).contains(&snapshots_to_f), "sent {snapshots_to_f} snapshots");
    }

    /// Run ticks, dropping every message for which `blocked(from, to)` is true.
    fn run_cut(nodes: &mut [RaftNode], ticks: usize, blocked: impl Fn(NodeId, NodeId) -> bool) {
        for _ in 0..ticks {
            let mut msgs = Vec::new();
            for n in nodes.iter_mut() {
                n.tick();
                msgs.extend(n.take_messages());
            }
            let mut queue: Vec<Envelope> = msgs.into_iter().filter(|m| !blocked(m.from, m.to)).collect();
            while !queue.is_empty() {
                let mut next = Vec::new();
                for env in queue {
                    let to = &mut nodes[(env.to - 1) as usize];
                    to.step(env);
                    next.extend(to.take_messages().into_iter().filter(|m| !blocked(m.from, m.to)));
                }
                queue = next;
            }
        }
    }

    /// Run ticks with node `cut` (an index) unable to send or receive anything.
    fn run_without(nodes: &mut [RaftNode], cut: usize, ticks: usize) {
        let cut = (cut + 1) as NodeId;
        run_cut(nodes, ticks, |from, to| from == cut || to == cut);
    }

    /// Only the link between the leader and one follower breaks; that follower
    /// can still reach the other one. Returns how much the term went up, and
    /// whether the leader changed, by the time the link is back and settled.
    fn lose_link_to_leader(change: impl Fn(&mut Config)) -> (Term, bool) {
        let mut nodes: Vec<RaftNode> = (1..=3)
            .map(|id| {
                let mut c = Config::new(id, vec![1, 2, 3], id);
                change(&mut c);
                RaftNode::new(c, Box::new(MemDisk::new()))
            })
            .collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let term = nodes[l].term();
        let (a, b) = ((l + 1) as NodeId, ((l + 1) % 3 + 1) as NodeId);
        run_cut(&mut nodes, 500, |from, to| (from, to) == (a, b) || (from, to) == (b, a)); // ~15 election timeouts
        run(&mut nodes, 200);
        let l2 = leader(&nodes);
        (nodes[l2].term() - term, l2 != l)
    }

    #[test]
    fn node_that_loses_the_leader_does_not_disrupt_the_cluster() {
        assert_eq!(lose_link_to_leader(|_| {}), (0, false), "with pre-vote, the cluster should not notice");
        // The test can fail: without pre-vote, the cut-off follower keeps
        // starting elections through the other follower and deposes the leader.
        let (rise, _) = lose_link_to_leader(|c| c.pre_vote = false);
        assert!(rise > 0, "without pre-vote the term should have gone up");
        // And the planted bug, pre-votes granted while a leader is active, is caught.
        let (rise, _) = lose_link_to_leader(|c| c.bugs.pre_vote_ignores_leader = true);
        assert!(rise > 0, "the planted pre-vote bug was not caught");
    }

    #[test]
    fn leader_cut_off_from_the_majority_steps_down() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        // Two maximum election timeouts is enough for one full check-quorum round.
        run_without(&mut nodes, l, 60);
        assert_ne!(nodes[l].role(), Role::Leader, "a cut-off leader should step down");
        // Without check-quorum it never finds out.
        let mut nodes: Vec<RaftNode> = (1..=3)
            .map(|id| {
                let mut c = Config::new(id, vec![1, 2, 3], id);
                c.check_quorum = false;
                RaftNode::new(c, Box::new(MemDisk::new()))
            })
            .collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        run_without(&mut nodes, l, 60);
        assert_eq!(nodes[l].role(), Role::Leader);
    }

    #[test]
    fn read_index_answers_without_a_log_entry() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        nodes[l].propose(9, 1, put("a", "1")).unwrap();
        run(&mut nodes, 5);
        let last = nodes[l].last_index();
        assert!(!nodes[(l + 1) % 3].read(1, "a".into()), "a follower must refuse reads");
        assert!(nodes[l].read(7, "a".into()));
        assert!(nodes[l].take_reads().is_empty(), "the read must wait for a heartbeat round");
        let msgs = nodes[l].take_messages();
        deliver(&mut nodes, msgs);
        let done = nodes[l].take_reads();
        assert_eq!(done, vec![ReadDone { ctx: 7, outcome: ReadOutcome::Value(Some("1".into())) }]);
        assert_eq!(nodes[l].last_index(), last, "a read must not write to the log");
    }

    #[test]
    fn read_waits_for_writes_the_leader_already_had() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        nodes[l].propose(9, 1, put("a", "1")).unwrap();
        assert!(nodes[l].read(7, "a".into()), "read before the put has even been sent");
        let msgs = nodes[l].take_messages();
        deliver(&mut nodes, msgs);
        assert_eq!(nodes[l].take_reads(), vec![ReadDone { ctx: 7, outcome: ReadOutcome::Value(Some("1".into())) }]);
    }

    #[test]
    fn many_reads_share_one_heartbeat_round() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        for ctx in 0..50 {
            assert!(nodes[l].read(ctx, "k".into()));
        }
        let msgs = nodes[l].take_messages();
        assert_eq!(msgs.len(), 2, "one AppendEntries per follower confirms all 50 reads");
        deliver(&mut nodes, msgs);
        assert_eq!(nodes[l].take_reads().len(), 50);
    }

    /// A leader cut off from the others (check-quorum off, so it doesn't find
    /// out) must not answer reads: a new leader may have taken writes since.
    /// The planted bug that skips the majority check answers with a stale value.
    fn cut_off_leader_read(bug: bool) -> Vec<ReadDone> {
        let mut nodes: Vec<RaftNode> = (1..=3)
            .map(|id| {
                let mut c = Config::new(id, vec![1, 2, 3], id);
                c.check_quorum = false;
                c.bugs.read_index_skips_quorum = bug;
                RaftNode::new(c, Box::new(MemDisk::new()))
            })
            .collect();
        run(&mut nodes, 100);
        let old = leader(&nodes);
        nodes[old].propose(9, 1, put("a", "old")).unwrap();
        run(&mut nodes, 5);
        run_without(&mut nodes, old, 100);
        let new = (0..3).find(|&i| i != old && nodes[i].role() == Role::Leader).expect("a new leader");
        nodes[new].propose(9, 2, put("a", "new")).unwrap();
        run_without(&mut nodes, old, 10);
        assert_eq!(nodes[old].role(), Role::Leader, "the old leader doesn't know yet");
        assert!(nodes[old].read(1, "a".into()));
        run_without(&mut nodes, old, 20);
        nodes[old].take_reads()
    }

    #[test]
    fn cut_off_leader_does_not_serve_stale_reads() {
        assert!(cut_off_leader_read(false).is_empty(), "no majority answered, so no answer");
        let stale = cut_off_leader_read(true);
        assert_eq!(stale, vec![ReadDone { ctx: 1, outcome: ReadOutcome::Value(Some("old".into())) }]);
    }

    /// Node 1 leads term 1 and sends a heartbeat for read round 1 that is
    /// delayed. It leads again in term 3, where rounds restart at 1. Node 3,
    /// now in term 3, gets the old heartbeat and turns it down. Only then
    /// does a read reach node 1; its own heartbeats are lost. If node 3's
    /// answer echoed round 1, it would confirm that read with a majority (1
    /// and 3) even though node 3 sent it before the read existed, and a
    /// newer leader could have committed writes meanwhile. Returns the reads
    /// node 1 finished after getting that answer.
    fn read_after_stale_ack(bug: bool) -> Vec<ReadDone> {
        let env = |from, to, term, msg| Envelope { from, to, term, msg };
        let mut cfg = Config::new(1, vec![1, 2, 3], 1);
        cfg.bugs.echo_stale_read_round = bug;
        let mut n1 = RaftNode::new(cfg, Box::new(MemDisk::new()));
        let win = |n1: &mut RaftNode| {
            while n1.role() != Role::PreCandidate {
                n1.tick();
                n1.take_messages();
            }
            let t = n1.term() + 1;
            n1.step(env(2, 1, t, Message::PreVoteResponse { granted: true }));
            n1.step(env(2, 1, t, Message::RequestVoteResponse { granted: true }));
            n1.take_messages();
            assert_eq!(n1.role(), Role::Leader);
        };
        win(&mut n1); // Term 1.
        assert!(n1.read(1, "a".into()));
        let old_heartbeat = n1
            .take_messages()
            .into_iter()
            .find(|e| e.to == 3 && matches!(e.msg, Message::AppendEntries { read_round: 1, .. }))
            .expect("a heartbeat for round 1");
        let ae = Message::AppendEntries {
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
            read_round: 0,
        };
        n1.step(env(2, 1, 2, ae)); // Node 2 leads term 2.
        n1.take_messages();
        n1.take_reads();
        win(&mut n1); // Term 3.
        let last = n1.last_index();
        n1.step(env(2, 1, 3, Message::AppendEntriesResponse { success: true, match_index: last, read_round: 0 }));
        n1.take_messages();
        assert_eq!(n1.commit_index(), last);

        let mut cfg3 = Config::new(3, vec![1, 2, 3], 3);
        cfg3.bugs.echo_stale_read_round = bug;
        let mut n3 = RaftNode::new(cfg3, Box::new(MemDisk::new()));
        n3.step(env(1, 3, 3, Message::RequestVote { last_log_index: last, last_log_term: 3 }));
        n3.take_messages();
        n3.step(old_heartbeat);
        let stale_answer = n3.take_messages().pop().expect("an answer");

        assert!(n1.read(2, "a".into()));
        n1.take_messages(); // Lost.
        assert!(n1.take_reads().is_empty());
        n1.step(stale_answer);
        n1.take_messages();
        n1.take_reads()
    }

    #[test]
    fn old_terms_heartbeat_answer_does_not_confirm_a_read() {
        assert!(read_after_stale_ack(false).is_empty(), "no majority heard of the read");
        assert_eq!(
            read_after_stale_ack(true),
            vec![ReadDone { ctx: 2, outcome: ReadOutcome::Value(None) }],
            "the planted bug was not caught"
        );
    }

    #[test]
    fn reads_fail_over_when_the_leader_steps_down() {
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| node(id, 3)).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        assert!(nodes[l].read(3, "a".into()));
        run_without(&mut nodes, l, 60); // check-quorum makes it step down
        assert_eq!(nodes[l].take_reads(), vec![ReadDone { ctx: 3, outcome: ReadOutcome::NotLeader }]);
    }

    #[test]
    fn snapshot_chunks_must_arrive_in_order() {
        let mut f = node(2, 3);
        let mut kv = KvStore::new();
        kv.apply_once(1, 0, &put("a", "1"));
        let data = kv.encode();
        let chunk = |offset: usize, len: usize| Envelope {
            from: 1,
            to: 2,
            term: 1,
            msg: Message::InstallSnapshot {
                last_index: 5,
                last_term: 1,
                offset: offset as u64,
                data: data[offset..offset + len].to_vec(),
                done: offset + len == data.len(),
            },
        };
        let answer = |f: &mut RaftNode| f.take_messages().pop().unwrap().msg;
        let next = |n: usize| Message::InstallSnapshotResponse { last_index: 5, next_offset: n as u64 };
        // A middle chunk with nothing before it: "start from 0".
        f.step(chunk(10, 10));
        assert_eq!(answer(&mut f), next(0));
        f.step(chunk(0, 10));
        assert_eq!(answer(&mut f), next(10));
        // A repeat of part of the first chunk, then a gap: "I still need 10".
        f.step(chunk(5, 5));
        assert_eq!(answer(&mut f), next(10));
        f.step(chunk(20, 5));
        assert_eq!(answer(&mut f), next(10));
        f.step(chunk(10, data.len() - 10));
        assert_eq!(answer(&mut f), Message::AppendEntriesResponse { success: true, match_index: 5, read_round: 0 });
        assert_eq!(f.snapshot_index(), 5);
        assert_eq!(f.kv().get("a").map(String::as_str), Some("1"));
    }

    #[test]
    fn small_chunks_carry_a_snapshot_to_a_far_behind_follower() {
        let cfg = |id: NodeId| {
            let mut c = Config::new(id, vec![1, 2, 3], id);
            c.snapshot_every = 20;
            c.snapshot_chunk = 7;
            c
        };
        let mut nodes: Vec<RaftNode> = (1..=3).map(|id| RaftNode::new(cfg(id), Box::new(MemDisk::new()))).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let f = (l + 1) % 3;
        for i in 0..60 {
            nodes[l].propose(9, i, put(&format!("k{}", i % 9), &format!("value-{i}"))).unwrap();
            run_without(&mut nodes, f, 2);
        }
        assert!(nodes[l].snapshot_index() >= 40);
        run(&mut nodes, 300);
        assert!(nodes[f].snapshot_index() >= 40, "follower should have installed a snapshot");
        assert_eq!(nodes[f].kv(), nodes[l].kv());
    }

    /// Nodes 1..=total all run, but only 1..=members start as members.
    fn cluster(members: u64, total: u64) -> Vec<RaftNode> {
        (1..=total)
            .map(|id| RaftNode::new(Config::new(id, (1..=members).collect(), id), Box::new(MemDisk::new())))
            .collect()
    }

    fn member_ids(n: &RaftNode) -> Vec<NodeId> {
        n.members().keys().copied().collect()
    }

    #[test]
    fn added_node_catches_up_then_votes() {
        let mut nodes = cluster(3, 4);
        run(&mut nodes, 100);
        let l = leader(&nodes);
        for i in 0..30 {
            nodes[l].propose(9, i, put("k", &format!("v{i}"))).unwrap();
        }
        run(&mut nodes, 5);
        assert!(!nodes[3].is_voter());
        assert_eq!(nodes[3].term(), 0, "a non-member never stands for election");
        nodes[l].propose_change(ConfChange::Add { id: 4, addr: "a4".into() }).unwrap();
        assert_eq!(member_ids(&nodes[l]), vec![1, 2, 3], "it must catch up before it counts");
        assert_eq!(nodes[l].learners().len(), 1);
        run(&mut nodes, 20);
        for n in &nodes {
            assert_eq!(member_ids(n), vec![1, 2, 3, 4]);
            assert!(n.committed_members().is_some());
        }
        assert_eq!(nodes[3].kv(), nodes[l].kv());
        assert_eq!(nodes[l].members()[&4], "a4");
        // Four members: a majority is three, so one can be cut off and
        // writes still commit.
        let other = (0..3).find(|&i| i != l).unwrap();
        nodes[l].propose(9, 99, put("k", "four")).unwrap();
        run_without(&mut nodes, other, 10);
        assert_eq!(nodes[3].kv().get("k").map(String::as_str), Some("four"));
    }

    #[test]
    fn one_membership_change_at_a_time() {
        let mut nodes = cluster(5, 5);
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let others: Vec<NodeId> = (1..=5).filter(|&n| n != (l + 1) as NodeId).collect();
        nodes[l].propose_change(ConfChange::Remove { id: others[0] }).unwrap();
        let second = nodes[l].propose_change(ConfChange::Remove { id: others[1] });
        assert!(second.unwrap_err().contains("in progress"));
        run(&mut nodes, 10);
        nodes[l].propose_change(ConfChange::Remove { id: others[1] }).unwrap();
        run(&mut nodes, 10);
        assert_eq!(nodes[l].members().len(), 3);
        // A follower can't change anything.
        let f = (others[2] - 1) as usize;
        assert!(nodes[f].propose_change(ConfChange::Remove { id: others[2] }).is_err());
    }

    #[test]
    fn removed_leader_steps_down_and_stays_quiet() {
        let mut nodes = cluster(3, 3);
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let me = (l + 1) as NodeId;
        nodes[l].propose_change(ConfChange::Remove { id: me }).unwrap();
        assert_eq!(nodes[l].role(), Role::Leader, "it leads until the change commits");
        run(&mut nodes, 200);
        assert_ne!(nodes[l].role(), Role::Leader);
        let l2 = leader(&nodes);
        assert_ne!(l2, l);
        assert_eq!(nodes[l2].members().len(), 2);
        // The removed node doesn't keep starting elections.
        let term = nodes[l].term();
        run(&mut nodes, 300);
        assert_eq!(nodes[l].term(), term);
        assert_eq!(leader(&nodes), l2);
    }

    #[test]
    fn restarted_follower_catches_up() {
        let disks: Vec<MemDisk> = (0..3).map(|_| MemDisk::new()).collect();
        let cfg = |id: NodeId| Config::new(id, vec![1, 2, 3], id);
        let mut nodes: Vec<RaftNode> =
            (1..=3).map(|id| RaftNode::new(cfg(id), Box::new(disks[(id - 1) as usize].clone()))).collect();
        run(&mut nodes, 100);
        let l = leader(&nodes);
        let f = (l + 1) % 3;
        for i in 0..50 {
            nodes[l].propose(9, i, put(&format!("k{i}"), "x")).unwrap();
        }
        let msgs = nodes[l].take_messages();
        deliver(&mut nodes, msgs);
        // Crash the follower: it loses its memory but keeps its disk.
        nodes[f] = RaftNode::new(cfg((f + 1) as NodeId), Box::new(disks[f].clone()));
        assert_eq!(nodes[f].kv().len(), 0);
        run(&mut nodes, 50);
        assert_eq!(nodes[f].kv(), nodes[l].kv());
        assert_eq!(nodes[f].kv().len(), 50);
    }
}
