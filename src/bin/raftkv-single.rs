//! Phase 1: a single-node key-value server with a write-ahead log.
//!
//!     raftkv-single --addr 127.0.0.1:7000 --data ./data/single
//!
//! Durability rule: a write is acknowledged only after its WAL record has been
//! fsynced. On startup the WAL is replayed to rebuild the in-memory map, so a
//! `kill -9` at any moment loses nothing that a client was told succeeded.

use raftkv::kv::{Command, KvStore};
use raftkv::protocol::{Request, Response};
use raftkv::wal::Wal;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

struct Args {
    addr: String,
    data: PathBuf,
}

fn parse_args() -> Args {
    let mut addr = "127.0.0.1:7000".to_string();
    let mut data = PathBuf::from("data/single");
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().unwrap_or_else(|| usage(&format!("{flag} needs a value")));
        match flag.as_str() {
            "--addr" => addr = value(),
            "--data" => data = PathBuf::from(value()),
            "-h" | "--help" => usage(""),
            other => usage(&format!("unknown argument {other}")),
        }
    }
    Args { addr, data }
}

fn usage(err: &str) -> ! {
    if !err.is_empty() {
        eprintln!("error: {err}");
    }
    eprintln!("usage: raftkv-single [--addr HOST:PORT] [--data DIR]");
    std::process::exit(2);
}

/// A write waiting to be made durable.
struct PendingWrite {
    cmd: Command,
    done: oneshot::Sender<Option<String>>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = parse_args();

    // Recovery: replay every intact WAL record into a fresh map.
    let (wal, records) = Wal::open(args.data.join("kv.wal"))?;
    let mut store = KvStore::new();
    for rec in &records {
        let cmd: Command = serde_json::from_slice(rec).expect("WAL record is not a valid command");
        store.apply(&cmd);
    }
    eprintln!("recovered {} log records, {} keys", records.len(), store.len());

    let store = Arc::new(RwLock::new(store));
    let (tx, rx) = mpsc::channel::<PendingWrite>(4096);
    {
        let store = store.clone();
        std::thread::spawn(move || writer_loop(wal, store, rx));
    }

    let listener = TcpListener::bind(&args.addr).await?;
    eprintln!("listening on {}", args.addr);
    loop {
        let (sock, _) = listener.accept().await?;
        let store = store.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(sock, store, tx).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}

/// Group commit. Take every write that is waiting, append them all to the WAL,
/// fsync once, then apply them to the map and acknowledge them. One fsync is
/// shared by the whole batch, which is what makes this fast under load.
fn writer_loop(mut wal: Wal, store: Arc<RwLock<KvStore>>, mut rx: mpsc::Receiver<PendingWrite>) {
    while let Some(first) = rx.blocking_recv() {
        let mut batch = vec![first];
        while batch.len() < 1024 {
            match rx.try_recv() {
                Ok(w) => batch.push(w),
                Err(_) => break,
            }
        }
        for w in &batch {
            let bytes = serde_json::to_vec(&w.cmd).expect("command serializes");
            // If the disk fails we must not acknowledge anything: crash instead.
            wal.append(&bytes).expect("WAL append failed");
        }
        wal.sync().expect("WAL fsync failed");
        let mut map = store.write().unwrap();
        for w in batch {
            let prev = map.apply(&w.cmd);
            let _ = w.done.send(prev);
        }
    }
}

async fn handle_connection(
    sock: TcpStream,
    store: Arc<RwLock<KvStore>>,
    tx: mpsc::Sender<PendingWrite>,
) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let (read_half, mut write_half) = sock.into_split();
    let mut lines = BufReader::new(read_half).lines();
    while let Some(line) = lines.next_line().await? {
        let resp = match serde_json::from_str::<Request>(&line) {
            Err(e) => Response::Error(format!("bad request: {e}")),
            Ok(req) => {
                let Some(cmd) = req.into_command() else {
                    let resp = Response::Error("status is only available on cluster nodes".into());
                    let mut out = serde_json::to_string(&resp)?;
                    out.push('\n');
                    write_half.write_all(out.as_bytes()).await?;
                    continue;
                };
                if cmd.is_read() {
                    // Reads go straight to memory: the map only ever holds
                    // writes that are already durable.
                    Response::Value(store.read().unwrap().apply_read(&cmd))
                } else {
                    let (done, wait) = oneshot::channel();
                    if tx.send(PendingWrite { cmd, done }).await.is_err() {
                        Response::Error("server is shutting down".into())
                    } else {
                        match wait.await {
                            Ok(prev) => Response::Value(prev),
                            Err(_) => Response::Error("write failed".into()),
                        }
                    }
                }
            }
        };
        let mut out = serde_json::to_string(&resp)?;
        out.push('\n');
        write_half.write_all(out.as_bytes()).await?;
    }
    Ok(())
}
