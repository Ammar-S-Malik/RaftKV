//! Command-line client.
//!
//! Talk to a Raft cluster (finds the leader and follows redirects on its own):
//!
//!     raftkv-cli --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 put color blue
//!     raftkv-cli --cluster ... get color
//!     raftkv-cli --cluster ... del color
//!     raftkv-cli --cluster ... status          (role, term and log position of every node)
//!
//! Or talk to a single server (the Phase 1 store, or one cluster node directly):
//!
//!     raftkv-cli --addr 127.0.0.1:7000 get color
//!
//! The cluster can also be given in the RAFTKV_CLUSTER environment variable.

use raftkv::client::{Client, ClusterClient};
use raftkv::protocol::Response;

fn usage() -> ! {
    eprintln!(
        "usage: raftkv-cli [--cluster ADDR,ADDR,... | --addr ADDR] (get KEY | put KEY VALUE | del KEY | status)"
    );
    std::process::exit(2);
}

fn fail(msg: impl std::fmt::Display) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(1);
}

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut cluster: Option<Vec<String>> =
        std::env::var("RAFTKV_CLUSTER").ok().map(|s| s.split(',').map(String::from).collect());
    let mut addr: Option<String> = None;
    while args.len() >= 2 && args[0].starts_with("--") {
        match args[0].as_str() {
            "--cluster" => cluster = Some(args[1].split(',').map(|s| s.trim().to_string()).collect()),
            "--addr" => addr = Some(args[1].clone()),
            _ => usage(),
        }
        args.drain(..2);
    }
    let cmd: Vec<&str> = args.iter().map(String::as_str).collect();

    let result = match (addr, cluster) {
        (Some(addr), _) => {
            let mut c = Client::connect(&addr).unwrap_or_else(|e| fail(format!("can't connect to {addr}: {e}")));
            match cmd.as_slice() {
                ["get", key] => c.get(key),
                ["put", key, value] => c.put(key, value),
                ["del", key] | ["delete", key] => c.delete(key),
                ["status"] => c.call(&raftkv::protocol::Request::Status),
                _ => usage(),
            }
        }
        (None, Some(nodes)) => {
            if cmd.as_slice() == ["status"] {
                return print_status(&nodes);
            }
            let mut c = ClusterClient::new(nodes);
            match cmd.as_slice() {
                ["get", key] => c.get(key),
                ["put", key, value] => c.put(key, value),
                ["del", key] | ["delete", key] => c.delete(key),
                _ => usage(),
            }
        }
        (None, None) => {
            let mut c = Client::connect("127.0.0.1:7000").unwrap_or_else(|e| fail(format!("can't connect: {e}")));
            match cmd.as_slice() {
                ["get", key] => c.get(key),
                ["put", key, value] => c.put(key, value),
                ["del", key] | ["delete", key] => c.delete(key),
                _ => usage(),
            }
        }
    };
    match result {
        Ok(Response::Value(Some(v))) => println!("{v}"),
        Ok(Response::Value(None)) => println!("(nil)"),
        Ok(Response::Status(s)) => println!("{s:?}"),
        Ok(Response::NotLeader { leader }) => {
            fail(format!("this node is not the leader (leader: {})", leader.as_deref().unwrap_or("unknown")))
        }
        Ok(Response::Error(e)) => fail(e),
        Err(e) => fail(format!("request failed: {e}")),
    }
}

fn print_status(nodes: &[String]) {
    println!(
        "{:<22} {:>4}  {:<9} {:>6}  {:>6}  {:>8}  {:>8}  {:>8}",
        "node", "id", "role", "term", "leader", "commit", "last log", "snapshot"
    );
    for addr in nodes {
        match ClusterClient::status(addr) {
            Ok(s) => println!(
                "{:<22} {:>4}  {:<9} {:>6}  {:>6}  {:>8}  {:>8}  {:>8}",
                addr,
                s.id,
                s.role,
                s.term,
                s.leader.map_or("-".to_string(), |l| l.to_string()),
                s.commit_index,
                s.last_log_index,
                s.snapshot_index
            ),
            Err(e) => println!("{addr:<22}  down ({e})"),
        }
    }
}
