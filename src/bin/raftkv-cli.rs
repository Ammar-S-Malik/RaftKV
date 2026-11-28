//! Command-line client.
//!
//!     raftkv-cli [--addr HOST:PORT] get KEY
//!     raftkv-cli [--addr HOST:PORT] put KEY VALUE
//!     raftkv-cli [--addr HOST:PORT] del KEY

use raftkv::client::Client;
use raftkv::protocol::Response;

fn usage() -> ! {
    eprintln!("usage: raftkv-cli [--addr HOST:PORT] (get KEY | put KEY VALUE | del KEY)");
    std::process::exit(2);
}

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut addr = "127.0.0.1:7000".to_string();
    if args.first().map(String::as_str) == Some("--addr") {
        if args.len() < 2 {
            usage();
        }
        addr = args[1].clone();
        args.drain(..2);
    }

    let mut client = Client::connect(&addr).unwrap_or_else(|e| {
        eprintln!("could not connect to {addr}: {e}");
        std::process::exit(1);
    });
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["get", key] => client.get(key),
        ["put", key, value] => client.put(key, value),
        ["del", key] | ["delete", key] => client.delete(key),
        _ => usage(),
    };
    match result {
        Ok(Response::Value(Some(v))) => println!("{v}"),
        Ok(Response::Value(None)) => println!("(nil)"),
        Ok(Response::Error(e)) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("request failed: {e}");
            std::process::exit(1);
        }
    }
}
