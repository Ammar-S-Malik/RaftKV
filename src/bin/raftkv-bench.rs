//! Load generator for a raftkv cluster.
//!
//!     raftkv-bench --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//!                  [--clients 16] [--seconds 20] [--keys 1000] [--value-size 100] [--reads 0.5]
//!
//! Each client is a thread with its own connection, sending one request at a
//! time as fast as it can. Every second it prints that second's throughput and
//! latency; at the end it prints totals, latency percentiles, and the longest
//! stall (the longest stretch with no request finishing), which is how long a
//! leader failover took from the clients' point of view.

use raftkv::client::ClusterClient;
use raftkv::protocol::{Request, Response};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct Opts {
    cluster: Vec<String>,
    clients: usize,
    seconds: u64,
    keys: u64,
    value_size: usize,
    reads: f64,
}

fn usage(err: &str) -> ! {
    if !err.is_empty() {
        eprintln!("error: {err}");
    }
    eprintln!(
        "usage: raftkv-bench --cluster ADDR,ADDR,... [--clients N] [--seconds N] [--keys N] \
         [--value-size BYTES] [--reads FRACTION]"
    );
    std::process::exit(2);
}

fn num<T: std::str::FromStr>(flag: &str, v: &str) -> T {
    v.parse().unwrap_or_else(|_| usage(&format!("bad value for {flag}")))
}

fn parse() -> Opts {
    let mut o = Opts { cluster: vec![], clients: 16, seconds: 20, keys: 1000, value_size: 100, reads: 0.0 };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().unwrap_or_else(|| usage(&format!("{flag} needs a value")));
        match flag.as_str() {
            "--cluster" => o.cluster = v.split(',').map(|s| s.trim().to_string()).collect(),
            "--clients" => o.clients = num(&flag, &v),
            "--seconds" => o.seconds = num(&flag, &v),
            "--keys" => o.keys = num(&flag, &v),
            "--value-size" => o.value_size = num(&flag, &v),
            "--reads" => o.reads = num(&flag, &v),
            _ => usage(&format!("unknown argument {flag}")),
        }
    }
    if o.cluster.is_empty() {
        usage("--cluster is required");
    }
    o
}

/// Latencies (microseconds) of requests that finished in each second.
#[derive(Default)]
struct Second {
    latencies: Vec<u32>,
    errors: u64,
}

fn percentile(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

fn main() {
    let o = parse();
    let seconds = Arc::new(Mutex::new((0..=o.seconds + 30).map(|_| Second::default()).collect::<Vec<_>>()));
    let finish_times = Arc::new(Mutex::new(Vec::<u64>::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let seed = Arc::new(AtomicU64::new(0x9E37_79B9_7F4A_7C15));
    let start = Instant::now();
    println!(
        "{} clients, {} keys, {}-byte values, {:.0}% reads, {} seconds",
        o.clients,
        o.keys,
        o.value_size,
        o.reads * 100.0,
        o.seconds
    );

    let workers: Vec<_> = (0..o.clients)
        .map(|_| {
            let (seconds, finish_times, stop, seed) =
                (seconds.clone(), finish_times.clone(), stop.clone(), seed.clone());
            let (cluster, keys, value, reads) =
                (o.cluster.clone(), o.keys, "x".repeat(o.value_size), o.reads);
            std::thread::spawn(move || {
                let mut client = ClusterClient::new(cluster);
                let mut rng = seed.fetch_add(0x2545_F491_4F6C_DD1D, Ordering::Relaxed) | 1;
                let mut mine = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    // xorshift: a tiny, good-enough random number generator.
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = format!("key{}", rng % keys);
                    let read = (rng >> 32) as f64 / u32::MAX as f64 <= reads;
                    let req = if read { Request::Get { key } } else { Request::Put { key, value: value.clone() } };
                    let t0 = Instant::now();
                    let ok = matches!(client.call(req), Ok(Response::Value(_)));
                    let done = start.elapsed();
                    let sec = done.as_secs() as usize;
                    let mut s = seconds.lock().unwrap();
                    if let Some(bucket) = s.get_mut(sec) {
                        if ok {
                            bucket.latencies.push(t0.elapsed().as_micros() as u32);
                        } else {
                            bucket.errors += 1;
                        }
                    }
                    drop(s);
                    if ok {
                        mine.push(done.as_micros() as u64);
                    }
                }
                finish_times.lock().unwrap().extend(mine);
            })
        })
        .collect();

    // Print each second as it ends.
    for sec in 0..o.seconds as usize {
        let target = Duration::from_secs(sec as u64 + 1);
        if let Some(wait) = target.checked_sub(start.elapsed()) {
            std::thread::sleep(wait);
        }
        let s = seconds.lock().unwrap();
        let mut l = s[sec].latencies.clone();
        let errors = s[sec].errors;
        drop(s);
        l.sort_unstable();
        println!(
            "t={:>3}s  {:>7} ops/s  p50 {:>7.2} ms  p99 {:>7.2} ms  max {:>8.2} ms{}",
            sec + 1,
            l.len(),
            percentile(&l, 0.50),
            percentile(&l, 0.99),
            percentile(&l, 1.0),
            if errors > 0 { format!("  ({errors} errors)") } else { String::new() }
        );
    }
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.join().unwrap();
    }

    // Totals over the timed window.
    let s = seconds.lock().unwrap();
    let mut all: Vec<u32> = s[..o.seconds as usize].iter().flat_map(|b| b.latencies.iter().copied()).collect();
    let errors: u64 = s[..o.seconds as usize].iter().map(|b| b.errors).sum();
    all.sort_unstable();
    let mut times = finish_times.lock().unwrap().clone();
    times.retain(|&t| t < o.seconds * 1_000_000);
    times.sort_unstable();
    let (mut gap, mut gap_at) = (0u64, 0u64);
    let mut prev = 0u64;
    for &t in &times {
        if t - prev > gap {
            gap = t - prev;
            gap_at = prev;
        }
        prev = t;
    }
    println!("---");
    println!(
        "total: {} ops in {}s = {:.0} ops/s, {} errors",
        all.len(),
        o.seconds,
        all.len() as f64 / o.seconds as f64,
        errors
    );
    println!(
        "latency: p50 {:.2} ms, p90 {:.2} ms, p99 {:.2} ms, p99.9 {:.2} ms, max {:.2} ms",
        percentile(&all, 0.50),
        percentile(&all, 0.90),
        percentile(&all, 0.99),
        percentile(&all, 0.999),
        percentile(&all, 1.0)
    );
    println!(
        "longest stall (no request finished): {:.0} ms, starting at t={:.2}s",
        gap as f64 / 1000.0,
        gap_at as f64 / 1_000_000.0
    );
}
