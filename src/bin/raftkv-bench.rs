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
//!
//! With `--etcd`, the same workload is sent to an etcd cluster instead (through
//! etcd's JSON HTTP API: `/v3/kv/put` and `/v3/kv/range`, which is a
//! linearizable read by default), so both systems are measured by the same code.
//!
//!     raftkv-bench --etcd --cluster 127.0.0.1:2379,127.0.0.1:22379,127.0.0.1:32379

use raftkv::client::ClusterClient;
use raftkv::protocol::{Request, Response};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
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
    etcd: bool,
}

fn usage(err: &str) -> ! {
    if !err.is_empty() {
        eprintln!("error: {err}");
    }
    eprintln!(
        "usage: raftkv-bench --cluster ADDR,ADDR,... [--clients N] [--seconds N] [--keys N] \
         [--value-size BYTES] [--reads FRACTION] [--etcd]"
    );
    std::process::exit(2);
}

fn num<T: std::str::FromStr>(flag: &str, v: &str) -> T {
    v.parse().unwrap_or_else(|_| usage(&format!("bad value for {flag}")))
}

fn parse() -> Opts {
    let mut o =
        Opts { cluster: vec![], clients: 16, seconds: 20, keys: 1000, value_size: 100, reads: 0.0, etcd: false };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        if flag == "--etcd" {
            o.etcd = true;
            continue;
        }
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

/// What the benchmark talks to.
enum Target {
    Raftkv(ClusterClient),
    Etcd(EtcdClient),
}

impl Target {
    /// Run one get or put; true if it succeeded.
    fn run(&mut self, read: bool, key: String, value: &str) -> bool {
        match self {
            Target::Raftkv(c) => {
                let req = if read { Request::Get { key } } else { Request::Put { key, value: value.to_string() } };
                matches!(c.call(req), Ok(Response::Value(_)))
            }
            Target::Etcd(c) => {
                let k = base64(key.as_bytes());
                let (path, body) = if read {
                    ("/v3/kv/range", format!("{{\"key\":\"{k}\"}}"))
                } else {
                    ("/v3/kv/put", format!("{{\"key\":\"{k}\",\"value\":\"{}\"}}", base64(value.as_bytes())))
                };
                c.post(path, &body).is_ok()
            }
        }
    }
}

/// A minimal HTTP/1.1 client for etcd's JSON API, with one kept-alive
/// connection. Any etcd member can take any request (followers forward writes
/// to the leader themselves), so on an error it just moves to the next member.
struct EtcdClient {
    endpoints: Vec<String>,
    next: usize,
    conn: Option<(BufReader<TcpStream>, TcpStream)>,
}

impl EtcdClient {
    fn new(endpoints: Vec<String>, start: usize) -> Self {
        EtcdClient { next: start % endpoints.len(), endpoints, conn: None }
    }

    fn post(&mut self, path: &str, body: &str) -> io::Result<String> {
        let mut last = io::Error::other("no endpoint");
        for _ in 0..self.endpoints.len() * 2 {
            match self.try_post(path, body) {
                Ok(b) => return Ok(b),
                Err(e) => {
                    last = e;
                    self.conn = None;
                    self.next = (self.next + 1) % self.endpoints.len();
                }
            }
        }
        Err(last)
    }

    fn try_post(&mut self, path: &str, body: &str) -> io::Result<String> {
        if self.conn.is_none() {
            let s = TcpStream::connect(&self.endpoints[self.next])?;
            s.set_nodelay(true)?;
            s.set_read_timeout(Some(Duration::from_secs(5)))?;
            self.conn = Some((BufReader::new(s.try_clone()?), s));
        }
        let host = self.endpoints[self.next].clone();
        let (r, w) = self.conn.as_mut().unwrap();
        write!(
            w,
            "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )?;
        let mut line = String::new();
        r.read_line(&mut line)?;
        let ok = line.split(' ').nth(1) == Some("200");
        let (mut len, mut chunked) = (0usize, false);
        loop {
            line.clear();
            if r.read_line(&mut line)? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let h = line.trim_end().to_ascii_lowercase();
            if h.is_empty() {
                break;
            }
            if let Some(v) = h.strip_prefix("content-length:") {
                len = v.trim().parse().unwrap_or(0);
            }
            if h.starts_with("transfer-encoding:") && h.contains("chunked") {
                chunked = true;
            }
        }
        let mut out = Vec::new();
        if chunked {
            loop {
                line.clear();
                r.read_line(&mut line)?;
                let n = usize::from_str_radix(line.trim(), 16).map_err(io::Error::other)?;
                let mut chunk = vec![0; n + 2];
                r.read_exact(&mut chunk)?;
                if n == 0 {
                    break;
                }
                out.extend_from_slice(&chunk[..n]);
            }
        } else {
            out.resize(len, 0);
            r.read_exact(&mut out)?;
        }
        let text = String::from_utf8_lossy(&out).into_owned();
        if ok {
            Ok(text)
        } else {
            Err(io::Error::other(format!("etcd: {}", line.trim())))
        }
    }
}

fn base64(bytes: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut s = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for c in bytes.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            s.push(if i <= c.len() { T[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    s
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
        "{}: {} clients, {} keys, {}-byte values, {:.0}% reads, {} seconds",
        if o.etcd { "etcd" } else { "raftkv" },
        o.clients,
        o.keys,
        o.value_size,
        o.reads * 100.0,
        o.seconds
    );

    let workers: Vec<_> = (0..o.clients)
        .map(|i| {
            let (seconds, finish_times, stop, seed) =
                (seconds.clone(), finish_times.clone(), stop.clone(), seed.clone());
            let (cluster, keys, value, reads, etcd) =
                (o.cluster.clone(), o.keys, "x".repeat(o.value_size), o.reads, o.etcd);
            std::thread::spawn(move || {
                let mut client = if etcd {
                    Target::Etcd(EtcdClient::new(cluster, i))
                } else {
                    Target::Raftkv(ClusterClient::new(cluster))
                };
                let mut rng = seed.fetch_add(0x2545_F491_4F6C_DD1D, Ordering::Relaxed) | 1;
                let mut mine = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    // xorshift: a tiny, good-enough random number generator.
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = format!("key{}", rng % keys);
                    let read = (rng >> 32) as f64 / u32::MAX as f64 <= reads;
                    let t0 = Instant::now();
                    let ok = client.run(read, key, &value);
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
