//! Closed-loop etcd load generator over native gRPC, matching raftkv-bench's
//! workload: N clients, each with its own connection and one request in flight,
//! random keys from a fixed key space, fixed-size values, a read fraction.
//! Reads are etcd's default range request, which is linearizable.
//!
//! usage: etcd-grpc-bench ENDPOINT CLIENTS READ_FRACTION SECONDS [KEYS] [VALUE_SIZE]

use etcd_client::Client;
use rand::Rng;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let endpoint = a[1].clone();
    let clients: usize = a[2].parse().unwrap();
    let reads: f64 = a[3].parse().unwrap();
    let secs: u64 = a[4].parse().unwrap();
    let keys: usize = a.get(5).map(|s| s.parse().unwrap()).unwrap_or(1000);
    let vsize: usize = a.get(6).map(|s| s.parse().unwrap()).unwrap_or(100);
    let value = "x".repeat(vsize);

    // Preload every key so reads hit existing values (raftkv-bench reads may
    // miss early on; preloading only makes etcd's reads slightly more work).
    let mut c = Client::connect([endpoint.as_str()], None).await.unwrap();
    for k in 0..keys {
        c.put(format!("key{k}"), value.clone(), None).await.unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut tasks = Vec::new();
    for _ in 0..clients {
        let (ep, value) = (endpoint.clone(), value.clone());
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect([ep.as_str()], None).await.unwrap();
            let mut lat = Vec::new();
            let mut errors = 0u64;
            while Instant::now() < deadline {
                let (read, k) = {
                    let mut r = rand::thread_rng();
                    (r.gen_bool(reads), r.gen_range(0..keys))
                };
                let key = format!("key{k}");
                let t = Instant::now();
                let ok = if read { c.get(key, None).await.is_ok() } else { c.put(key, value.clone(), None).await.is_ok() };
                if ok { lat.push(t.elapsed()) } else { errors += 1 }
            }
            (lat, errors)
        }));
    }
    let (mut all, mut errors) = (Vec::new(), 0);
    for t in tasks {
        let (l, e) = t.await.unwrap();
        all.extend(l);
        errors += e;
    }
    all.sort();
    let pct = |p: f64| all[((all.len() as f64 * p) as usize).min(all.len() - 1)].as_secs_f64() * 1000.0;
    println!("total: {} ops in {}s = {} ops/s, {} errors", all.len(), secs, all.len() as u64 / secs, errors);
    println!("latency: p50 {:.2} ms, p99 {:.2} ms", pct(0.50), pct(0.99));
}
