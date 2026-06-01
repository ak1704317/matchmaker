/*!
 * Matchmaker Load Simulation Script
 *
 * Spawns thousands of concurrent async tasks that:
 *   1. Join the matchmaking queue with randomized MMR profiles
 *   2. Optionally simulate player abandonment
 *   3. Collect latency metrics and print a final report
 *
 * Usage:
 *   MM_HOST=http://localhost:3000 MM_PLAYERS=5000 MM_CONCURRENCY=200 \
 *     cargo run --release --bin simulate
 *
 * MMR distribution modelled:
 *   Bronze  (0-600):     20%
 *   Silver  (601-1200):  35%
 *   Gold   (1201-1800):  25%
 *   Plat   (1801-2400):  15%
 *   Diamond(2401-3000):   5%
 */

use hyper::{Body, Client, Method, Request, Uri};
use hyper::client::HttpConnector;
use rand::{Rng, SeedableRng};
use rand::rngs::StdRng;
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, time::sleep};

const DEFAULT_HOST: &str = "http://127.0.0.1:3000";
const DEFAULT_PLAYERS: u64 = 5_000;
const DEFAULT_CONCURRENCY: usize = 300;
const ABANDON_RATE: f64 = 0.05;
const THINK_TIME_MAX_MS: u64 = 2_000;

// ─── Shared counters ───────────────────────────────────────────────────────────
struct SimStats {
    joins_ok: AtomicU64,
    joins_err: AtomicU64,
    leaves_ok: AtomicU64,
    total_latency_us: AtomicU64,
    min_latency_us: AtomicU64,
    max_latency_us: AtomicU64,
}

impl SimStats {
    fn new() -> Self {
        Self {
            joins_ok: AtomicU64::new(0),
            joins_err: AtomicU64::new(0),
            leaves_ok: AtomicU64::new(0),
            total_latency_us: AtomicU64::new(0),
            min_latency_us: AtomicU64::new(u64::MAX),
            max_latency_us: AtomicU64::new(0),
        }
    }

    fn record_latency(&self, us: u64) {
        self.total_latency_us.fetch_add(us, Ordering::Relaxed);
        let mut cur = self.min_latency_us.load(Ordering::Relaxed);
        while us < cur {
            match self.min_latency_us.compare_exchange_weak(cur, us, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        let mut cur = self.max_latency_us.load(Ordering::Relaxed);
        while us > cur {
            match self.max_latency_us.compare_exchange_weak(cur, us, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
    }
}

// ─── HTTP helpers ─────────────────────────────────────────────────────────────
type HyperClient = Client<HttpConnector>;

async fn post_json(client: &HyperClient, url: &str, body: &str) -> Result<String, String> {
    let req = Request::builder()
        .method(Method::POST)
        .uri(url.parse::<Uri>().map_err(|e| e.to_string())?)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .map_err(|e| e.to_string())?;

    let resp = tokio::time::timeout(
        Duration::from_secs(10),
        client.request(req),
    )
    .await
    .map_err(|_| "timeout".to_string())?
    .map_err(|e| e.to_string())?;

    let status = resp.status();
    let bytes = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&bytes).to_string();

    if status.is_success() {
        Ok(text)
    } else {
        Err(format!("HTTP {}: {}", status, text))
    }
}

async fn get_json(client: &HyperClient, url: &str) -> Result<String, String> {
    let req = Request::builder()
        .method(Method::GET)
        .uri(url.parse::<Uri>().map_err(|e| e.to_string())?)
        .body(Body::empty())
        .map_err(|e| e.to_string())?;

    let resp = tokio::time::timeout(
        Duration::from_secs(10),
        client.request(req),
    )
    .await
    .map_err(|_| "timeout".to_string())?
    .map_err(|e| e.to_string())?;

    let bytes = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| e.to_string())?;
    Ok(String::from_utf8_lossy(&bytes).to_string())
}

// ─── MMR distribution ─────────────────────────────────────────────────────────
fn sample_mmr(rng: &mut impl Rng) -> f64 {
    let roll: f64 = rng.gen();
    match roll {
        r if r < 0.20 => rng.gen_range(0.0..600.0),
        r if r < 0.55 => rng.gen_range(600.0..1200.0),
        r if r < 0.80 => rng.gen_range(1200.0..1800.0),
        r if r < 0.95 => rng.gen_range(1800.0..2400.0),
        _ => rng.gen_range(2400.0..3000.0),
    }
}

fn sample_region(rng: &mut impl Rng) -> &'static str {
    let regions = ["us-east", "us-west", "eu-west", "ap-south", "sa-east"];
    regions[rng.gen_range(0..regions.len())]
}

// ─── Player simulation ────────────────────────────────────────────────────────
#[derive(Serialize)]
struct JoinRequest {
    name: String,
    mmr: f64,
    region: String,
}

#[derive(Deserialize)]
struct JoinResponse {
    player_id: String,
}

async fn simulate_player(
    client: HyperClient,
    host: String,
    player_num: u64,
    stats: Arc<SimStats>,
) {
    let mut rng = StdRng::from_entropy();
    let mmr = sample_mmr(&mut rng);
    let region = sample_region(&mut rng);
    let abandon = rng.gen_bool(ABANDON_RATE);

    let think_ms = rng.gen_range(0..THINK_TIME_MAX_MS);
    sleep(Duration::from_millis(think_ms)).await;

    let body = serde_json::json!({
        "name": format!("Player_{}", player_num),
        "mmr": mmr,
        "region": region,
    }).to_string();

    let t0 = Instant::now();
    let result = post_json(&client, &format!("{}/queue/join", host), &body).await;
    let latency_us = t0.elapsed().as_micros() as u64;
    stats.record_latency(latency_us);

    match result {
        Ok(body) => {
            stats.joins_ok.fetch_add(1, Ordering::Relaxed);
            if abandon {
                if let Ok(jr) = serde_json::from_str::<JoinResponse>(&body) {
                    let wait_ms = rng.gen_range(500..3000u64);
                    sleep(Duration::from_millis(wait_ms)).await;
                    let leave_url = format!("{}/queue/leave/{}", host, jr.player_id);
                    if post_json(&client, &leave_url, "{}").await.is_ok() {
                        stats.leaves_ok.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
        Err(e) => {
            if player_num % 500 == 0 {
                eprintln!("Player {} error: {}", player_num, e);
            }
            stats.joins_err.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// ─── Status poller ────────────────────────────────────────────────────────────
async fn poll_status(host: String, interval_ms: u64, stop: Arc<AtomicU64>) {
    let client = Client::new();
    let mut prev_matches = 0u64;
    let mut prev_t = Instant::now();

    while stop.load(Ordering::Relaxed) == 0 {
        sleep(Duration::from_millis(interval_ms)).await;

        if let Ok(body) = get_json(&client, &format!("{}/status", host)).await {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) {
                let pool = v["pool_size"].as_u64().unwrap_or(0);
                let formed = v["matches_formed"].as_u64().unwrap_or(0);
                let avg_wait = v["avg_wait_ms"].as_u64().unwrap_or(0);
                let elapsed = prev_t.elapsed().as_secs_f64();
                let rate = (formed.saturating_sub(prev_matches)) as f64 / elapsed;
                prev_matches = formed;
                prev_t = Instant::now();

                println!(
                    "[LIVE] pool={:>5} | matches={:>6} | match_rate={:.1}/s | avg_wait={}ms",
                    pool, formed, rate, avg_wait
                );
            }
        }
    }
}

// ─── Main ─────────────────────────────────────────────────────────────────────
#[tokio::main]
async fn main() {
    let host = std::env::var("MM_HOST").unwrap_or_else(|_| DEFAULT_HOST.to_string());
    let total_players: u64 = std::env::var("MM_PLAYERS")
        .ok().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_PLAYERS);
    let concurrency: usize = std::env::var("MM_CONCURRENCY")
        .ok().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_CONCURRENCY);

    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  5v5 Matchmaker Load Simulation");
    println!("  Host:        {}", host);
    println!("  Players:     {}", total_players);
    println!("  Concurrency: {}", concurrency);
    println!("  Abandon rate: {:.0}%", ABANDON_RATE * 100.0);
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");

    // Verify server reachable
    let probe_client = Client::new();
    match get_json(&probe_client, &format!("{}/status", host)).await {
        Ok(_) => println!("✓ Server reachable\n"),
        Err(e) => {
            eprintln!("✗ Cannot reach {}: {}", host, e);
            eprintln!("  Start server: cargo run --release --bin server");
            std::process::exit(1);
        }
    }

    let stats = Arc::new(SimStats::new());
    let sem = Arc::new(Semaphore::new(concurrency));
    let stop_flag = Arc::new(AtomicU64::new(0));

    // Live poller
    {
        let h = host.clone();
        let flag = stop_flag.clone();
        tokio::spawn(async move { poll_status(h, 2_000, flag).await });
    }

    let sim_start = Instant::now();
    let mut handles = Vec::with_capacity(total_players as usize);

    for i in 0..total_players {
        let permit = sem.clone().acquire_owned().await.unwrap();
        // Each task gets its own hyper Client (cheap, shares connection pool via Arc internally)
        let client = Client::new();
        let h = host.clone();
        let s = stats.clone();

        let handle = tokio::spawn(async move {
            simulate_player(client, h, i, s).await;
            drop(permit);
        });
        handles.push(handle);
    }

    for handle in handles { let _ = handle.await; }
    stop_flag.store(1, Ordering::Relaxed);
    sleep(Duration::from_secs(2)).await;

    let elapsed = sim_start.elapsed();
    let joins_ok = stats.joins_ok.load(Ordering::Relaxed);
    let joins_err = stats.joins_err.load(Ordering::Relaxed);
    let leaves_ok = stats.leaves_ok.load(Ordering::Relaxed);
    let total_lat = stats.total_latency_us.load(Ordering::Relaxed);
    let min_lat = stats.min_latency_us.load(Ordering::Relaxed);
    let max_lat = stats.max_latency_us.load(Ordering::Relaxed);
    let avg_lat = if joins_ok > 0 { total_lat / joins_ok } else { 0 };

    // Final server status
    let final_status = get_json(&Client::new(), &format!("{}/status", host))
        .await
        .ok()
        .and_then(|b| serde_json::from_str::<serde_json::Value>(&b).ok());

    println!("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  SIMULATION RESULTS");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  Total elapsed:       {:.2}s", elapsed.as_secs_f64());
    println!("  Throughput:          {:.0} joins/s", joins_ok as f64 / elapsed.as_secs_f64());
    println!("  Joins OK:            {}", joins_ok);
    println!("  Joins ERR:           {}", joins_err);
    println!("  Abandons processed:  {}", leaves_ok);
    println!("  Avg latency:         {:.2}ms", avg_lat as f64 / 1000.0);
    println!("  Min latency:         {:.2}ms", min_lat as f64 / 1000.0);
    println!("  Max latency:         {:.2}ms", max_lat as f64 / 1000.0);

    if let Some(status) = final_status {
        println!("\n  ── Server State ──────────────────────────────────");
        println!("  Players still in queue: {}", status["pool_size"]);
        println!("  Matches formed total:   {}", status["matches_formed"]);
        println!("  Server avg wait:        {}ms", status["avg_wait_ms"]);
        println!("\n  MMR Distribution in remaining queue:");
        if let Some(dist) = status["mmr_distribution"].as_object() {
            let mut buckets: Vec<_> = dist.iter().collect();
            buckets.sort_by_key(|(k, _)| k.to_string());
            for (bucket, count) in buckets {
                let n = count.as_u64().unwrap_or(0);
                let bar = "█".repeat((n / 2) as usize);
                println!("    {:>12}: {:>4} {}", bucket, n, bar);
            }
        }
    }
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
}
