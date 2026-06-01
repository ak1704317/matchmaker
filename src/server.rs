/*!
 * 5v5 Real-Time Competitive Matchmaking Engine
 *
 * Architecture:
 *  - Axum 0.6 HTTP server (join / leave / status / metrics / recent-matches)
 *  - DashMap<Uuid, PlayerEntry> as the concurrent player pool (64-shard lock)
 *  - N async worker tasks that race to pop 10 players and form a match
 *  - Atomic eviction via compare_exchange on a per-entry `claimed` AtomicBool
 *  - Skill-bracket bucketing + time-based window relaxation (quality vs speed)
 *  - Prometheus-style /metrics endpoint using lock-free atomics only
 */

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use dashmap::DashMap;
use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use rand::rngs::StdRng;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::time::sleep;
use tracing::info;
use uuid::Uuid;

// ─── Constants ────────────────────────────────────────────────────────────────
const INITIAL_MMR_WINDOW: f64 = 150.0;
const MAX_MMR_WINDOW: f64 = 800.0;
const RELAX_START_SECS: f64 = 10.0;
const RELAX_FULL_SECS: f64 = 60.0;
const WORKER_COUNT: usize = 8;
const WORKER_SLEEP_US: u64 = 500;
const MATCH_SIZE: usize = 10;
const TEAM_SIZE: usize = 5;

// ─── Data Structures ──────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Player {
    pub id: Uuid,
    pub name: String,
    pub mmr: f64,
    pub region: String,
}

struct PlayerEntry {
    player: Player,
    queued_at: Instant,
    claimed: AtomicBool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchResult {
    pub match_id: Uuid,
    pub team_a: Vec<Player>,
    pub team_b: Vec<Player>,
    pub avg_mmr_a: f64,
    pub avg_mmr_b: f64,
    pub mmr_delta: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueResponse {
    pub player_id: Uuid,
    pub position_estimate: usize,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub name: String,
    pub mmr: f64,
    pub region: String,
}

#[derive(Clone)]
pub struct AppState {
    pool: Arc<DashMap<Uuid, PlayerEntry>>,
    matches: Arc<Mutex<Vec<MatchResult>>>,
    metrics: Arc<Metrics>,
}

#[derive(Default)]
struct Metrics {
    players_queued_total: AtomicU64,
    players_dequeued_total: AtomicU64,
    matches_formed_total: AtomicU64,
    total_wait_ms: AtomicU64,
}

// ─── Algorithm ────────────────────────────────────────────────────────────────

/// Linearly expand the MMR search window as a player waits longer.
fn mmr_window(wait_secs: f64) -> f64 {
    if wait_secs <= RELAX_START_SECS {
        return INITIAL_MMR_WINDOW;
    }
    let t = ((wait_secs - RELAX_START_SECS) / (RELAX_FULL_SECS - RELAX_START_SECS)).min(1.0);
    INITIAL_MMR_WINDOW + t * (MAX_MMR_WINDOW - INITIAL_MMR_WINDOW)
}

/// Snake-draft 10 MMR-sorted players into two balanced teams.
/// Returns (quality_score, team_a, team_b).
fn balance_teams(mut players: Vec<Player>) -> (f64, Vec<Player>, Vec<Player>) {
    players.sort_by(|a, b| b.mmr.partial_cmp(&a.mmr).unwrap());

    // Snake-draft indices: A=0,3,4,7,8  B=1,2,5,6,9
    let a_idx = [0usize, 3, 4, 7, 8];
    let b_idx = [1usize, 2, 5, 6, 9];

    let team_a: Vec<Player> = a_idx.iter().map(|&i| players[i].clone()).collect();
    let team_b: Vec<Player> = b_idx.iter().map(|&i| players[i].clone()).collect();

    let avg = |t: &[Player]| t.iter().map(|p| p.mmr).sum::<f64>() / t.len() as f64;
    let stddev = |t: &[Player], mean: f64| {
        (t.iter().map(|p| (p.mmr - mean).powi(2)).sum::<f64>() / t.len() as f64).sqrt()
    };

    let avg_a = avg(&team_a);
    let avg_b = avg(&team_b);
    let score = (avg_a - avg_b).abs()
        + stddev(&team_a, avg_a) * 0.5
        + stddev(&team_b, avg_b) * 0.5;

    (score, team_a, team_b)
}

/// Worker: continuously scan pool and atomically claim+form matches.
async fn matchmaker_worker(state: AppState, worker_id: usize) {
    let mut rng = StdRng::from_entropy();

    loop {
        sleep(Duration::from_micros(WORKER_SLEEP_US + rng.gen_range(0..200))).await;

        let pool = &state.pool;
        if pool.len() < MATCH_SIZE {
            continue;
        }

        // Fast read-pass: snapshot candidates (id, mmr, wait_secs), no claims yet
        let mut candidates: Vec<(Uuid, f64, f64)> = pool
            .iter()
            .filter(|e| !e.claimed.load(Ordering::Relaxed))
            .map(|e| {
                let wait = e.queued_at.elapsed().as_secs_f64();
                (e.player.id, e.player.mmr, wait)
            })
            .collect();

        if candidates.len() < MATCH_SIZE {
            continue;
        }

        // Sort by wait time descending → pivot = longest-waiting player
        candidates.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap());
        let (pivot_id, pivot_mmr, pivot_wait) = candidates[0];
        let window = mmr_window(pivot_wait);

        // Collect up to MATCH_SIZE players within MMR window
        let mut selected_ids: Vec<Uuid> = Vec::with_capacity(MATCH_SIZE);
        selected_ids.push(pivot_id);
        for (id, mmr, _) in &candidates[1..] {
            if (mmr - pivot_mmr).abs() <= window {
                selected_ids.push(*id);
            }
            if selected_ids.len() == MATCH_SIZE { break; }
        }

        if selected_ids.len() < MATCH_SIZE { continue; }

        // Atomically claim all 10 (CAS; release all on any failure)
        let mut claimed: Vec<Uuid> = Vec::with_capacity(MATCH_SIZE);
        let mut failed = false;

        for id in &selected_ids {
            if let Some(entry) = pool.get(id) {
                if entry.claimed
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    claimed.push(*id);
                } else {
                    failed = true;
                    break;
                }
            } else {
                failed = true;
                break;
            }
        }

        if failed || claimed.len() < MATCH_SIZE {
            for id in &claimed {
                if let Some(e) = pool.get(id) {
                    e.claimed.store(false, Ordering::Release);
                }
            }
            continue;
        }

        // Remove from pool and collect players
        let mut players: Vec<Player> = Vec::with_capacity(MATCH_SIZE);
        let mut total_wait_ms: u64 = 0;

        for id in &claimed {
            if let Some((_, entry)) = pool.remove(id) {
                total_wait_ms += entry.queued_at.elapsed().as_millis() as u64;
                players.push(entry.player);
            }
        }

        if players.len() < MATCH_SIZE { continue; }

        // Balance teams
        let (score, team_a, team_b) = balance_teams(players);
        let avg_a = team_a.iter().map(|p| p.mmr).sum::<f64>() / TEAM_SIZE as f64;
        let avg_b = team_b.iter().map(|p| p.mmr).sum::<f64>() / TEAM_SIZE as f64;

        let result = MatchResult {
            match_id: Uuid::new_v4(),
            avg_mmr_a: avg_a,
            avg_mmr_b: avg_b,
            mmr_delta: (avg_a - avg_b).abs(),
            team_a,
            team_b,
        };

        info!(worker = worker_id, match_id = %result.match_id, mmr_delta = score, "Match formed");

        state.metrics.matches_formed_total.fetch_add(1, Ordering::Relaxed);
        state.metrics.players_dequeued_total.fetch_add(MATCH_SIZE as u64, Ordering::Relaxed);
        state.metrics.total_wait_ms.fetch_add(total_wait_ms, Ordering::Relaxed);

        let mut matches = state.matches.lock();
        if matches.len() >= 1000 { matches.remove(0); }
        matches.push(result);
    }
}

// ─── HTTP Handlers ────────────────────────────────────────────────────────────

async fn handle_join(
    State(state): State<AppState>,
    Json(req): Json<JoinRequest>,
) -> Result<Json<QueueResponse>, (StatusCode, String)> {
    if req.mmr < 0.0 || req.mmr > 3000.0 {
        return Err((StatusCode::BAD_REQUEST, "MMR must be 0-3000".into()));
    }
    let player = Player {
        id: Uuid::new_v4(),
        name: req.name,
        mmr: req.mmr,
        region: req.region,
    };
    let player_id = player.id;
    state.pool.insert(player_id, PlayerEntry {
        player,
        queued_at: Instant::now(),
        claimed: AtomicBool::new(false),
    });
    state.metrics.players_queued_total.fetch_add(1, Ordering::Relaxed);
    let pool_size = state.pool.len();
    Ok(Json(QueueResponse {
        player_id,
        position_estimate: pool_size,
        message: format!("Queued. ~{} players ahead.", pool_size.saturating_sub(1)),
    }))
}

async fn handle_leave(
    State(state): State<AppState>,
    Path(player_id): Path<Uuid>,
) -> StatusCode {
    if state.pool.remove(&player_id).is_some() { StatusCode::OK }
    else { StatusCode::NOT_FOUND }
}

async fn handle_status(State(state): State<AppState>) -> Json<serde_json::Value> {
    let m = &state.metrics;
    let pool_size = state.pool.len();
    let dequeued = m.players_dequeued_total.load(Ordering::Relaxed);
    let avg_wait = if dequeued > 0 { m.total_wait_ms.load(Ordering::Relaxed) / dequeued } else { 0 };

    let mut mmr_buckets: HashMap<&str, u64> = HashMap::new();
    for entry in state.pool.iter() {
        let bucket = match entry.player.mmr as u64 {
            0..=600 => "0-600 (Bronze)",
            601..=1200 => "601-1200 (Silver)",
            1201..=1800 => "1201-1800 (Gold)",
            1801..=2400 => "1801-2400 (Plat)",
            _ => "2401-3000 (Diamond)",
        };
        *mmr_buckets.entry(bucket).or_insert(0) += 1;
    }

    Json(serde_json::json!({
        "pool_size": pool_size,
        "matches_formed": m.matches_formed_total.load(Ordering::Relaxed),
        "players_queued_total": m.players_queued_total.load(Ordering::Relaxed),
        "avg_wait_ms": avg_wait,
        "mmr_distribution": mmr_buckets,
        "worker_count": WORKER_COUNT,
    }))
}

async fn handle_metrics(State(state): State<AppState>) -> String {
    let m = &state.metrics;
    let dequeued = m.players_dequeued_total.load(Ordering::Relaxed);
    let avg_wait = if dequeued > 0 { m.total_wait_ms.load(Ordering::Relaxed) / dequeued } else { 0 };
    format!(
        "# HELP mm_players_queued_total Players joined queue\nmm_players_queued_total {}\n\
         # HELP mm_matches_formed_total Matches formed\nmm_matches_formed_total {}\n\
         # HELP mm_pool_size Players waiting\nmm_pool_size {}\n\
         # HELP mm_avg_wait_ms Avg wait ms\nmm_avg_wait_ms {}\n",
        m.players_queued_total.load(Ordering::Relaxed),
        m.matches_formed_total.load(Ordering::Relaxed),
        state.pool.len(),
        avg_wait,
    )
}

async fn handle_recent_matches(State(state): State<AppState>) -> Json<serde_json::Value> {
    let matches = state.matches.lock();
    let recent: Vec<_> = matches.iter().rev().take(10).collect();
    Json(serde_json::json!({ "matches": recent }))
}

// ─── Main ─────────────────────────────────────────────────────────────────────
#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("matchmaker=info")
        .init();

    let state = AppState {
        pool: Arc::new(DashMap::with_shard_amount(64)),
        matches: Arc::new(Mutex::new(Vec::with_capacity(1000))),
        metrics: Arc::new(Metrics::default()),
    };

    for worker_id in 0..WORKER_COUNT {
        let s = state.clone();
        tokio::spawn(async move { matchmaker_worker(s, worker_id).await });
    }

    info!("Spawned {} matchmaker workers", WORKER_COUNT);

    let app = Router::new()
        .route("/queue/join", post(handle_join))
        .route("/queue/leave/:player_id", post(handle_leave))
        .route("/status", get(handle_status))
        .route("/metrics", get(handle_metrics))
        .route("/matches/recent", get(handle_recent_matches))
        .with_state(state);

    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], 3000));
    info!("Listening on {}", addr);
    axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await
        .unwrap();
}
