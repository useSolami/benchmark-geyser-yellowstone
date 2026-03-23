use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use futures::StreamExt;
use serde::Deserialize;
use tokio::sync::{Barrier, Mutex};
use tracing::{error, info, warn};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterSlots,
};

#[derive(Deserialize)]
struct Config {
    providers: Vec<Provider>,
}

#[derive(Deserialize, Clone)]
struct Provider {
    name: String,
    endpoint: String,
    token: String,
}

struct SlotEntry {
    winner: String,
    winner_time: Instant,
    arrivals: usize,
}

struct Stats {
    slots: HashMap<u64, SlotEntry>,
    wins: HashMap<String, u64>,
    deltas: HashMap<String, Vec<f64>>,
    compared: u64,
    names: Vec<String>,
}

impl Stats {
    fn new(names: Vec<String>) -> Self {
        Self {
            slots: HashMap::new(),
            wins: HashMap::new(),
            deltas: HashMap::new(),
            compared: 0,
            names,
        }
    }

    fn record(&mut self, slot: u64, name: &str, now: Instant) -> Option<(String, f64)> {
        if let Some(entry) = self.slots.get_mut(&slot) {
            let delta_ms = now.duration_since(entry.winner_time).as_secs_f64() * 1000.0;
            let winner = entry.winner.clone();
            self.deltas.entry(winner.clone()).or_default().push(delta_ms);
            entry.arrivals += 1;
            if entry.arrivals == 2 {
                *self.wins.entry(winner.clone()).or_insert(0) += 1;
                self.compared += 1;
            }
            Some((winner, delta_ms))
        } else {
            self.slots.insert(slot, SlotEntry {
                winner: name.to_owned(),
                winner_time: now,
                arrivals: 1,
            });
            None
        }
    }

    fn print_summary(&self) {
        let total = self.compared;
        if total == 0 {
            return;
        }
        println!("\n====== SUMMARY after {total} compared slots ======");
        for name in &self.names {
            let w = self.wins.get(name).copied().unwrap_or(0);
            let pct = (w as f64 / total as f64) * 100.0;
            let mut sorted = self.deltas.get(name).cloned().unwrap_or_default();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let (avg, p50, p95, p99) = if sorted.is_empty() {
                (0.0, 0.0, 0.0, 0.0)
            } else {
                let avg = sorted.iter().sum::<f64>() / sorted.len() as f64;
                let p50 = percentile(&sorted, 50.0);
                let p95 = percentile(&sorted, 95.0);
                let p99 = percentile(&sorted, 99.0);
                (avg, p50, p95, p99)
            };
            println!(
                "  {name}: {w}/{total} wins ({pct:.1}%) | avg: {avg:.2}ms, p50: {p50:.2}ms, p95: {p95:.2}ms, p99: {p99:.2}ms"
            );
        }
        println!("================================================\n");
    }
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (pct / 100.0 * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

type SharedStats = Arc<Mutex<Stats>>;

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();

    let config_path = std::env::args().nth(1).unwrap_or("providers.yaml".into());
    let config_str = std::fs::read_to_string(&config_path)
        .unwrap_or_else(|e| panic!("failed to read {config_path}: {e}"));
    let config: Config = serde_yaml::from_str(&config_str)
        .unwrap_or_else(|e| panic!("failed to parse {config_path}: {e}"));

    let provider_count = config.providers.len();
    if provider_count < 2 {
        panic!("need at least 2 providers in {config_path}");
    }

    let names: Vec<String> = config.providers.iter().map(|p| p.name.clone()).collect();
    let stats: SharedStats = Arc::new(Mutex::new(Stats::new(names)));
    let barrier = Arc::new(Barrier::new(provider_count));

    let mut handles = Vec::new();
    for provider in config.providers {
        let stats = stats.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(subscribe_slots(provider, stats, barrier)));
    }

    for h in handles {
        if let Err(e) = h.await {
            error!(%e, "task panicked");
        }
    }
}

async fn subscribe_slots(provider: Provider, stats: SharedStats, barrier: Arc<Barrier>) {
    info!(name = %provider.name, endpoint = %provider.endpoint, "connecting");

    let mut builder =
        GeyserGrpcClient::build_from_shared(provider.endpoint.clone()).expect("invalid endpoint");

    if provider.endpoint.starts_with("https") {
        builder = builder
            .tls_config(ClientTlsConfig::new().with_native_roots())
            .expect("tls config failed");
    }

    let mut client = builder
        .x_token(Some(provider.token))
        .expect("x_token failed")
        .connect_timeout(std::time::Duration::from_secs(10))
        .connect()
        .await
        .expect("failed to connect");

    let mut slots = HashMap::new();
    slots.insert(
        "slot_sub".to_owned(),
        SubscribeRequestFilterSlots {
            filter_by_commitment: Some(true),
            interslot_updates: Some(false),
        },
    );

    let request = SubscribeRequest {
        accounts: HashMap::default(),
        slots,
        transactions: HashMap::default(),
        transactions_status: HashMap::default(),
        blocks: HashMap::default(),
        blocks_meta: HashMap::default(),
        entry: HashMap::default(),
        commitment: Some(CommitmentLevel::Processed as i32),
        accounts_data_slice: vec![],
        ping: None,
        from_slot: None,
    };

    let (_sink, mut stream) = client
        .subscribe_with_request(Some(request))
        .await
        .expect("subscribe failed");

    info!(name = %provider.name, "subscribed, waiting for all providers...");
    barrier.wait().await;
    info!(name = %provider.name, "all providers ready, benchmark started");

    while let Some(msg) = stream.next().await {
        match msg {
            Ok(update) => {
                if let Some(ref inner) = update.update_oneof {
                    match inner {
                        yellowstone_grpc_proto::geyser::subscribe_update::UpdateOneof::Slot(slot_update) => {
                            let slot = slot_update.slot;
                            let now = Instant::now();
                            let mut s = stats.lock().await;

                            match s.record(slot, &provider.name, now) {
                                Some((winner, delta_ms)) => {
                                    info!(
                                        slot,
                                        first = %winner,
                                        behind = %provider.name,
                                        delta_ms = format!("{delta_ms:.2}"),
                                        "slot comparison"
                                    );
                                }
                                None => {
                                    info!(slot, winner = %provider.name, "first to deliver slot");
                                }
                            }

                            s.print_summary();
                        }
                        yellowstone_grpc_proto::geyser::subscribe_update::UpdateOneof::Ping(_) => {}
                        _ => {}
                    }
                }
            }
            Err(e) => {
                warn!(name = %provider.name, error = %e, "stream error");
                break;
            }
        }
    }
}
