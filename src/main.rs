/// V3 LoL Esports Dip-Buying Bot — Rust 🦀
/// Main entry point: spawns discovery, capturer, and executor tasks.

mod config;
mod types;
mod live_client;
mod discovery;
mod ws_capturer;
mod user_ws;
mod executor;
mod telegram;

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex};

use config::Config;
use executor::Executor;
use live_client::LiveClient;
use telegram::TelegramNotifier;
use types::PriceUpdate;
use user_ws::{UserWsCapturer, FillEvent};
use ws_capturer::WsCapturer;

#[tokio::main]
async fn main() {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("v3_lol_bot=info".parse().unwrap()),
        )
        .with_target(false)
        .init();

    let config = Config::from_env();

    println!("============================================================");
    println!("  V3 LoL Dip-Buying Bot (Rust 🦀) v2.0");
    println!("  Mode: {}", if config.dry_run { "🟡 DRY RUN" } else { "🔴 LIVE TRADING" });
    println!("  Price Feed: {}", if config.use_websocket { "WebSocket (62ms)" } else { "REST Polling" });
    println!("  Bankroll: ${:.2}", config.initial_bankroll);
    println!("============================================================");

    // Initialize Telegram
    let tg = TelegramNotifier::new(&config);

    // Initialize live client (None for dry-run)
    if !config.dry_run {
        let mut lc = LiveClient::new(&config.private_key, "https://clob.polymarket.com");
        lc.set_credentials(&config.api_key, &config.api_secret, &config.api_passphrase);
        tracing::info!(
            wallet = %lc.wallet_address(),
            "Live client initialized"
        );
    }

    // Price update channel
    let (price_tx, mut price_rx) = mpsc::channel::<PriceUpdate>(2000);

    // Fill event channel (from User WebSocket)
    let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(500);

    // Shutdown signal
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // HTTP client for discovery
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // ─── Initial Discovery ──────────────────────────────────────────────────
    tracing::info!("Running initial market discovery...");
    let markets = discovery::discover(&config, &http).await;
    tracing::info!("Found {} live markets", markets.len());

    if markets.is_empty() {
        tracing::warn!("No live markets found. Bot will wait for discovery cycle.");
    }

    // Initialize WS capturer
    let capturer = Arc::new(Mutex::new(WsCapturer::new(config.clone(), price_tx.clone())));
    {
        let mut cap = capturer.lock().await;
        for m in &markets {
            cap.add_market(m);
        }
        tracing::info!("WebSocket tracking {} markets", cap.market_count());
    }

    // Initialize executor
    let executor = Arc::new(Mutex::new(Executor::new(config.clone())));

    // Auto-detect bankroll from exchange balance
    {
        let mut exec = executor.lock().await;
        exec.auto_detect_bankroll().await;
    }

    // Startup notification is sent by Executor::new() — no duplicate here

    // ─── Spawn Tasks ────────────────────────────────────────────────────────

    // Task 1: WebSocket Capturer (price feed)
    let ws_handle = {
        let capturer = capturer.clone();
        let shutdown_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            WsCapturer::run(capturer, shutdown_rx).await;
        })
    };

    // Task 1b: User WebSocket (fill notifications — instant)
    let user_ws_handle = {
        let shutdown_rx_uws = shutdown_rx.clone();
        let api_key = config.api_key.clone();
        let api_secret = config.api_secret.clone();
        let api_passphrase = config.api_passphrase.clone();
        // Collect condition_ids from discovered markets
        let condition_ids: Vec<String> = markets.iter()
            .filter_map(|m| m.condition_id.clone())
            .collect();
        tokio::spawn(async move {
            UserWsCapturer::run(
                api_key,
                api_secret,
                api_passphrase,
                condition_ids,
                fill_tx,
                shutdown_rx_uws,
            ).await;
        })
    };

    // Task 2: Price Consumer + Executor
    let exec_handle = {
        let executor = executor.clone();
        let config2 = config.clone();
        let mut shutdown_rx2 = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ladder_timer = tokio::time::interval(Duration::from_millis(config2.fill_check_interval_ms));
            let mut monitor_timer = tokio::time::interval(Duration::from_millis(config2.monitor_interval_ms));

            loop {
                tokio::select! {
                    // Price updates (high priority)
                    Some(update) = price_rx.recv() => {
                        let mut exec = executor.lock().await;
                        exec.on_price_update(update);
                    }

                    // Fill events from User WebSocket (instant!)
                    Some(fill_event) = fill_rx.recv() => {
                        let mut exec = executor.lock().await;
                        exec.on_ws_fill(fill_event).await;
                    }

                    // Ladder refresh + REST fill check fallback (every 5s)
                    _ = ladder_timer.tick() => {
                        let mut exec = executor.lock().await;
                        exec.refresh_ladders().await;
                        exec.check_fills().await;
                    }

                    // Position monitor — exit checks (every 200ms for fast TP)
                    _ = monitor_timer.tick() => {
                        let mut exec = executor.lock().await;
                        exec.monitor_positions().await;
                    }

                    // Shutdown
                    _ = shutdown_rx2.changed() => {
                        if *shutdown_rx2.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    };

    // Task 3: Periodic Discovery (every 60s)
    let discovery_handle = {
        let capturer = capturer.clone();
        let config3 = config.clone();
        let http2 = http.clone();
        let mut shutdown_rx3 = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(config3.discovery_interval_secs));
            interval.tick().await; // skip first immediate tick

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let new_markets = discovery::discover(&config3, &http2).await;
                        if !new_markets.is_empty() {
                            let mut cap = capturer.lock().await;
                            let before = cap.market_count();
                            for m in &new_markets {
                                cap.add_market(m);
                            }
                            let after = cap.market_count();
                            if after > before {
                                tracing::info!(
                                    new = after - before,
                                    total = after,
                                    "Discovery: added new markets"
                                );
                            }
                        }
                    }
                    _ = shutdown_rx3.changed() => {
                        if *shutdown_rx3.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    };

    // ─── Wait for shutdown signal ───────────────────────────────────────────
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("Ctrl+C received, shutting down...");
        }
    }

    // Send shutdown signal
    let _ = shutdown_tx.send(true);

    // Graceful shutdown
    {
        let mut exec = executor.lock().await;
        exec.shutdown().await;
    }

    // Wait for tasks to finish (with timeout)
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        let _ = ws_handle.await;
        let _ = exec_handle.await;
        let _ = discovery_handle.await;
    }).await;

    tracing::info!("Goodbye. 🦀");
}
