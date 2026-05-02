/// WebSocket Capturer — real-time price feed via Polymarket CLOB WebSocket.
///
/// Connects to wss://ws-subscriptions-clob.polymarket.com/ws/market
/// and subscribes to token IDs for live orderbook updates.
///
/// Receives:
///   - `book` events       — initial orderbook snapshot (best bid/ask)
///   - `price_change`      — real-time best_bid/best_ask updates
///   - `last_trade_price`  — trade execution notifications
///   - `best_bid_ask`      — direct best bid/ask updates
///
/// Emits `PriceUpdate` messages to the executor via an mpsc channel.
/// Auto-reconnects with exponential backoff on disconnect.
/// Supports dynamic subscription of new markets discovered at runtime.
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use std::sync::Arc;

use crate::config::Config;
use crate::types::{Market, PriceUpdate};

// ─── Constants ───────────────────────────────────────────────────────────────

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const PING_INTERVAL: Duration = Duration::from_secs(8);
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);
const STALE_TIMEOUT: Duration = Duration::from_secs(60);

// ─── WebSocket Protocol Messages ─────────────────────────────────────────────

/// Initial subscription message sent on connect.
#[derive(Serialize)]
struct SubscribeMsg {
    assets_ids: Vec<String>,
    #[serde(rename = "type")]
    msg_type: String,
    custom_feature_enabled: bool,
}

/// Dynamic subscribe/unsubscribe after initial connection.
#[derive(Serialize)]
struct DynamicSubMsg {
    assets_ids: Vec<String>,
    operation: String,
    custom_feature_enabled: bool,
}

// ─── WebSocket Response Types ────────────────────────────────────────────────

#[derive(Deserialize, Debug)]
struct WsEvent {
    event_type: Option<String>,
    asset_id: Option<String>,
    #[allow(dead_code)]
    market: Option<String>,
    // book fields
    bids: Option<Vec<BookLevel>>,
    asks: Option<Vec<BookLevel>>,
    // price_change fields
    price_changes: Option<Vec<PriceChange>>,
    // last_trade_price fields
    price: Option<String>,
    side: Option<String>,
    // best_bid_ask fields
    best_bid: Option<String>,
    best_ask: Option<String>,
}

#[derive(Deserialize, Debug)]
struct BookLevel {
    price: String,
    #[allow(dead_code)]
    size: String,
}

#[derive(Deserialize, Debug)]
struct PriceChange {
    asset_id: Option<String>,
    #[allow(dead_code)]
    price: Option<String>,
    #[allow(dead_code)]
    size: Option<String>,
    #[allow(dead_code)]
    side: Option<String>,
    best_bid: Option<String>,
    best_ask: Option<String>,
}

// ─── Tracked Market Info ─────────────────────────────────────────────────────

#[derive(Clone, Debug)]
struct TrackedMarket {
    #[allow(dead_code)]
    slug: String,
    market_key: String,
    team_a: String,
    team_b: String,
    token_a: String,
    token_b: String,
}

// ─── WsCapturer ──────────────────────────────────────────────────────────────

/// WebSocket-based price capturer with auto-reconnect and dynamic subscriptions.
pub struct WsCapturer {
    #[allow(dead_code)]
    config: Config,
    tx: mpsc::Sender<PriceUpdate>,
    /// token_id → market_key mapping
    token_to_market: HashMap<String, String>,
    /// market_key → TrackedMarket
    markets: HashMap<String, TrackedMarket>,
    /// Current best prices per token_id: (best_bid, best_ask)
    prices: HashMap<String, (f64, f64)>,
    /// Token IDs currently subscribed on the WebSocket
    subscribed: HashSet<String>,
    /// Pending token IDs to subscribe (queued between reconnects or for dynamic sub)
    pending_subscribe: Vec<String>,
}

impl WsCapturer {
    /// Create a new WsCapturer.
    ///
    /// * `config` — Bot configuration
    /// * `tx` — Channel sender for emitting PriceUpdate messages to the executor
    pub fn new(config: Config, tx: mpsc::Sender<PriceUpdate>) -> Self {
        Self {
            config,
            tx,
            token_to_market: HashMap::new(),
            markets: HashMap::new(),
            prices: HashMap::new(),
            subscribed: HashSet::new(),
            pending_subscribe: Vec::new(),
        }
    }

    /// Register a market for WebSocket price tracking.
    /// Queues its token IDs for subscription on the next connect or dynamic sub.
    pub fn add_market(&mut self, market: &Market) {
        if self.markets.contains_key(&market.market_key) {
            return;
        }

        tracing::info!(
            "[WS] Tracking: {} | {} vs {}",
            market.market_key,
            market.team_a,
            market.team_b
        );

        // Map both tokens to this market
        self.token_to_market
            .insert(market.token_a.clone(), market.market_key.clone());
        self.token_to_market
            .insert(market.token_b.clone(), market.market_key.clone());

        self.markets.insert(
            market.market_key.clone(),
            TrackedMarket {
                slug: market.slug.clone(),
                market_key: market.market_key.clone(),
                team_a: market.team_a.clone(),
                team_b: market.team_b.clone(),
                token_a: market.token_a.clone(),
                token_b: market.token_b.clone(),
            },
        );

        // Queue tokens for subscription
        if !self.subscribed.contains(&market.token_a) {
            self.pending_subscribe.push(market.token_a.clone());
        }
        if !self.subscribed.contains(&market.token_b) {
            self.pending_subscribe.push(market.token_b.clone());
        }
    }

    /// Remove a market from tracking.
    pub fn remove_market(&mut self, market_key: &str) {
        if let Some(tracked) = self.markets.remove(market_key) {
            // Only remove token mappings if no other market uses these tokens
            let token_a_used = self.markets.values().any(|m| m.token_a == tracked.token_a || m.token_b == tracked.token_a);
            let token_b_used = self.markets.values().any(|m| m.token_a == tracked.token_b || m.token_b == tracked.token_b);

            if !token_a_used {
                self.token_to_market.remove(&tracked.token_a);
                self.prices.remove(&tracked.token_a);
                self.subscribed.remove(&tracked.token_a);
            }
            if !token_b_used {
                self.token_to_market.remove(&tracked.token_b);
                self.prices.remove(&tracked.token_b);
                self.subscribed.remove(&tracked.token_b);
            }

            tracing::info!("[WS] Removed market: {}", market_key);
        }
    }

    /// Number of markets currently being tracked.
    pub fn market_count(&self) -> usize {
        self.markets.len()
    }

    /// Get all unique token IDs that need WebSocket subscription.
    fn all_token_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = Vec::new();
        for m in self.markets.values() {
            ids.push(m.token_a.clone());
            ids.push(m.token_b.clone());
        }
        ids.sort();
        ids.dedup();
        ids
    }

    /// Take pending subscriptions (clears the queue).
    fn take_pending(&mut self) -> Vec<String> {
        std::mem::take(&mut self.pending_subscribe)
    }

    // ─── Event Processing ────────────────────────────────────────────────────

    /// Route a WebSocket event to the appropriate handler.
    fn process_event(&mut self, event: WsEvent) {
        let event_type = match &event.event_type {
            Some(t) => t.as_str(),
            None => return,
        };

        match event_type {
            "book" => self.on_book(event),
            "price_change" => self.on_price_change(event),
            "last_trade_price" => self.on_trade(event),
            "best_bid_ask" => self.on_best_bid_ask(event),
            _ => {
                // Ignore: new_market, market_resolved, tick_size_change, etc.
            }
        }
    }

    /// Handle `book` event — initial orderbook snapshot.
    fn on_book(&mut self, event: WsEvent) {
        let asset_id = match &event.asset_id {
            Some(id) => id.clone(),
            None => return,
        };

        let bids = event.bids.unwrap_or_default();
        let asks = event.asks.unwrap_or_default();

        // Best bid = highest bid price, best ask = lowest ask price
        let best_bid = bids
            .iter()
            .filter_map(|b| b.price.parse::<f64>().ok())
            .fold(0.0_f64, f64::max);
        let best_ask = asks
            .iter()
            .filter_map(|a| a.price.parse::<f64>().ok())
            .fold(f64::MAX, f64::min);

        if best_bid > 0.0 && best_ask < f64::MAX {
            self.prices.insert(asset_id.clone(), (best_bid, best_ask));
            self.emit_update(&asset_id);
        }
    }

    /// Handle `price_change` event — orderbook update with new best bid/ask.
    fn on_price_change(&mut self, event: WsEvent) {
        let changes = match event.price_changes {
            Some(c) => c,
            None => return,
        };

        for pc in changes {
            let asset_id = match &pc.asset_id {
                Some(id) => id.clone(),
                None => continue,
            };

            let best_bid = pc.best_bid.as_ref().and_then(|s| s.parse::<f64>().ok());
            let best_ask = pc.best_ask.as_ref().and_then(|s| s.parse::<f64>().ok());

            if let (Some(bid), Some(ask)) = (best_bid, best_ask) {
                self.prices.insert(asset_id.clone(), (bid, ask));
                self.emit_update(&asset_id);
            }
        }
    }

    /// Handle `last_trade_price` event — trade execution notification.
    /// We log it but don't update prices (price_change events are more reliable).
    fn on_trade(&mut self, event: WsEvent) {
        let asset_id = match &event.asset_id {
            Some(id) => id,
            None => return,
        };
        let price = match &event.price {
            Some(p) => p,
            None => return,
        };
        tracing::debug!(
            "[WS] Trade: {} {} @ {}",
            event.side.as_deref().unwrap_or("?"),
            &asset_id[..asset_id.len().min(16)],
            price
        );
    }

    /// Handle `best_bid_ask` event — direct best bid/ask update.
    fn on_best_bid_ask(&mut self, event: WsEvent) {
        let asset_id = match &event.asset_id {
            Some(id) => id.clone(),
            None => return,
        };

        let best_bid = event.best_bid.as_ref().and_then(|s| s.parse::<f64>().ok());
        let best_ask = event.best_ask.as_ref().and_then(|s| s.parse::<f64>().ok());

        if let (Some(bid), Some(ask)) = (best_bid, best_ask) {
            self.prices.insert(asset_id.clone(), (bid, ask));
            self.emit_update(&asset_id);
        }
    }

    // ─── Price Emission ──────────────────────────────────────────────────────

    /// Compute midpoint prices for both tokens in a market, determine the
    /// favorite, and emit a PriceUpdate to the executor channel.
    fn emit_update(&self, token_id: &str) {
        let market_key = match self.token_to_market.get(token_id) {
            Some(k) => k,
            None => return,
        };
        let m = match self.markets.get(market_key) {
            Some(m) => m,
            None => return,
        };

        // Get bid/ask for both tokens
        let (bid_a, ask_a) = self.prices.get(&m.token_a).copied().unwrap_or((0.0, 0.0));
        let (bid_b, ask_b) = self.prices.get(&m.token_b).copied().unwrap_or((0.0, 0.0));

        // Compute midpoint prices
        let pa = compute_midpoint(bid_a, ask_a);
        let pb = compute_midpoint(bid_b, ask_b);

        if pa <= 0.0 && pb <= 0.0 {
            return;
        }

        // Determine favorite (higher price = favorite)
        let (fav_price, fav_token, fav_team, other_token) = if pa >= pb {
            (pa, &m.token_a, &m.team_a, &m.token_b)
        } else {
            (pb, &m.token_b, &m.team_b, &m.token_a)
        };

        let is_live = fav_price > 0.05 && fav_price < 0.995;

        let update = PriceUpdate {
            market_key: m.market_key.clone(),
            token_id: fav_token.clone(),
            token_id_b: other_token.clone(),
            team_a: m.team_a.clone(),
            team_b: m.team_b.clone(),
            fav_team: fav_team.clone(),
            current_price: fav_price,
            is_live,
        };

        // Non-blocking send — drop update if channel is full (executor is busy)
        if self.tx.try_send(update).is_err() {
            tracing::trace!("[WS] Channel full, dropping update for {}", market_key);
        }
    }

    // ─── Main WebSocket Loop ─────────────────────────────────────────────────

    /// Run the WebSocket capturer with auto-reconnect.
    ///
    /// * `capturer` — Arc<Mutex<Self>> shared with the main loop for adding markets
    /// * `shutdown` — Watch channel for graceful shutdown signaling
    pub async fn run(capturer: Arc<Mutex<Self>>, mut shutdown: watch::Receiver<bool>) {
        let mut reconnect_delay = RECONNECT_DELAY;

        loop {
            // Check shutdown
            if *shutdown.borrow() {
                break;
            }

            // Gather all token IDs to subscribe
            let token_ids = {
                let cap = capturer.lock().await;
                cap.all_token_ids()
            };

            if token_ids.is_empty() {
                tracing::debug!("[WS] No tokens to subscribe, waiting...");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            tracing::info!(
                "[WS] Connecting to {} with {} tokens...",
                WS_URL,
                token_ids.len()
            );

            match connect_async(WS_URL).await {
                Ok((ws_stream, _)) => {
                    tracing::info!("[WS] ✅ Connected!");
                    reconnect_delay = RECONNECT_DELAY; // Reset backoff on success

                    let (mut write, mut read) = ws_stream.split();

                    // Send initial subscription
                    let sub = SubscribeMsg {
                        assets_ids: token_ids.clone(),
                        msg_type: "market".to_string(),
                        custom_feature_enabled: true,
                    };
                    let sub_json = serde_json::to_string(&sub).unwrap();
                    if let Err(e) = write.send(Message::Text(sub_json.into())).await {
                        tracing::warn!("[WS] Failed to send subscription: {}", e);
                        continue;
                    }

                    // Mark tokens as subscribed
                    {
                        let mut cap = capturer.lock().await;
                        for tid in &token_ids {
                            cap.subscribed.insert(tid.clone());
                        }
                        cap.pending_subscribe.clear();
                    }

                    tracing::info!("[WS] Subscribed to {} tokens", token_ids.len());

                    let mut last_ping = Instant::now();
                    let mut last_msg = Instant::now();

                    // Inner message loop
                    loop {
                        // Handle dynamic subscriptions (new markets discovered at runtime)
                        {
                            let mut cap = capturer.lock().await;
                            let pending = cap.take_pending();
                            if !pending.is_empty() {
                                let dyn_sub = DynamicSubMsg {
                                    assets_ids: pending.clone(),
                                    operation: "subscribe".to_string(),
                                    custom_feature_enabled: true,
                                };
                                let json = serde_json::to_string(&dyn_sub).unwrap();
                                if let Err(e) = write.send(Message::Text(json.into())).await {
                                    tracing::warn!("[WS] Failed to send dynamic sub: {}", e);
                                    break;
                                }
                                for tid in &pending {
                                    cap.subscribed.insert(tid.clone());
                                }
                                tracing::info!(
                                    "[WS] Dynamically subscribed {} new tokens",
                                    pending.len()
                                );
                            }
                        }

                        // Send PING keepalive
                        if last_ping.elapsed() >= PING_INTERVAL {
                            if let Err(e) = write.send(Message::Text("PING".into())).await {
                                tracing::warn!("[WS] Failed to send PING: {}", e);
                                break;
                            }
                            last_ping = Instant::now();
                        }

                        // Read messages with timeout
                        tokio::select! {
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(text))) => {
                                        last_msg = Instant::now();
                                        let text_str: &str = text.as_ref();

                                        // Ignore PONG responses
                                        if text_str == "PONG" {
                                            continue;
                                        }

                                        // Parse — response can be a JSON array or single object
                                        match serde_json::from_str::<serde_json::Value>(text_str) {
                                            Ok(serde_json::Value::Array(arr)) => {
                                                let mut cap = capturer.lock().await;
                                                for val in arr {
                                                    if let Ok(event) = serde_json::from_value::<WsEvent>(val) {
                                                        cap.process_event(event);
                                                    }
                                                }
                                            }
                                            Ok(val) => {
                                                if let Ok(event) = serde_json::from_value::<WsEvent>(val) {
                                                    let mut cap = capturer.lock().await;
                                                    cap.process_event(event);
                                                }
                                            }
                                            Err(e) => {
                                                tracing::debug!(
                                                    "[WS] Parse error: {} | msg: {}...",
                                                    e,
                                                    &text_str[..text_str.len().min(100)]
                                                );
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Close(frame))) => {
                                        tracing::warn!(
                                            "[WS] Server closed connection: {:?}",
                                            frame
                                        );
                                        break;
                                    }
                                    Some(Ok(_)) => {
                                        // Binary, Ping, Pong frames — ignore
                                    }
                                    Some(Err(e)) => {
                                        tracing::warn!("[WS] Read error: {}", e);
                                        break;
                                    }
                                    None => {
                                        tracing::warn!("[WS] Stream ended");
                                        break;
                                    }
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_secs(30)) => {
                                // Check for stale connection
                                if last_msg.elapsed() > STALE_TIMEOUT {
                                    tracing::warn!(
                                        "[WS] No messages for {}s, reconnecting",
                                        STALE_TIMEOUT.as_secs()
                                    );
                                    break;
                                }
                            }
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    tracing::info!("[WS] Shutdown signal received");
                                    let _ = write.send(Message::Close(None)).await;
                                    return;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("[WS] Connection failed: {}", e);
                }
            }

            // Clear subscribed set on disconnect (will re-subscribe on reconnect)
            {
                let mut cap = capturer.lock().await;
                cap.subscribed.clear();
            }

            // Reconnect with exponential backoff
            tracing::info!(
                "[WS] Reconnecting in {:.0}s...",
                reconnect_delay.as_secs_f64()
            );
            tokio::select! {
                _ = tokio::time::sleep(reconnect_delay) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
            reconnect_delay = (reconnect_delay * 2).min(MAX_RECONNECT_DELAY);
        }

        tracing::info!("[WS] Capturer stopped");
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Compute midpoint from best bid and best ask.
fn compute_midpoint(bid: f64, ask: f64) -> f64 {
    if bid > 0.0 && ask > 0.0 {
        (bid + ask) / 2.0
    } else if bid > 0.0 {
        bid
    } else {
        0.0
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_midpoint() {
        assert!((compute_midpoint(0.60, 0.62) - 0.61).abs() < 1e-10);
        assert!((compute_midpoint(0.55, 0.0) - 0.55).abs() < 1e-10);
        assert!((compute_midpoint(0.0, 0.0) - 0.0).abs() < 1e-10);
        assert!((compute_midpoint(0.0, 0.70) - 0.0).abs() < 1e-10);
    }

    #[test]
    fn test_subscribe_msg_serialization() {
        let msg = SubscribeMsg {
            assets_ids: vec!["token_a".to_string(), "token_b".to_string()],
            msg_type: "market".to_string(),
            custom_feature_enabled: true,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"type\":\"market\""));
        assert!(json.contains("\"assets_ids\""));
        assert!(json.contains("\"custom_feature_enabled\":true"));
    }

    #[test]
    fn test_dynamic_sub_msg_serialization() {
        let msg = DynamicSubMsg {
            assets_ids: vec!["new_token".to_string()],
            operation: "subscribe".to_string(),
            custom_feature_enabled: true,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"operation\":\"subscribe\""));
    }

    #[tokio::test]
    async fn test_add_market_and_tracking() {
        let (tx, _rx) = mpsc::channel(100);
        let config = Config::from_env();
        let mut capturer = WsCapturer::new(config, tx);

        let market = Market {
            slug: "lol-tes-al-2026-05-01".to_string(),
            market_key: "lol-tes-al-2026-05-01_g1".to_string(),
            title: "LoL: TES vs AL".to_string(),
            token_a: "token_aaa".to_string(),
            token_b: "token_bbb".to_string(),
            team_a: "TES".to_string(),
            team_b: "AL".to_string(),
            game_number: 1,
            condition_id: None,
        };

        capturer.add_market(&market);
        assert_eq!(capturer.market_count(), 1);
        assert_eq!(capturer.all_token_ids().len(), 2);

        // Adding same market again should be a no-op
        capturer.add_market(&market);
        assert_eq!(capturer.market_count(), 1);

        // Pending should have 2 tokens
        let pending = capturer.take_pending();
        assert_eq!(pending.len(), 2);

        // After take, pending should be empty
        let pending2 = capturer.take_pending();
        assert!(pending2.is_empty());
    }

    #[tokio::test]
    async fn test_remove_market() {
        let (tx, _rx) = mpsc::channel(100);
        let config = Config::from_env();
        let mut capturer = WsCapturer::new(config, tx);

        let market = Market {
            slug: "lol-tes-al-2026-05-01".to_string(),
            market_key: "lol-tes-al-2026-05-01_g1".to_string(),
            title: "LoL: TES vs AL".to_string(),
            token_a: "token_aaa".to_string(),
            token_b: "token_bbb".to_string(),
            team_a: "TES".to_string(),
            team_b: "AL".to_string(),
            game_number: 1,
            condition_id: None,
        };

        capturer.add_market(&market);
        assert_eq!(capturer.market_count(), 1);

        capturer.remove_market("lol-tes-al-2026-05-01_g1");
        assert_eq!(capturer.market_count(), 0);
        assert!(capturer.all_token_ids().is_empty());
    }

    #[tokio::test]
    async fn test_emit_update_determines_favorite() {
        let (tx, mut rx) = mpsc::channel(100);
        let config = Config::from_env();
        let mut capturer = WsCapturer::new(config, tx);

        let market = Market {
            slug: "lol-tes-al-2026-05-01".to_string(),
            market_key: "lol-tes-al-2026-05-01_g1".to_string(),
            title: "LoL: TES vs AL".to_string(),
            token_a: "token_aaa".to_string(),
            token_b: "token_bbb".to_string(),
            team_a: "TES".to_string(),
            team_b: "AL".to_string(),
            game_number: 1,
            condition_id: None,
        };

        capturer.add_market(&market);

        // Simulate prices: token_a = 0.70, token_b = 0.30
        capturer.prices.insert("token_aaa".to_string(), (0.69, 0.71));
        capturer.prices.insert("token_bbb".to_string(), (0.29, 0.31));

        capturer.emit_update("token_aaa");

        let update = rx.try_recv().unwrap();
        assert_eq!(update.market_key, "lol-tes-al-2026-05-01_g1");
        assert_eq!(update.fav_team, "TES");
        assert!((update.current_price - 0.70).abs() < 0.01);
        assert_eq!(update.token_id, "token_aaa");
        assert_eq!(update.token_id_b, "token_bbb");
        assert!(update.is_live);
    }
}
