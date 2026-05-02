/// User WebSocket — real-time fill notifications from Polymarket.
///
/// Connects to wss://ws-subscriptions-clob.polymarket.com/ws/user
/// Authenticates with API key/secret/passphrase.
/// Receives instant TRADE events when our orders are filled.
///
/// This replaces the 5s REST polling for fill detection.
/// Fill events are sent to the executor via an mpsc channel.

use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::{connect_async, tungstenite::Message};

// ─── Constants ───────────────────────────────────────────────────────────────

const USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
const PING_INTERVAL: Duration = Duration::from_secs(8);
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

// ─── Messages ────────────────────────────────────────────────────────────────

/// Authentication message sent on connect.
#[derive(Serialize)]
struct AuthMsg {
    auth: AuthPayload,
    markets: Vec<String>,
    #[serde(rename = "type")]
    msg_type: String,
}

#[derive(Serialize)]
struct AuthPayload {
    #[serde(rename = "apiKey")]
    api_key: String,
    secret: String,
    passphrase: String,
}

/// Dynamic subscription (add markets without reconnecting).
#[derive(Serialize)]
struct UserSubMsg {
    markets: Vec<String>,
    operation: String,
}

/// Fill event received from the User WS.
#[derive(Debug, Clone)]
pub struct FillEvent {
    pub order_id: String,
    pub asset_id: String,
    pub side: String,
    pub price: f64,
    pub size_matched: f64,
    pub status: String,       // MATCHED, MINED, CONFIRMED, FAILED
    pub event_type: String,   // "trade" or "order"
    pub order_type: String,   // "PLACEMENT", "UPDATE", "CANCELLATION" (for order events)
}

// ─── User WS Capturer ────────────────────────────────────────────────────────

pub struct UserWsCapturer {
    api_key: String,
    api_secret: String,
    api_passphrase: String,
    condition_ids: Vec<String>,  // market condition IDs to subscribe to
    fill_tx: mpsc::Sender<FillEvent>,
}

impl UserWsCapturer {
    pub fn new(
        api_key: String,
        api_secret: String,
        api_passphrase: String,
        fill_tx: mpsc::Sender<FillEvent>,
    ) -> Self {
        Self {
            api_key,
            api_secret,
            api_passphrase,
            condition_ids: Vec::new(),
            fill_tx,
        }
    }

    /// Add condition IDs to subscribe to.
    pub fn add_markets(&mut self, condition_ids: &[String]) {
        for cid in condition_ids {
            if !self.condition_ids.contains(cid) {
                self.condition_ids.push(cid.clone());
            }
        }
    }

    /// Main run loop — connects, authenticates, listens for fills.
    /// Reconnects automatically on disconnect.
    pub async fn run(
        api_key: String,
        api_secret: String,
        api_passphrase: String,
        condition_ids: Vec<String>,
        fill_tx: mpsc::Sender<FillEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut reconnect_delay = RECONNECT_DELAY;

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            tracing::info!(
                "[UserWS] Connecting to {} with {} markets...",
                USER_WS_URL,
                condition_ids.len()
            );

            match connect_async(USER_WS_URL).await {
                Ok((ws_stream, _)) => {
                    reconnect_delay = RECONNECT_DELAY; // Reset on success
                    tracing::info!("[UserWS] ✅ Connected!");

                    let (mut write, mut read) = ws_stream.split();

                    // Send auth message
                    let auth_msg = AuthMsg {
                        auth: AuthPayload {
                            api_key: api_key.clone(),
                            secret: api_secret.clone(),
                            passphrase: api_passphrase.clone(),
                        },
                        markets: condition_ids.clone(),
                        msg_type: "user".to_string(),
                    };

                    let auth_json = serde_json::to_string(&auth_msg).unwrap();
                    if let Err(e) = write.send(Message::Text(auth_json)).await {
                        tracing::error!("[UserWS] Failed to send auth: {}", e);
                        continue;
                    }
                    tracing::info!("[UserWS] Auth sent, subscribed to {} markets", condition_ids.len());

                    // Ping/message loop
                    let mut ping_interval = tokio::time::interval(PING_INTERVAL);

                    loop {
                        tokio::select! {
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(text))) => {
                                        Self::handle_message(&text, &fill_tx).await;
                                    }
                                    Some(Ok(Message::Ping(data))) => {
                                        let _ = write.send(Message::Pong(data)).await;
                                    }
                                    Some(Ok(Message::Close(_))) => {
                                        tracing::warn!("[UserWS] Server closed connection");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        tracing::error!("[UserWS] Error: {}", e);
                                        break;
                                    }
                                    None => {
                                        tracing::warn!("[UserWS] Stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }

                            _ = ping_interval.tick() => {
                                if write.send(Message::Text("PING".to_string())).await.is_err() {
                                    tracing::warn!("[UserWS] Ping failed, reconnecting");
                                    break;
                                }
                            }

                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    tracing::info!("[UserWS] Shutdown signal received");
                                    let _ = write.send(Message::Close(None)).await;
                                    return;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("[UserWS] Connection failed: {}", e);
                }
            }

            // Reconnect with backoff
            tracing::info!(
                "[UserWS] Reconnecting in {:?}...",
                reconnect_delay
            );
            tokio::time::sleep(reconnect_delay).await;
            reconnect_delay = (reconnect_delay * 2).min(MAX_RECONNECT_DELAY);
        }
    }

    /// Parse incoming WS message and emit FillEvent if it's a trade/order update.
    async fn handle_message(text: &str, fill_tx: &mpsc::Sender<FillEvent>) {
        // Skip PONG responses
        if text == "PONG" || text.is_empty() {
            return;
        }

        // Try to parse as JSON array (Polymarket sends arrays of events)
        let events: Vec<serde_json::Value> = match serde_json::from_str(text) {
            Ok(v) => {
                // Could be a single object or an array
                match v {
                    serde_json::Value::Array(arr) => arr,
                    serde_json::Value::Object(_) => vec![v],
                    _ => return,
                }
            }
            Err(_) => return,
        };

        for event in events {
            let event_type = event
                .get("event_type")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            match event_type {
                "trade" => {
                    // A trade event — our order was matched!
                    let status = event
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();

                    // We care about MATCHED (initial fill) and CONFIRMED (on-chain confirmed)
                    if status != "MATCHED" && status != "CONFIRMED" {
                        // MINED, RETRYING, FAILED — log but don't act
                        tracing::debug!(
                            "[UserWS] Trade status update: {} for order",
                            status
                        );
                        return;
                    }

                    // Extract maker_orders to find our order IDs
                    if let Some(maker_orders) = event.get("maker_orders").and_then(|v| v.as_array()) {
                        for maker in maker_orders {
                            let order_id = maker
                                .get("order_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let asset_id = maker
                                .get("asset_id")
                                .or_else(|| event.get("asset_id"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let matched_amount = maker
                                .get("matched_amount")
                                .and_then(|v| v.as_str())
                                .and_then(|s| s.parse::<f64>().ok())
                                .unwrap_or(0.0);
                            let price = maker
                                .get("price")
                                .or_else(|| event.get("price"))
                                .and_then(|v| v.as_str())
                                .and_then(|s| s.parse::<f64>().ok())
                                .unwrap_or(0.0);

                            if !order_id.is_empty() && matched_amount > 0.0 {
                                let fill = FillEvent {
                                    order_id,
                                    asset_id,
                                    side: event
                                        .get("side")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("BUY")
                                        .to_string(),
                                    price,
                                    size_matched: matched_amount,
                                    status: status.clone(),
                                    event_type: "trade".to_string(),
                                    order_type: String::new(),
                                };

                                tracing::info!(
                                    "[UserWS] 🔔 FILL: order={} size={:.2} price={:.4} status={}",
                                    &fill.order_id[..std::cmp::min(20, fill.order_id.len())],
                                    fill.size_matched,
                                    fill.price,
                                    fill.status,
                                );

                                let _ = fill_tx.send(fill).await;
                            }
                        }
                    }

                    // Also check taker_order_id (if WE are the taker)
                    let taker_order_id = event
                        .get("taker_order_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let size = event
                        .get("size")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    let price = event
                        .get("price")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);

                    if !taker_order_id.is_empty() && size > 0.0 {
                        let fill = FillEvent {
                            order_id: taker_order_id.to_string(),
                            asset_id: event
                                .get("asset_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string(),
                            side: event
                                .get("side")
                                .and_then(|v| v.as_str())
                                .unwrap_or("BUY")
                                .to_string(),
                            price,
                            size_matched: size,
                            status: status.clone(),
                            event_type: "trade".to_string(),
                            order_type: String::new(),
                        };

                        tracing::info!(
                            "[UserWS] 🔔 TAKER FILL: order={} size={:.2} price={:.4}",
                            &fill.order_id[..std::cmp::min(20, fill.order_id.len())],
                            fill.size_matched,
                            fill.price,
                        );

                        let _ = fill_tx.send(fill).await;
                    }
                }

                "order" => {
                    // Order update — placement, partial fill, cancellation
                    let order_type = event
                        .get("type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();

                    let order_id = event
                        .get("id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();

                    let size_matched = event
                        .get("size_matched")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);

                    // Only care about UPDATE with size_matched > 0 (partial fill)
                    if order_type == "UPDATE" && size_matched > 0.0 {
                        let fill = FillEvent {
                            order_id,
                            asset_id: event
                                .get("asset_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string(),
                            side: event
                                .get("side")
                                .and_then(|v| v.as_str())
                                .unwrap_or("BUY")
                                .to_string(),
                            price: event
                                .get("price")
                                .and_then(|v| v.as_str())
                                .and_then(|s| s.parse::<f64>().ok())
                                .unwrap_or(0.0),
                            size_matched,
                            status: "MATCHED".to_string(),
                            event_type: "order".to_string(),
                            order_type,
                        };

                        tracing::info!(
                            "[UserWS] 🔔 PARTIAL FILL: order={} matched={:.2}",
                            &fill.order_id[..std::cmp::min(20, fill.order_id.len())],
                            fill.size_matched,
                        );

                        let _ = fill_tx.send(fill).await;
                    } else if order_type == "CANCELLATION" {
                        tracing::debug!(
                            "[UserWS] Order cancelled: {}",
                            &order_id[..std::cmp::min(20, order_id.len())]
                        );
                    }
                }

                _ => {
                    // Unknown event type — log at debug
                    tracing::debug!("[UserWS] Unknown event: {}", &text[..std::cmp::min(200, text.len())]);
                }
            }
        }
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_parse_trade_event() {
        let (tx, mut rx) = mpsc::channel(10);

        let trade_json = r#"{
            "event_type": "trade",
            "asset_id": "12345",
            "side": "BUY",
            "price": "0.55",
            "size": "10",
            "status": "MATCHED",
            "taker_order_id": "0xabc123",
            "maker_orders": [
                {
                    "order_id": "0xdef456",
                    "asset_id": "12345",
                    "matched_amount": "5",
                    "price": "0.55"
                }
            ]
        }"#;

        UserWsCapturer::handle_message(trade_json, &tx).await;

        // Should get 2 fills: one for maker, one for taker
        let fill1 = rx.recv().await.unwrap();
        assert_eq!(fill1.order_id, "0xdef456");
        assert_eq!(fill1.size_matched, 5.0);
        assert_eq!(fill1.price, 0.55);

        let fill2 = rx.recv().await.unwrap();
        assert_eq!(fill2.order_id, "0xabc123");
        assert_eq!(fill2.size_matched, 10.0);
    }

    #[tokio::test]
    async fn test_parse_order_update() {
        let (tx, mut rx) = mpsc::channel(10);

        let order_json = r#"{
            "event_type": "order",
            "type": "UPDATE",
            "id": "0xorder789",
            "asset_id": "67890",
            "side": "BUY",
            "price": "0.60",
            "size_matched": "7.5",
            "original_size": "10"
        }"#;

        UserWsCapturer::handle_message(order_json, &tx).await;

        let fill = rx.recv().await.unwrap();
        assert_eq!(fill.order_id, "0xorder789");
        assert_eq!(fill.size_matched, 7.5);
        assert_eq!(fill.event_type, "order");
    }

    #[tokio::test]
    async fn test_ignore_pong() {
        let (tx, mut rx) = mpsc::channel(10);
        UserWsCapturer::handle_message("PONG", &tx).await;
        // Should not produce any fill
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_ignore_failed_trade() {
        let (tx, mut rx) = mpsc::channel(10);

        let trade_json = r#"{
            "event_type": "trade",
            "status": "FAILED",
            "taker_order_id": "0xfailed",
            "size": "10",
            "price": "0.50"
        }"#;

        UserWsCapturer::handle_message(trade_json, &tx).await;
        assert!(rx.try_recv().is_err());
    }
}
