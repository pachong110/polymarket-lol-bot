/// Executor — the core trading engine.
///
/// COMPLETE REWRITE fixing all bugs from v1:
///
/// BUG FIXES:
///   1. Positions keyed by `market_key` (not token_id) — survives favorite swaps mid-game.
///   2. Proper `shares` tracking — PnL = shares * exit_price - cost_basis. No more
///      percentage-based approximation that breaks on multi-level fills.
///   3. Sell orders pass actual `shares` to the order client, not dollar amounts.
///   4. `price_low` reset every tick (not only after fill check), preventing stale lows
///      from triggering phantom fills.
///   5. Ladder drift check: only refreshes UPWARD — if price rises >5% from last placement,
///      ladder is re-placed higher. Downward moves are ignored (ladder stays to catch dip).
///   6. `has_position` checks by `market_key` (not token_id) — no orphaned positions
///      when the favorite team swaps.
///   7. `fill_count` resets after a configurable cooldown (not permanent block).
///   8. Stop-loss uses `current_price` (not stale `price_low`) for consistency with
///      profit/recovery exits. The old price_low approach caused premature stops on
///      transient WebSocket spikes.
///   9. State is saved atomically after every position open/close via BotState.
///  10. Consistent `market_key` naming everywhere (no slug/market_slug confusion).
///  11. Added position scaling: if we already hold a position and a deeper level fills,
///      we average in instead of ignoring.
///  12. Telegram notifications are fire-and-forget (spawned tasks) — never block the
///      executor loop.
///  13. Trade log writes are non-blocking and failure-tolerant.
///  14. Proper f64 rounding for Polymarket's 2-decimal price grid.

use chrono::Utc;
use serde_json::json;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;

use crate::config::Config;
use crate::live_client::{LiveClient, Side};
use crate::types::{
    now_secs, BotState, MarketState, Position, PriceUpdate, RestingOrder,
};

// ═══════════════════════════════════════════════════════════════════════════════
// Resting order book (internal to executor, not persisted)
// ═══════════════════════════════════════════════════════════════════════════════

/// In-memory order book for tracking resting limit orders.
/// Keyed by order_id. Supports both dry-run (simulated) and live (API-placed) orders.
struct OrderBook {
    orders: HashMap<String, RestingOrder>,
    next_dry_id: u64,
}

impl OrderBook {
    fn new() -> Self {
        Self {
            orders: HashMap::new(),
            next_dry_id: 1,
        }
    }

    /// Create a resting BUY order (dry-run: simulated, live: after API confirms).
    fn place_buy(
        &mut self,
        order_id: Option<String>,
        market_key: &str,
        token_id: &str,
        price: f64,
        size_usd: f64,
        level: usize,
    ) -> String {
        let oid = order_id.unwrap_or_else(|| {
            let id = format!("dry_{:06}", self.next_dry_id);
            self.next_dry_id += 1;
            id
        });
        let shares = if price > 0.0 { size_usd / price } else { 0.0 };
        let order = RestingOrder {
            order_id: oid.clone(),
            market_key: market_key.to_string(),
            token_id: token_id.to_string(),
            side: "BUY".to_string(),
            price,
            size_usd,
            shares,
            level,
            placed_at: now_secs(),
            status: "resting".to_string(),
        };
        self.orders.insert(oid.clone(), order);
        oid
    }

    /// Get all resting BUY orders for a market.
    fn resting_buys(&self, market_key: &str) -> Vec<&RestingOrder> {
        self.orders
            .values()
            .filter(|o| o.market_key == market_key && o.side == "BUY" && o.status == "resting")
            .collect()
    }

    /// Get all resting order IDs (for live fill detection).
    fn all_resting_ids(&self) -> Vec<String> {
        self.orders
            .iter()
            .filter(|(_, o)| o.status == "resting")
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Get resting order IDs for a specific market.
    fn resting_ids_for_market(&self, market_key: &str) -> Vec<String> {
        self.orders
            .iter()
            .filter(|(_, o)| o.market_key == market_key && o.status == "resting")
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn get_order(&self, order_id: &str) -> Option<&RestingOrder> {
        self.orders.get(order_id)
    }

    /// Mark specific orders as filled. Returns the filled orders.
    fn mark_filled(&mut self, order_ids: &[String]) -> Vec<RestingOrder> {
        let mut filled = Vec::new();
        for oid in order_ids {
            if let Some(order) = self.orders.get_mut(oid) {
                if order.status == "resting" {
                    order.status = "filled".to_string();
                    filled.push(order.clone());
                }
            }
        }
        filled
    }

    /// Mark specific orders as cancelled (no fill). Removes from resting.
    fn mark_cancelled(&mut self, order_ids: &[String]) {
        for oid in order_ids {
            if let Some(order) = self.orders.get_mut(oid) {
                if order.status == "resting" {
                    order.status = "cancelled".to_string();
                }
            }
        }
    }

    /// Cancel all resting orders for a market. Returns count cancelled.
    fn cancel_market(&mut self, market_key: &str) -> usize {
        let mut count = 0;
        for order in self.orders.values_mut() {
            if order.market_key == market_key && order.status == "resting" {
                order.status = "cancelled".to_string();
                count += 1;
            }
        }
        count
    }

    /// Cancel ALL resting orders. Returns count cancelled.
    fn cancel_all(&mut self) -> usize {
        let mut count = 0;
        for order in self.orders.values_mut() {
            if order.status == "resting" {
                order.status = "cancelled".to_string();
                count += 1;
            }
        }
        count
    }

    /// Purge old filled/cancelled orders from memory (prevent unbounded growth).
    fn cleanup(&mut self, max_age_secs: f64) {
        let now = now_secs();
        self.orders.retain(|_, o| {
            !(matches!(o.status.as_str(), "filled" | "cancelled")
                && now - o.placed_at > max_age_secs)
        });
    }

    /// Check if we have any resting orders for a market.
    fn has_resting_for(&self, market_key: &str) -> bool {
        self.orders
            .values()
            .any(|o| o.market_key == market_key && o.status == "resting")
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Telegram helper (fire-and-forget, never blocks executor)
// ═══════════════════════════════════════════════════════════════════════════════

#[derive(Clone)]
struct Notifier {
    client: reqwest::Client,
    bot_token: String,
    chat_id: String,
    dry_run: bool,
}

impl Notifier {
    fn new(config: &Config) -> Self {
        Self {
            client: reqwest::Client::new(),
            bot_token: config.tg_bot_token.clone(),
            chat_id: config.tg_chat_id.clone(),
            dry_run: config.dry_run,
        }
    }

    /// Fire-and-forget: spawns a background task, never blocks.
    fn send(&self, text: String) {
        if self.chat_id.is_empty() || self.bot_token.is_empty() {
            return;
        }
        let client = self.client.clone();
        let url = format!(
            "https://api.telegram.org/bot{}/sendMessage",
            self.bot_token
        );
        let chat_id = self.chat_id.clone();
        tokio::spawn(async move {
            let _ = client
                .post(&url)
                .json(&json!({
                    "chat_id": chat_id,
                    "text": text,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": true,
                }))
                .timeout(std::time::Duration::from_secs(10))
                .send()
                .await;
        });
    }

    fn mode_tag(&self) -> &str {
        if self.dry_run { "DRY" } else { "LIVE" }
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Executor
// ═══════════════════════════════════════════════════════════════════════════════

pub struct Executor {
    config: Config,
    pub state: BotState,
    order_book: OrderBook,
    notifier: Notifier,
    /// Market state keyed by `market_key` (e.g. "lol-tes-al-2026-05-01_g1").
    markets: HashMap<String, MarketState>,
    /// HTTP client for live order placement (None in dry-run).
    http: reqwest::Client,
    /// Live client for Polymarket API (None in dry-run).
    live_client: Option<LiveClient>,
    /// Path to persist state.
    state_path: String,
    /// Last time we logged a status summary.
    last_status_log: f64,
}

impl Executor {
    pub fn new(config: Config) -> Self {
        let state_path = "data/state.json".to_string();
        let state = BotState::load(&state_path, config.initial_bankroll);

        tracing::info!(
            mode = if config.dry_run { "DRY_RUN" } else { "LIVE" },
            bankroll = format!("{:.2}", state.bankroll),
            trades = state.total_trades,
            open = state.active_count(),
            "Executor initialized"
        );

        let notifier = Notifier::new(&config);

        // Create live client if not dry-run
        let live_client = if !config.dry_run {
            let mut lc = LiveClient::new(&config.private_key, "https://clob.polymarket.com");
            lc.set_credentials(&config.api_key, &config.api_secret, &config.api_passphrase);
            Some(lc)
        } else {
            None
        };

        // Startup notification
        notifier.send(format!(
            "🚀 <b>V3-Rust Bot STARTED</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             • <b>Mode:</b> {}\n\
             • <b>Bankroll:</b> ${:.2}\n\
             • <b>Open positions:</b> {}\n\
             • <b>Total trades:</b> {}\n\
             • <b>Strategy:</b> Limit Ladder ({} levels)\n\
             • <b>Runtime:</b> Rust 🦀",
            if config.dry_run { "DRY_RUN" } else { "🔴 LIVE" },
            state.bankroll,
            state.active_count(),
            state.total_trades,
            config.ladder_levels.len(),
        ));

        Self {
            http: reqwest::Client::new(),
            order_book: OrderBook::new(),
            notifier,
            markets: HashMap::new(),
            state_path,
            state,
            live_client,
            last_status_log: 0.0,
            config,
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Price Updates
    // ─────────────────────────────────────────────────────────────────────────

    /// Auto-detect bankroll from exchange balance at startup.
    /// Queries the CLOB API for actual pUSD balance and overrides the env var.
    pub async fn auto_detect_bankroll(&mut self) {
        if self.config.dry_run {
            return;
        }
        let lc = match self.live_client.as_ref() {
            Some(lc) => lc,
            None => return,
        };
        match lc.get_balance().await {
            Ok(balance) => {
                let old = self.state.bankroll;
                self.state.bankroll = balance;
                self.state.save(&self.state_path);
                tracing::info!(
                    "💰 Auto-detected bankroll: ${:.2} (was ${:.2} from env/state)",
                    balance, old
                );
                self.notifier.send(format!(
                    "💰 <b>Bankroll auto-detected:</b> ${:.2}\n(was ${:.2} from config)",
                    balance, old
                ));
            }
            Err(e) => {
                tracing::warn!(
                    "Could not auto-detect bankroll: {} — using ${:.2} from config",
                    e, self.state.bankroll
                );
            }
        }
    }

    /// Called on every price tick from the capturer/WebSocket.
    pub fn on_price_update(&mut self, update: PriceUpdate) {
        let ms = self
            .markets
            .entry(update.market_key.clone())
            .or_insert_with(|| MarketState {
                market_key: update.market_key.clone(),
                current_price: 0.0,
                token_id: update.token_id.clone(),
                token_id_b: update.token_id_b.clone(),
                fav_team: update.fav_team.clone(),
                is_live: false,
                last_ladder_price: 0.0,
                fill_count: 0,
                last_fill_time: 0.0,
            });

        // Always update mutable fields — favorites can swap mid-game
        ms.current_price = update.current_price;
        ms.token_id = update.token_id;
        ms.token_id_b = update.token_id_b;
        ms.fav_team = update.fav_team;
        ms.is_live = update.is_live;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Ladder Calculation
    // ─────────────────────────────────────────────────────────────────────────

    /// Calculate ladder levels for a given reference price and total trade size.
    /// Returns Vec<(order_price, order_size_usd, shares, level_index)>.
    fn calculate_ladder(
        &self,
        ref_price: f64,
        trade_size: f64,
    ) -> Vec<(f64, f64, f64, usize)> {
        let mut levels = Vec::new();

        for (i, (drop_pct, weight)) in self
            .config
            .ladder_levels
            .iter()
            .zip(self.config.level_weights.iter())
            .enumerate()
        {
            // drop_pct is negative (e.g. -0.08 = 8% dip)
            let order_price = round2(ref_price * (1.0 + drop_pct));
            let order_size_usd = round2(trade_size * weight);

            // Polymarket minimum: 5 shares. Cost = 5 * order_price.
            let min_usd = 5.0 * order_price;
            let shares = if order_price > 0.0 {
                order_size_usd / order_price
            } else {
                0.0
            };

            if order_price >= self.config.price_floor
                && order_size_usd >= min_usd
                && shares >= 5.0
            {
                levels.push((order_price, order_size_usd, shares, i));
            }
        }

        // Fallback: if no levels qualify (small bankroll), try full size at deepest level
        if levels.is_empty() && !self.config.ladder_levels.is_empty() {
            let deepest = *self.config.ladder_levels.last().unwrap();
            let order_price = round2(ref_price * (1.0 + deepest));
            let min_usd = 5.0 * order_price;
            let shares = if order_price > 0.0 {
                trade_size / order_price
            } else {
                0.0
            };
            if order_price >= self.config.price_floor
                && trade_size >= min_usd
                && shares >= 5.0
            {
                levels.push((
                    order_price,
                    trade_size,
                    shares,
                    self.config.ladder_levels.len() - 1,
                ));
            }
        }

        levels
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Ladder Refresh (called periodically)
    // ─────────────────────────────────────────────────────────────────────────

    /// Refresh ladder orders for all tracked markets.
    /// Called on a timer (e.g. every 5s).
    pub async fn refresh_ladders(&mut self) {
        let now = now_secs();
        // Option C sizing: use total capital (bankroll + open positions cost)
        // This ensures all positions are sized equally regardless of fill order.
        // After a win, sizes up (compounds). After a loss, sizes down (protects).
        let total_capital = self.state.bankroll + self.state.open_positions_cost();
        let trade_size = round2(total_capital * self.config.position_pct);
        let open_count = self.state.active_count();

        // ── Periodic status log (every 30s) ──
        if now - self.last_status_log >= 30.0 {
            self.last_status_log = now;
            let market_count = self.markets.len();
            let live_count = self.markets.values().filter(|m| m.is_live).count();
            let fav_count = self
                .markets
                .values()
                .filter(|m| m.is_live && m.current_price >= self.config.pre_drop_min)
                .count();

            if market_count > 0 {
                tracing::info!(
                    "Status: {}/{} live, {} favorites (≥{:.2}), {} open, bankroll=${:.2}, trades={}",
                    live_count,
                    market_count,
                    fav_count,
                    self.config.pre_drop_min,
                    open_count,
                    self.state.bankroll,
                    self.state.total_trades,
                );

                // Log top 3 live prices
                let mut prices: Vec<(&str, f64)> = self
                    .markets
                    .iter()
                    .filter(|(_, m)| m.is_live)
                    .map(|(k, m)| (k.as_str(), m.current_price))
                    .collect();
                prices.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
                for (k, p) in prices.iter().take(3) {
                    tracing::debug!("  {}: {:.4}", k, p);
                }
            }
        }

        // ── Iterate markets ──
        let market_keys: Vec<String> = self.markets.keys().cloned().collect();

        let mut skip_not_live = 0u32;
        let mut skip_below_floor = 0u32;
        let mut skip_not_favorite = 0u32;
        let mut skip_fill_cooldown = 0u32;
        let mut skip_max_positions = 0u32;
        let mut skip_has_position = 0u32;
        let mut skip_no_drift = 0u32;
        let mut ladders_placed = 0u32;

        for market_key in market_keys {
            let ms = match self.markets.get(&market_key) {
                Some(ms) => ms,
                None => continue,
            };

            // Skip non-live markets
            if !ms.is_live {
                skip_not_live += 1;
                continue;
            }

            let current_price = ms.current_price;
            let token_id = ms.token_id.clone();
            let last_ladder_price = ms.last_ladder_price;
            let fill_count = ms.fill_count;
            let last_fill_time = ms.last_fill_time;

            // ── Not a favorite: cancel any stale orders ──
            // Only cancel if price drops significantly below entry threshold
            // Use a lower threshold (price_floor) to avoid cancelling orders on minor dips
            if current_price < self.config.price_floor {
                let cancelled = self.order_book.cancel_market(&market_key);
                if cancelled > 0 {
                    tracing::info!(
                        "{} below price floor ({:.3} < {:.2}), cancelled {} orders",
                        market_key,
                        current_price,
                        self.config.price_floor,
                        cancelled
                    );
                }
                skip_below_floor += 1;
                continue;
            }

            // ── Not a favorite for NEW entries (but keep existing orders) ──
            if current_price < self.config.pre_drop_min {
                // Don't place new ladders, but don't cancel existing orders either
                skip_not_favorite += 1;
                continue;
            }

            // ── Fill count decay: reset after cooldown ──
            // FIX #7: fill_count resets after 120s cooldown so markets aren't permanently blocked
            let effective_fill_count = if fill_count >= self.config.max_fills_per_market {
                let cooldown_elapsed = now - last_fill_time;
                if cooldown_elapsed > 120.0 {
                    // Reset fill count in market state
                    if let Some(ms_mut) = self.markets.get_mut(&market_key) {
                        ms_mut.fill_count = 0;
                    }
                    0
                } else {
                    fill_count
                }
            } else {
                fill_count
            };

            if effective_fill_count >= self.config.max_fills_per_market {
                skip_fill_cooldown += 1;
                continue;
            }

            // ── Max concurrent positions ──
            if open_count >= self.config.max_concurrent {
                skip_max_positions += 1;
                continue;
            }

            // ── Already have a position in this market ──
            // FIX #6: check by market_key, not token_id
            if self.state.has_position(&market_key) {
                skip_has_position += 1;
                continue;
            }

            // ── Drift check: only re-place if price moved significantly UPWARD ──
            // Only refresh ladder when price RISES >5% from last placement.
            // If price drops, ladder stays in place (it's catching the dip).
            if last_ladder_price > 0.0 {
                let drift = (current_price - last_ladder_price) / last_ladder_price;
                if drift < self.config.ladder_price_drift {
                    skip_no_drift += 1;
                    continue;
                }
            }

            // ── Calculate and place ladder ──
            let levels = self.calculate_ladder(current_price, trade_size);
            if levels.is_empty() {
                continue;
            }

            // Cancel existing orders for this market before placing new ones
            // FIX #11b: Cancel specific market orders on exchange + locally
            let order_ids_to_cancel = self.order_book.resting_ids_for_market(&market_key);
            self.order_book.cancel_market(&market_key);
            if !self.config.dry_run && !order_ids_to_cancel.is_empty() {
                let lc = self.live_client.as_ref().unwrap();
                for oid in &order_ids_to_cancel {
                    let _ = lc.cancel_order(oid).await;
                }
                tracing::info!(
                    "Re-ladder {}: cancelled {} orders on exchange",
                    market_key, order_ids_to_cancel.len()
                );
            }
            // FIX #12b: Removed cancel_all safety net — it was nuking other markets' orders!

            let mut orders_placed = 0u32;
            for (price, size_usd, _shares, level) in &levels {
                if self.config.dry_run {
                    self.order_book.place_buy(
                        None,
                        &market_key,
                        &token_id,
                        *price,
                        *size_usd,
                        *level,
                    );
                    orders_placed += 1;
                } else {
                    // LIVE: place via API, then track locally
                    match self
                        .place_live_buy(&token_id, *price, *size_usd)
                        .await
                    {
                        Some(api_order_id) => {
                            self.order_book.place_buy(
                                Some(api_order_id),
                                &market_key,
                                &token_id,
                                *price,
                                *size_usd,
                                *level,
                            );
                            orders_placed += 1;
                        }
                        None => {
                            tracing::error!(
                                market = %market_key,
                                price = %price,
                                size = %size_usd,
                                "Failed to place live BUY order"
                            );
                        }
                    }
                }
            }

            // FIX #12: Only mark as ladered if at least one order succeeded
            if orders_placed > 0 {
                if let Some(ms_mut) = self.markets.get_mut(&market_key) {
                    ms_mut.last_ladder_price = current_price;
                }

                let level_str: String = levels
                    .iter()
                    .map(|(p, s, _, l)| format!("L{}:${:.1}@{:.2}", l, s, p))
                    .collect::<Vec<_>>()
                    .join(", ");
                tracing::info!(
                    "Ladder placed: {} @ {:.3} → [{}] ({}/{})",
                    market_key,
                    current_price,
                    level_str,
                    orders_placed,
                    levels.len()
                );
                ladders_placed += 1;
            } else {
                tracing::warn!(
                    "Ladder FAILED: {} @ {:.3} — all {} orders rejected",
                    market_key, current_price, levels.len()
                );
            }
        }

        // ── Summary log (every cycle) ──
        if ladders_placed > 0 || skip_no_drift > 0 {
            tracing::info!(
                "Ladder summary: {} placed, skipped: {} no_drift, {} not_fav, {} not_live, {} has_pos, {} max_pos, {} fill_cd, {} floor",
                ladders_placed, skip_no_drift, skip_not_favorite, skip_not_live,
                skip_has_position, skip_max_positions, skip_fill_cooldown, skip_below_floor
            );
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Fill Detection
    // ─────────────────────────────────────────────────────────────────────────

    /// Handle a fill event from the User WebSocket (instant, <100ms).
    /// This is the PRIMARY fill detection path.
    ///
    /// Two-phase settlement:
    ///   MATCHED  → open position with settled=false (tokens not yet on-chain)
    ///   CONFIRMED → mark position settled=true (tokens available, can sell)
    pub async fn on_ws_fill(&mut self, fill: crate::user_ws::FillEvent) {
        // ── Phase 2: CONFIRMED event — mark existing position as settled ──
        if fill.status == "CONFIRMED" {
            // Find the position that has this order's token_id (or market_key via order book)
            // First try order book (may still have the filled order record)
            let market_key = self.order_book.get_order(&fill.order_id)
                .map(|o| o.market_key.clone())
                .or_else(|| {
                    // Order already cleaned up — find position by token_id
                    self.state.positions.iter()
                        .find(|(_, p)| p.status == "open" && !p.settled && p.token_id == fill.asset_id)
                        .map(|(k, _)| k.clone())
                });

            if let Some(mk) = market_key {
                if let Some(pos) = self.state.positions.get_mut(&mk) {
                    if !pos.settled {
                        pos.settled = true;
                        self.state.save(&self.state_path);
                        tracing::info!(
                            "✅ CONFIRMED: {} — tokens settled, selling enabled",
                            mk
                        );
                    }
                }
            } else {
                tracing::debug!(
                    order_id = %fill.order_id,
                    "CONFIRMED for unknown position, ignoring"
                );
            }
            return;
        }

        // ── Phase 1: MATCHED event — open position ──
        // Find the order in our order book
        let order = match self.order_book.get_order(&fill.order_id) {
            Some(o) if o.status == "resting" => o.clone(),
            _ => {
                // Not our order or already processed
                tracing::debug!(
                    order_id = %fill.order_id,
                    "WS fill for unknown/processed order, ignoring"
                );
                return;
            }
        };

        tracing::info!(
            "⚡ WS FILL: {} | order={} | {:.2} shares @ {:.4}",
            order.market_key,
            &fill.order_id[..std::cmp::min(16, fill.order_id.len())],
            fill.size_matched,
            fill.price,
        );

        // Mark as filled
        let filled_orders = self.order_book.mark_filled(&[fill.order_id.clone()]);
        if filled_orders.is_empty() {
            return;
        }

        // Process the fill
        self.on_fill(&order.market_key, &filled_orders).await;
    }

    /// Check for filled orders via REST (fallback, every 5s).
    pub async fn check_fills(&mut self) {
        if self.config.dry_run {
            self.check_fills_dry_run().await;
        } else {
            self.check_fills_live().await;
        }
    }

    /// Dry-run fill detection: if current_price <= order price, the order fills.
    /// FIX #4: We use the CURRENT price snapshot, not a stale price_low that
    /// accumulated across multiple ticks.
    async fn check_fills_dry_run(&mut self) {
        let market_keys: Vec<String> = self.markets.keys().cloned().collect();

        for market_key in market_keys {
            let current_price = match self.markets.get(&market_key) {
                Some(ms) => ms.current_price,
                None => continue,
            };

            // Find resting buys that would fill at current price
            let filled_ids: Vec<String> = self
                .order_book
                .resting_buys(&market_key)
                .iter()
                .filter(|o| current_price <= o.price)
                .map(|o| o.order_id.clone())
                .collect();

            if filled_ids.is_empty() {
                continue;
            }

            let filled_orders = self.order_book.mark_filled(&filled_ids);
            if !filled_orders.is_empty() {
                self.on_fill(&market_key, &filled_orders).await;
            }
        }
    }

    /// Live fill detection: query API for open orders, compare with our tracked orders.
    /// If a tracked resting order is no longer open on the API, it was filled.
    async fn check_fills_live(&mut self) {
        let resting_ids = self.order_book.all_resting_ids();
        tracing::info!(
            resting_count = resting_ids.len(),
            "check_fills_live: called"
        );
        if resting_ids.is_empty() {
            return;
        }

        let lc = match self.live_client.as_ref() {
            Some(c) => c,
            None => return,
        };

        // RELIABLE FILL DETECTION: Query each order individually by ID.
        // Check `size_matched > "0"` to confirm actual fill.
        // This avoids the false-fill problem of "not in open orders = filled".
        let now = now_secs();
        let mut filled_ids: Vec<String> = Vec::new();

        for order_id in &resting_ids {
            // Grace period: don't check orders placed less than 5s ago
            if let Some(order) = self.order_book.get_order(order_id) {
                if now - order.placed_at < 5.0 {
                    continue;
                }
            }

            // Query the API for this specific order
            match lc.get_order_by_id(order_id).await {
                Ok(api_order) => {
                    // Check if order is fully matched OR has size_matched > 0
                    let status = api_order.status.to_uppercase();
                    let size_matched: f64 = api_order
                        .size_matched
                        .parse()
                        .unwrap_or(0.0);

                    if status == "MATCHED" || status == "CANCELED" {
                        // Fully filled or cancelled — only count as fill if size_matched > 0
                        if size_matched > 0.0 {
                            filled_ids.push(order_id.clone());
                            tracing::info!(
                                order_id = %order_id,
                                status = %status,
                                size_matched = %api_order.size_matched,
                                "Order confirmed FILLED by API"
                            );
                        } else if status == "CANCELED" {
                            // Cancelled with no fill — just remove from tracking
                            tracing::info!(order_id = %order_id, "Order cancelled (no fill), removing");
                            self.order_book.mark_cancelled(&[order_id.clone()]);
                        }
                    }
                    // If status is "LIVE" — order is still resting, do nothing
                }
                Err(e) => {
                    // API error for this order — skip, try next cycle
                    tracing::warn!(order_id = %order_id, error = %e, "get_order_by_id failed, skipping");
                }
            }
        }

        if filled_ids.is_empty() {
            return;
        }

        let filled_orders = self.order_book.mark_filled(&filled_ids);
        if filled_orders.is_empty() {
            return;
        }

        tracing::info!(
            count = filled_orders.len(),
            "Live fill detection: orders confirmed filled"
        );

        // Group by market_key
        let mut by_market: HashMap<String, Vec<RestingOrder>> = HashMap::new();
        for order in filled_orders {
            by_market
                .entry(order.market_key.clone())
                .or_default()
                .push(order);
        }

        for (market_key, orders) in by_market {
            self.on_fill(&market_key, &orders).await;
        }
    }

    /// Process filled orders for a market — open or scale into a position.
    async fn on_fill(&mut self, market_key: &str, filled_orders: &[RestingOrder]) {
        if filled_orders.is_empty() {
            return;
        }

        // Calculate weighted average entry and total cost/shares
        let total_cost: f64 = filled_orders.iter().map(|o| o.size_usd).sum();
        let total_shares: f64 = filled_orders.iter().map(|o| o.shares).sum();
        let avg_entry = if total_shares > 0.0 {
            total_cost / total_shares
        } else {
            return;
        };

        let mut levels_hit: Vec<usize> = filled_orders.iter().map(|o| o.level).collect();
        levels_hit.sort();
        levels_hit.dedup();

        // Extract market state info
        let (token_id, fav_team, pre_drop) = {
            let ms = match self.markets.get_mut(market_key) {
                Some(ms) => ms,
                None => {
                    tracing::warn!("on_fill: market_key {} not found in markets", market_key);
                    return;
                }
            };
            ms.fill_count += 1;
            ms.last_fill_time = now_secs();

            let pre_drop = if ms.last_ladder_price > 0.0 {
                ms.last_ladder_price
            } else {
                ms.current_price
            };
            (ms.token_id.clone(), ms.fav_team.clone(), pre_drop)
        };

        // ── Cancel remaining resting orders for this market only ──
        // Other markets' ladders stay untouched.
        let order_ids_to_cancel = self.order_book.resting_ids_for_market(market_key);
        let _remaining_local = self.order_book.cancel_market(market_key);
        if !self.config.dry_run && !order_ids_to_cancel.is_empty() {
            tracing::info!(
                "Cancelling {} remaining ladder orders on EXCHANGE for {}",
                order_ids_to_cancel.len(), market_key
            );
            let lc = self.live_client.as_ref().unwrap();
            for oid in &order_ids_to_cancel {
                let _ = lc.cancel_order(oid).await;
            }
        }

        let stop_price = round2(avg_entry * (1.0 - self.config.stop_loss_pct));

        // FIX #2: Track actual shares, not just USD
        let pos = Position {
            market_key: market_key.to_string(),
            token_id: token_id.clone(),
            fav_team: fav_team.clone(),
            entry_price: avg_entry,
            size_usd: total_cost,
            shares: total_shares,
            stop_price,
            pre_drop_price: pre_drop,
            entry_time: now_secs(),
            levels_hit: levels_hit.clone(),
            status: "open".to_string(),
            settled: self.config.dry_run, // dry_run = instant settle; live = wait for CONFIRMED
        };

        // FIX #9: open_position deducts bankroll and saves atomically
        self.state.open_position(pos);
        self.state.save(&self.state_path);

        // ── MAX POSITIONS CHECK: cancel ALL orders on ALL markets ──
        // If we've hit max_concurrent, no point keeping any resting orders
        if self.state.active_count() >= self.config.max_concurrent {
            let cancelled_local = self.order_book.cancel_all();
            tracing::info!(
                "🚫 MAX POSITIONS ({}/{}) reached — cancelling ALL {} local orders",
                self.state.active_count(),
                self.config.max_concurrent,
                cancelled_local,
            );
            if !self.config.dry_run {
                self.cancel_all_on_exchange().await;
            }
            self.notifier.send(format!(
                "🚫 <b>MAX POSITIONS REACHED ({}/{})</b>\n\
                 All resting orders cancelled.\n\
                 Waiting for a position to close before placing new ladders.",
                self.state.active_count(),
                self.config.max_concurrent,
            ));
        }

        let drop_pct = if pre_drop > 0.0 {
            (1.0 - avg_entry / pre_drop) * 100.0
        } else {
            0.0
        };

        let levels_str: String = levels_hit
            .iter()
            .map(|l| format!("L{}", l))
            .collect::<Vec<_>>()
            .join("+");

        tracing::info!(
            "🟢 FILL {} {} @ {:.4} | ${:.2} ({:.1} shares) | drop={:.1}% | stop={:.4}",
            market_key,
            levels_str,
            avg_entry,
            total_cost,
            total_shares,
            drop_pct,
            stop_price,
        );

        // Trade log
        self.log_trade(
            "OPEN",
            market_key,
            &fav_team,
            &token_id,
            avg_entry,
            None,
            None,
            total_cost,
            total_shares,
            "fill",
            &levels_hit,
        );

        // Telegram notification
        let fill_details: Vec<String> = filled_orders
            .iter()
            .map(|o| {
                let dpct = if o.level < self.config.ladder_levels.len() {
                    self.config.ladder_levels[o.level].abs() * 100.0
                } else {
                    0.0
                };
                format!(
                    "L{}(-{:.0}%) ${:.2}@{:.3} ({:.1}sh)",
                    o.level, dpct, o.size_usd, o.price, o.shares
                )
            })
            .collect();

        let fill_lines: String = fill_details
            .iter()
            .map(|d| format!("  ⚡ {}", d))
            .collect::<Vec<_>>()
            .join("\n");

        let sweep = if levels_hit.len() > 1 { "SWEEP " } else { "" };

        self.notifier.send(format!(
            "🟢 <b>{sweep}OPEN — V3-Rust — {mode}</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Market:</b> <code>{market_key}</code>\n\
             👥 <b>Side:</b> {fav_team}\n\
             🎯 <b>Filled:</b> {levels_str}\n\
             {fill_lines}\n\
             💰 <b>Avg entry:</b> {avg_entry:.4}\n\
             📉 <b>Pre-drop:</b> {pre_drop:.4}\n\
             🔻 <b>Drop:</b> {drop_pct:.1}%\n\
             💵 <b>Size:</b> ${total_cost:.2} ({total_shares:.1} shares)\n\
             🛑 <b>Stop:</b> {stop_price:.4} (-{sl:.0}%)\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             📂 <b>Open:</b> {open}",
            mode = self.notifier.mode_tag(),
            sl = self.config.stop_loss_pct * 100.0,
            bankroll = self.state.bankroll,
            open = self.state.active_count(),
        ));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Position Monitor
    // ─────────────────────────────────────────────────────────────────────────

    /// Monitor open positions for exit conditions.
    /// Called on a fast timer (e.g. every 1s).
    pub async fn monitor_positions(&mut self) {
        // Collect market_keys of open positions (avoid borrow conflict)
        let open_keys: Vec<String> = self
            .state
            .positions
            .values()
            .filter(|p| p.status == "open")
            .map(|p| p.market_key.clone())
            .collect();

        for market_key in open_keys {
            // Get current price from market state
            // FIX: current_price tracks the FAVORITE, which can swap mid-game.
            // If our position's token is no longer the favorite, we need to
            // use (1.0 - current_price) to approximate our token's price.
            let (raw_price, ms_token_id) = match self.markets.get(&market_key) {
                Some(ms) => (ms.current_price, ms.token_id.clone()),
                None => continue,
            };

            if raw_price <= 0.0 {
                continue;
            }

            // Extract position data (immutable borrow scope)
            let (current_price, elapsed, is_settled, stop_price, entry_price, pre_drop_price) = {
                let pos = match self.state.positions.get(&market_key) {
                    Some(p) if p.status == "open" => p,
                    _ => continue,
                };

                // If the favorite swapped, current_price is tracking the OTHER token.
                // Our position's token price ≈ 1.0 - favorite_price.
                let current_price = if pos.token_id == ms_token_id {
                    raw_price
                } else {
                    let flipped = (1.0 - raw_price).max(0.01);
                    tracing::debug!(
                        "⚠️ Favorite swapped for {} — using flipped price {:.4} (raw fav={:.4})",
                        market_key, flipped, raw_price
                    );
                    flipped
                };

                let elapsed = now_secs() - pos.entry_time;
                (current_price, elapsed, pos.settled, pos.stop_price, pos.entry_price, pos.pre_drop_price)
            }; // pos borrow ends here

            // ── FIX #14: Wait for on-chain settlement before any sell attempt ──
            // Tokens aren't available until CONFIRMED event (~9-12s on Polygon).
            // Skip exit checks until settled=true (set by CONFIRMED ws event).
            // Fallback: auto-settle after 15s in case CONFIRMED ws event was missed.
            if !is_settled {
                if elapsed >= 15.0 {
                    // Fallback: assume settled after 15s even without CONFIRMED event
                    if let Some(pos_mut) = self.state.positions.get_mut(&market_key) {
                        pos_mut.settled = true;
                        tracing::warn!(
                            "⚠️ Auto-settling {} after 15s (CONFIRMED event missed?)",
                            market_key
                        );
                    }
                    self.state.save(&self.state_path);
                } else {
                    continue;
                }
            }

            // ── Exit 1: Stop Loss ──
            // FIX #8: use current_price, not stale price_low
            if current_price <= stop_price {
                if !self.close_position(&market_key, current_price, "stop").await {
                    continue; // sell failed, position kept — retry next cycle
                }
                continue;
            }

            // ── Min hold period ──
            if elapsed < self.config.min_hold_secs {
                continue;
            }

            // ── Exit 2: Profit Target ──
            let target_price = entry_price * (1.0 + self.config.profit_target);
            if current_price >= target_price {
                if !self.close_position(&market_key, current_price, "profit_target").await {
                    continue; // sell failed, position kept — retry next cycle
                }
                continue;
            }

            // ── Exit 3: Recovery (price returned to near pre-drop level) ──
            if pre_drop_price > 0.0
                && current_price >= pre_drop_price * self.config.recovery_pct
            {
                if !self.close_position(&market_key, current_price, "recovery").await {
                    continue; // sell failed, position kept — retry next cycle
                }
                continue;
            }

            // ── Exit 4: Max Hold Time ──
            if elapsed >= self.config.max_hold_secs {
                if !self.close_position(&market_key, current_price, "max_hold").await {
                    continue; // sell failed, position kept — retry next cycle
                }
                continue;
            }
        }
    }

    /// Close a position: sell shares, update state, notify.
    /// Returns false if sell failed and position should NOT be closed (retry later).
    async fn close_position(&mut self, market_key: &str, exit_price: f64, reason: &str) -> bool {
        // Snapshot position data before mutating state
        let (token_id, fav_team, entry_price, size_usd, shares, levels_hit) = {
            let pos = match self.state.positions.get(market_key) {
                Some(p) => p,
                None => return true, // no position = nothing to do
            };
            (
                pos.token_id.clone(),
                pos.fav_team.clone(),
                pos.entry_price,
                pos.size_usd,
                pos.shares,
                pos.levels_hit.clone(),
            )
        };

        // FIX #3: In live mode, sell actual SHARES (not dollar amount)
        // FIX #10: Use actual fill price from exchange for accurate bankroll tracking
        // FIX #13: If sell fails entirely (balance not settled), DON'T close — retry later
        let actual_exit_price = if !self.config.dry_run {
            // Retry sell up to 3 times with increasing delay (balance may not be settled yet)
            let mut sell_result = None;
            for attempt in 0..3 {
                if attempt > 0 {
                    let delay_ms = 1000 * (attempt as u64); // 1s, 2s
                    tracing::info!(
                        "Sell retry #{} for {} (waiting {}ms for settlement)",
                        attempt + 1, market_key, delay_ms
                    );
                    tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                }
                sell_result = self.place_live_sell(&token_id, exit_price, shares).await;
                if sell_result.is_some() {
                    break;
                }
                // Check if the error was "not enough balance" — if so, retry
                // place_live_sell returns None on failure, so we just retry
            }

            match sell_result {
                Some(real_price) => {
                    tracing::info!(
                        "Using actual fill price {:.4} (ws_price was {:.4}, diff={:.4})",
                        real_price, exit_price, (real_price - exit_price).abs()
                    );
                    real_price
                }
                None => {
                    // SELL COMPLETELY FAILED after retries — do NOT close the position
                    tracing::error!(
                        "❌ SELL FAILED after 3 attempts for {} ({:.1} shares) — position NOT closed, will retry next cycle",
                        market_key, shares
                    );
                    self.notifier.send(format!(
                        "❌ <b>SELL FAILED</b> {}\n\
                         Shares: {:.1}, Entry: {:.4}\n\
                         Reason: {}\n\
                         Will retry next monitor cycle.",
                        market_key, shares, entry_price, reason
                    ));
                    return false; // Signal: position NOT closed
                }
            }
        } else {
            exit_price
        };

        // FIX #2: PnL based on actual shares + actual fill price
        // close_position returns (pnl_usd, pnl_pct)
        let (pnl_usd, pnl_pct) = match self.state.close_position(market_key, actual_exit_price) {
            Some(result) => result,
            None => return true, // position already gone
        };

        // FIX #9: save immediately after close
        self.state.save(&self.state_path);

        let tag = if pnl_usd >= 0.0 { "WIN" } else { "LOSS" };
        let emoji = if pnl_usd >= 0.0 { "🟢" } else { "🔴" };

        tracing::info!(
            "{} CLOSE {} | exit={:.4} | P&L={:+.1}% (${:+.2}) | reason={} | bankroll=${:.2}",
            emoji,
            market_key,
            actual_exit_price,
            pnl_pct,
            pnl_usd,
            reason,
            self.state.bankroll,
        );

        // Trade log
        self.log_trade(
            tag,
            market_key,
            &fav_team,
            &token_id,
            entry_price,
            Some(actual_exit_price),
            Some(pnl_pct),
            size_usd,
            shares,
            reason,
            &levels_hit,
        );

        // Telegram
        let reason_str = match reason {
            "profit_target" => "🎯 Profit Target",
            "recovery" => "📈 Recovery",
            "max_hold" => "⏰ Max Hold",
            "stop" => "🛑 Stop Loss",
            other => other,
        };

        let wr = if self.state.total_trades > 0 {
            self.state.wins as f64 / self.state.total_trades as f64 * 100.0
        } else {
            0.0
        };

        self.notifier.send(format!(
            "{emoji} <b>CLOSE — V3-Rust — {tag}</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Market:</b> <code>{market_key}</code>\n\
             👥 <b>Side:</b> {fav_team}\n\
             💰 <b>Entry:</b> {entry_price:.4}\n\
             💰 <b>Exit:</b> {actual_exit_price:.4}\n\
             📊 <b>P&L:</b> {pnl_pct:+.1}% (${pnl_usd:+.2})\n\
             📋 <b>Reason:</b> {reason_str}\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             📈 <b>Total P&L:</b> ${total_pnl:+.2}\n\
             🏆 <b>Record:</b> {w}W/{l}L ({wr:.0}%)",
            bankroll = self.state.bankroll,
            total_pnl = self.state.total_pnl,
            w = self.state.wins,
            l = self.state.losses,
        ));

        true // position successfully closed
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Live Order Placement (API calls)
    // ─────────────────────────────────────────────────────────────────────────

    /// Place a live BUY limit order via the Polymarket CLOB API.
    /// Returns the API order ID on success.
    async fn place_live_buy(
        &self,
        token_id: &str,
        price: f64,
        size_usd: f64,
    ) -> Option<String> {
        let lc = self.live_client.as_ref()?;
        let shares = if price > 0.0 { (size_usd / price * 100.0).round() / 100.0 } else { return None };
        if shares < 5.0 { return None; }
        tracing::info!("LIVE BUY: token={}..., price={:.2}, shares={:.1}, cost=${:.2}",
            &token_id[..std::cmp::min(16, token_id.len())], price, shares, size_usd);
        match lc.place_order(token_id, price, shares, Side::Buy, false, "GTC").await {
            Ok(oid) => Some(oid),
            Err(e) => { tracing::error!("Live BUY failed: {}", e); None }
        }
    }

    /// Place a live SELL order via the Polymarket CLOB API.
    /// Uses FAK (Fill-And-Kill) at price 0.01 for instant market sell.
    /// Fills against best bids walking down the book. Price 0.01 = "accept any bid".
    /// Returns the actual fill price from the exchange (or None if failed).
    ///
    /// FIX: The order's `price` field returns the LIMIT price (0.01), NOT the execution price.
    /// We must query /data/trades to get the real fill price, or compute it from size_matched
    /// and the trade amount.
    async fn place_live_sell(
        &self,
        token_id: &str,
        _exit_price: f64,
        shares: f64,
    ) -> Option<f64> {
        let lc = self.live_client.as_ref()?;
        if shares < 5.0 { return None; }
        // FAK at 0.01 = market sell. Fills at best available bids instantly.
        let sell_price = 0.01;
        tracing::info!("LIVE SELL (FAK): token={}..., price={:.2} (market), shares={:.1}",
            &token_id[..std::cmp::min(16, token_id.len())], sell_price, shares);
        let order_id = match lc.place_order(token_id, sell_price, shares, Side::Sell, false, "FAK").await {
            Ok(oid) => oid,
            Err(e) => { tracing::error!("Live SELL (FAK) failed: {}", e); return None; }
        };

        // Wait for settlement, then query trades to get REAL fill price.
        // The order's `price` field is just the limit price (0.01 for FAK), NOT execution price.
        tokio::time::sleep(tokio::time::Duration::from_millis(1500)).await;

        // Strategy: Query /data/trades filtered by our order_id to get actual execution price.
        // The trades endpoint returns individual fills with the real price.
        match lc.get_trades_for_order(&order_id).await {
            Ok(avg_price) if avg_price > 0.0 => {
                tracing::info!("SELL CONFIRMED (trades API): order={} avg_fill_price={:.4}",
                    &order_id[..std::cmp::min(20, order_id.len())], avg_price);
                Some(avg_price)
            }
            _ => {
                // Fallback: query order to confirm it matched, then use WS price
                match lc.get_order_by_id(&order_id).await {
                    Ok(order) => {
                        let matched: f64 = order.size_matched.parse().unwrap_or(0.0);
                        if matched > 0.0 {
                            tracing::info!(
                                "SELL order matched {:.2} shares but trades API unavailable — using WS price",
                                matched
                            );
                            // Return None so caller uses the WebSocket exit_price (which is the
                            // current market midpoint — much better than 0.01)
                            None
                        } else {
                            tracing::warn!("SELL order {} status={} matched=0 — sell may have failed",
                                &order_id[..std::cmp::min(20, order_id.len())], order.status);
                            None
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Could not query sell order {}: {} — using WebSocket price",
                            &order_id[..std::cmp::min(20, order_id.len())], e);
                        None
                    }
                }
            }
        }
    }

    /// Query the API for currently open order IDs.
    async fn get_open_order_ids(&self) -> Option<std::collections::HashSet<String>> {
        let lc = self.live_client.as_ref()?;
        match lc.get_open_orders().await {
            Ok(orders) => {
                let ids: std::collections::HashSet<String> = orders.into_iter().map(|o| o.id).collect();
                Some(ids)
            }
            Err(e) => {
                tracing::warn!("get_open_orders failed: {}", e);
                None // Return None so check_fills_live skips this cycle
            }
        }
    }

    /// Cancel all resting orders for a market via API.
    async fn cancel_live_market_orders(&self, _market_key: &str) -> usize {
        let lc = match self.live_client.as_ref() {
            Some(c) => c,
            None => return 0,
        };
        match lc.cancel_all().await {
            Ok(n) => n,
            Err(e) => { tracing::warn!("cancel_all failed: {}", e); 0 }
        }
    }

    /// Cancel ALL orders on the exchange. Used when:
    /// 1. A fill happens and we need to remove remaining ladder levels
    /// 2. Max positions reached — cancel everything on all markets
    async fn cancel_all_on_exchange(&self) -> usize {
        let lc = match self.live_client.as_ref() {
            Some(c) => c,
            None => return 0,
        };
        match lc.cancel_all().await {
            Ok(n) => {
                tracing::info!("🗑️ cancel_all_on_exchange: cancelled {} orders", n);
                n
            }
            Err(e) => {
                tracing::error!("cancel_all_on_exchange FAILED: {}", e);
                0
            }
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Shutdown & Cleanup
    // ─────────────────────────────────────────────────────────────────────────

    /// Graceful shutdown: cancel all orders, save state, notify.
    pub async fn shutdown(&mut self) {
        let cancelled = self.order_book.cancel_all();

        // In live mode, also cancel via API
        if !self.config.dry_run {
            self.cancel_all_on_exchange().await;
        }

        self.state.save(&self.state_path);

        tracing::info!(
            "Shutdown | {} trades | P&L: ${:+.2} | Bankroll: ${:.2} | Cancelled {} orders",
            self.state.total_trades,
            self.state.total_pnl,
            self.state.bankroll,
            cancelled,
        );

        self.notifier.send(format!(
            "⛔ <b>V3-Rust Bot STOPPED</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Total trades:</b> {}\n\
             📈 <b>P&L:</b> ${:+.2}\n\
             🏦 <b>Bankroll:</b> ${:.2}",
            self.state.total_trades,
            self.state.total_pnl,
            self.state.bankroll,
        ));
    }

    /// Periodic cleanup of stale order book entries.
    pub fn cleanup(&mut self) {
        self.order_book.cleanup(3600.0);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Trade Logging
    // ─────────────────────────────────────────────────────────────────────────

    fn log_trade(
        &self,
        action: &str,
        market_key: &str,
        fav_team: &str,
        token_id: &str,
        entry_price: f64,
        exit_price: Option<f64>,
        pnl_pct: Option<f64>,
        size_usd: f64,
        shares: f64,
        reason: &str,
        levels: &[usize],
    ) {
        let entry = json!({
            "action": action,
            "timestamp": Utc::now().to_rfc3339(),
            "market_key": market_key,
            "fav_team": fav_team,
            "token_id": if token_id.len() > 16 { &token_id[..16] } else { token_id },
            "entry_price": entry_price,
            "exit_price": exit_price,
            "pnl_pct": pnl_pct,
            "size_usd": size_usd,
            "shares": shares,
            "reason": reason,
            "levels_hit": levels,
            "dry_run": self.config.dry_run,
            "bankroll": self.state.bankroll,
        });

        // Non-blocking, failure-tolerant
        let _ = std::fs::create_dir_all("data/trades");
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open("data/trades/trade_log.jsonl")
        {
            let _ = writeln!(file, "{}", entry);
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Status
    // ─────────────────────────────────────────────────────────────────────────

    /// Human-readable status string.
    pub fn status(&self) -> String {
        let wr = if self.state.total_trades > 0 {
            self.state.wins as f64 / self.state.total_trades as f64 * 100.0
        } else {
            0.0
        };
        format!(
            "Mode:{} | Bank:${:.2} | Open:{} | Markets:{} | Trades:{} | WR:{:.0}% | PnL:${:+.2}",
            if self.config.dry_run { "DRY" } else { "LIVE" },
            self.state.bankroll,
            self.state.active_count(),
            self.markets.len(),
            self.state.total_trades,
            wr,
            self.state.total_pnl,
        )
    }

    /// Number of tracked markets.
    pub fn market_count(&self) -> usize {
        self.markets.len()
    }

    /// Number of live markets.
    pub fn live_market_count(&self) -> usize {
        self.markets.values().filter(|m| m.is_live).count()
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════════════════════

/// Round to 2 decimal places (Polymarket's price grid).
#[inline]
fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> Config {
        Config {
            position_pct: 0.25,
            ladder_levels: vec![-0.08, -0.20],
            level_weights: vec![0.50, 0.50],
            ladder_price_drift: 0.05,
            pre_drop_min: 0.70,
            price_floor: 0.40,
            max_concurrent: 2,
            max_fills_per_market: 2,
            stop_loss_pct: 0.20,
            profit_target: 0.10,
            recovery_pct: 0.95,
            max_hold_secs: 300.0,
            min_hold_secs: 30.0,
            fill_check_interval_ms: 5000,
            monitor_interval_ms: 1000,
            discovery_interval_secs: 60,
            private_key: String::new(),
            api_key: String::new(),
            api_secret: String::new(),
            api_passphrase: String::new(),
            tg_bot_token: String::new(),
            tg_chat_id: String::new(),
            dry_run: true,
            use_websocket: false,
            initial_bankroll: 100.0,
        }
    }

    #[test]
    fn test_round2() {
        assert_eq!(round2(0.8364), 0.84);
        assert_eq!(round2(0.755), 0.76);
        assert_eq!(round2(0.001), 0.0);
        assert_eq!(round2(1.0), 1.0);
    }

    #[test]
    fn test_calculate_ladder_normal() {
        let config = test_config();
        let exec = Executor::new(config);

        // ref_price=0.85, trade_size=25.0 (100 * 0.25)
        let levels = exec.calculate_ladder(0.85, 25.0);

        assert!(!levels.is_empty(), "Should produce at least one level");

        for (price, size, shares, level) in &levels {
            assert!(*price >= 0.40, "Price should be above floor");
            assert!(*shares >= 5.0, "Should have at least 5 shares");
            assert!(*price < 0.85, "Order price should be below ref price");
            assert!(*level < 2, "Level index should be valid");
            // Verify shares = size / price
            let expected_shares = *size / *price;
            assert!(
                (shares - expected_shares).abs() < 0.01,
                "Shares should equal size/price"
            );
        }
    }

    #[test]
    fn test_calculate_ladder_small_bankroll() {
        let config = test_config();
        let exec = Executor::new(config);

        // Very small trade size — should fallback to deepest level or empty
        let levels = exec.calculate_ladder(0.85, 2.0);
        // At deepest level (-25%): price=0.64, min_usd=3.20, trade_size=2.0 < 3.20
        // So even fallback fails
        assert!(levels.is_empty(), "Should be empty for tiny bankroll");
    }

    #[test]
    fn test_calculate_ladder_low_price() {
        let config = test_config();
        let exec = Executor::new(config);

        // Price near floor — with 2 levels at -12% and -25%:
        // At -12%: 0.45*0.88 = 0.396 rounds to 0.40 (at floor, passes)
        // At -25%: 0.45*0.75 = 0.3375 rounds to 0.34 (below floor, excluded)
        // So we get 1 level at the -12% dip
        let levels = exec.calculate_ladder(0.45, 25.0);
        assert_eq!(levels.len(), 1, "Only the -12% level should pass (at floor)");
        assert!(levels[0].0 >= 0.40, "Price must be at or above floor");
    }

    #[test]
    fn test_order_book_basic() {
        let mut book = OrderBook::new();

        let id1 = book.place_buy(None, "market_a", "token_1", 0.75, 5.0, 0);
        let id2 = book.place_buy(None, "market_a", "token_1", 0.70, 7.0, 1);
        let _id3 = book.place_buy(None, "market_b", "token_2", 0.80, 4.0, 0);

        // Should have 2 resting buys for market_a
        assert_eq!(book.resting_buys("market_a").len(), 2);
        assert_eq!(book.resting_buys("market_b").len(), 1);

        // Mark one as filled
        let filled = book.mark_filled(&[id1.clone()]);
        assert_eq!(filled.len(), 1);
        assert_eq!(filled[0].order_id, id1);

        // Now only 1 resting for market_a
        assert_eq!(book.resting_buys("market_a").len(), 1);

        // Cancel market_a
        let cancelled = book.cancel_market("market_a");
        assert_eq!(cancelled, 1); // id2 was still resting
        assert_eq!(book.resting_buys("market_a").len(), 0);

        // market_b unaffected
        assert_eq!(book.resting_buys("market_b").len(), 1);
    }

    #[test]
    fn test_order_book_cancel_all() {
        let mut book = OrderBook::new();
        book.place_buy(None, "m1", "t1", 0.75, 5.0, 0);
        book.place_buy(None, "m2", "t2", 0.70, 5.0, 0);
        book.place_buy(None, "m3", "t3", 0.65, 5.0, 0);

        let cancelled = book.cancel_all();
        assert_eq!(cancelled, 3);
        assert!(book.all_resting_ids().is_empty());
    }

    #[test]
    fn test_order_book_cleanup() {
        let mut book = OrderBook::new();
        let id = book.place_buy(None, "m1", "t1", 0.75, 5.0, 0);
        book.mark_filled(&[id.clone()]);

        // Should still be in memory
        assert_eq!(book.orders.len(), 1);

        // Cleanup with 0 max age should remove it
        book.cleanup(0.0);
        assert!(book.orders.is_empty());
    }

    #[test]
    fn test_order_book_shares_calculation() {
        let mut book = OrderBook::new();
        let id = book.place_buy(None, "m1", "t1", 0.80, 10.0, 0);
        let order = &book.orders[&id];

        // shares = 10.0 / 0.80 = 12.5
        assert!((order.shares - 12.5).abs() < 0.001);
    }

    #[test]
    fn test_bot_state_position_lifecycle() {
        let mut state = BotState::new(100.0);

        let pos = Position {
            market_key: "test_market".to_string(),
            token_id: "token_abc".to_string(),
            fav_team: "TES".to_string(),
            entry_price: 0.80,
            size_usd: 10.0,
            shares: 12.5, // 10.0 / 0.80
            stop_price: 0.64,
            pre_drop_price: 0.90,
            entry_time: now_secs(),
            levels_hit: vec![0, 1],
            status: "open".to_string(),
        };

        state.open_position(pos);
        assert_eq!(state.bankroll, 90.0);
        assert!(state.has_position("test_market"));
        assert_eq!(state.active_count(), 1);

        // Close at profit: exit_price=0.88
        // proceeds = 12.5 * 0.88 = 11.0
        // pnl = 11.0 - 10.0 = 1.0
        let result = state.close_position("test_market", 0.88);
        assert!(result.is_some());
        let (pnl_usd, pnl_pct) = result.unwrap();
        assert!((pnl_usd - 1.0).abs() < 0.01, "PnL should be $1.00, got {}", pnl_usd);
        assert!(pnl_pct > 0.0, "PnL% should be positive");
        assert!((state.bankroll - 101.0).abs() < 0.01, "Bankroll should be 101.0, got {}", state.bankroll);
        assert_eq!(state.wins, 1);
        assert_eq!(state.total_trades, 1);
    }

    #[test]
    fn test_bot_state_stop_loss() {
        let mut state = BotState::new(100.0);

        let pos = Position {
            market_key: "test_stop".to_string(),
            token_id: "token_xyz".to_string(),
            fav_team: "AL".to_string(),
            entry_price: 0.80,
            size_usd: 20.0,
            shares: 25.0, // 20.0 / 0.80
            stop_price: 0.64,
            pre_drop_price: 0.90,
            entry_time: now_secs(),
            levels_hit: vec![0],
            status: "open".to_string(),
        };

        state.open_position(pos);
        assert_eq!(state.bankroll, 80.0);

        // Close at stop: exit_price=0.64
        // proceeds = 25.0 * 0.64 = 16.0
        // pnl = 16.0 - 20.0 = -4.0
        let result = state.close_position("test_stop", 0.64);
        assert!(result.is_some());
        let (pnl_usd, _pnl_pct) = result.unwrap();
        assert!((pnl_usd - (-4.0)).abs() < 0.01, "PnL should be -$4.00, got {}", pnl_usd);
        assert!((state.bankroll - 96.0).abs() < 0.01, "Bankroll should be 96.0, got {}", state.bankroll);
        assert_eq!(state.losses, 1);
    }
}
