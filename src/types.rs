/// Types — shared data structures used across modules.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ─── Price Update (from capturer → executor) ────────────────────────────────

#[derive(Debug, Clone)]
pub struct PriceUpdate {
    pub market_key: String,       // e.g. "lol-tes-al-2026-05-01_g1"
    pub token_id: String,         // favorite token ID
    pub token_id_b: String,       // underdog token ID
    pub team_a: String,
    pub team_b: String,
    pub fav_team: String,
    pub current_price: f64,
    pub is_live: bool,
}

// ─── Market (from discovery) ────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Market {
    pub slug: String,             // event slug: "lol-tes-al-2026-05-01"
    pub market_key: String,       // unique key: "lol-tes-al-2026-05-01_g1"
    pub title: String,
    pub token_a: String,
    pub token_b: String,
    pub team_a: String,
    pub team_b: String,
    pub game_number: u32,
    pub condition_id: Option<String>,  // market condition ID for User WS subscription
}

// ─── Market State (executor internal) ───────────────────────────────────────

#[derive(Debug, Clone)]
pub struct MarketState {
    pub market_key: String,
    pub current_price: f64,
    pub token_id: String,         // current favorite token
    pub token_id_b: String,       // current underdog token
    pub fav_team: String,
    pub is_live: bool,
    pub last_ladder_price: f64,
    pub fill_count: usize,
    pub last_fill_time: f64,      // for cooldown-based reset
}

// ─── Position (tracked by market_key, stores shares) ────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub market_key: String,
    pub token_id: String,         // the token we actually bought
    pub fav_team: String,
    pub entry_price: f64,
    pub size_usd: f64,
    pub shares: f64,              // ← NEW: actual shares held
    pub stop_price: f64,
    pub pre_drop_price: f64,
    pub entry_time: f64,
    pub levels_hit: Vec<usize>,
    pub status: String,           // "open" or "closed"
    #[serde(default)]
    pub settled: bool,            // true after on-chain CONFIRMED (tokens available to sell)
}

// ─── Resting Order ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestingOrder {
    pub order_id: String,
    pub market_key: String,
    pub token_id: String,
    pub side: String,             // "BUY" or "SELL"
    pub price: f64,
    pub size_usd: f64,
    pub shares: f64,
    pub level: usize,
    pub placed_at: f64,
    pub status: String,           // "resting", "filled", "cancelled"
}

// ─── Open Order (from API) ──────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct OpenOrder {
    pub id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub original_size: String,
    #[serde(default)]
    pub size_matched: String,
    #[serde(default)]
    pub asset_id: String,
}

// ─── Bot State (persisted) ──────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    pub bankroll: f64,
    pub positions: HashMap<String, Position>,  // keyed by market_key
    pub total_pnl: f64,
    pub wins: u32,
    pub losses: u32,
    pub total_trades: u32,
}

impl BotState {
    pub fn new(bankroll: f64) -> Self {
        Self {
            bankroll,
            positions: HashMap::new(),
            total_pnl: 0.0,
            wins: 0,
            losses: 0,
            total_trades: 0,
        }
    }

    pub fn open_position(&mut self, pos: Position) {
        let cost = pos.size_usd;
        self.bankroll = (self.bankroll - cost).max(0.0); // ← GUARD: never negative
        self.positions.insert(pos.market_key.clone(), pos);
    }

    pub fn close_position(&mut self, market_key: &str, exit_price: f64) -> Option<(f64, f64)> {
        let pos = self.positions.remove(market_key)?;
        let proceeds = pos.shares * exit_price;
        let pnl = proceeds - pos.size_usd;
        let pnl_pct = (exit_price - pos.entry_price) / pos.entry_price * 100.0;

        self.bankroll += proceeds;
        self.total_pnl += pnl;
        self.total_trades += 1;
        if pnl >= 0.0 {
            self.wins += 1;
        } else {
            self.losses += 1;
        }

        Some((pnl, pnl_pct))
    }

    pub fn active_count(&self) -> usize {
        self.positions.values().filter(|p| p.status == "open").count()
    }

    /// Total capital locked in open positions (cost basis).
    /// Used for trade sizing: trade_size = (bankroll + open_cost) * POSITION_PCT
    /// This ensures all positions are sized equally regardless of order.
    pub fn open_positions_cost(&self) -> f64 {
        self.positions.values()
            .filter(|p| p.status == "open")
            .map(|p| p.size_usd)
            .sum()
    }

    pub fn has_position(&self, market_key: &str) -> bool {
        self.positions.contains_key(market_key)
    }

    pub fn save(&self, path: &str) {
        let _ = std::fs::create_dir_all("data");
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let tmp = format!("{}.tmp", path);
            if std::fs::write(&tmp, &json).is_ok() {
                let _ = std::fs::rename(&tmp, path);
            }
        }
    }

    pub fn load(path: &str, default_bankroll: f64) -> Self {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(|| Self::new(default_bankroll))
    }
}

// ─── Helpers ────────────────────────────────────────────────────────────────

pub fn now_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
