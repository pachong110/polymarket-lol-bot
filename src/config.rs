/// Configuration — all settings with env var overrides.
use std::env;

#[derive(Clone, Debug)]
pub struct Config {
    // Trading
    pub position_pct: f64,
    pub ladder_levels: Vec<f64>,
    pub level_weights: Vec<f64>,
    pub ladder_price_drift: f64,
    pub pre_drop_min: f64,
    pub price_floor: f64,
    pub max_concurrent: usize,
    pub max_fills_per_market: usize,
    pub stop_loss_pct: f64,
    pub profit_target: f64,
    pub recovery_pct: f64,
    pub max_hold_secs: f64,
    pub min_hold_secs: f64,

    // Timing
    pub fill_check_interval_ms: u64,
    pub monitor_interval_ms: u64,
    pub discovery_interval_secs: u64,

    // Credentials (not printed in Debug)
    pub private_key: String,
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,

    // Telegram
    pub tg_bot_token: String,
    pub tg_chat_id: String,

    // Mode
    pub dry_run: bool,
    pub use_websocket: bool,
    pub initial_bankroll: f64,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            position_pct: env_f64("POSITION_PCT", 0.25),
            ladder_levels: vec![-0.08, -0.20],
            level_weights: vec![0.50, 0.50],
            ladder_price_drift: env_f64("LADDER_DRIFT", 0.05),
            pre_drop_min: env_f64("PRE_DROP_MIN", 0.70),
            price_floor: env_f64("PRICE_FLOOR", 0.40),
            max_concurrent: env_usize("MAX_CONCURRENT", 2),
            max_fills_per_market: env_usize("MAX_FILLS", 2),
            stop_loss_pct: env_f64("STOP_LOSS_PCT", 0.20),
            profit_target: env_f64("PROFIT_TARGET", 0.05),
            recovery_pct: env_f64("RECOVERY_PCT", 0.95),
            max_hold_secs: env_f64("MAX_HOLD_SECS", 300.0),
            min_hold_secs: env_f64("MIN_HOLD_SECS", 0.0),

            fill_check_interval_ms: env_u64("FILL_CHECK_MS", 5000),
            monitor_interval_ms: env_u64("MONITOR_MS", 200),
            discovery_interval_secs: env_u64("DISCOVERY_SECS", 60),

            private_key: env::var("POLYMARKET_PRIVATE_KEY").unwrap_or_default(),
            api_key: env::var("POLYMARKET_API_KEY").unwrap_or_default(),
            api_secret: env::var("POLYMARKET_API_SECRET").unwrap_or_default(),
            api_passphrase: env::var("POLYMARKET_API_PASSPHRASE").unwrap_or_default(),

            tg_bot_token: env::var("TG_BOT_TOKEN").unwrap_or_default(),
            tg_chat_id: env::var("TG_CHAT_ID").unwrap_or_default(),

            dry_run: env::var("DRY_RUN").unwrap_or_default() == "true",
            use_websocket: env::var("USE_WEBSOCKET").unwrap_or("true".into()) == "true",
            initial_bankroll: env_f64("INITIAL_BANKROLL", 25.0),
        }
    }
}

fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}
