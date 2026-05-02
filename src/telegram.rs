/// Telegram Notifier — sends formatted trade notifications via Telegram Bot API.
///
/// All sends are non-blocking (spawned as background tasks) except shutdown,
/// which blocks to ensure delivery. Messages use HTML parse mode with
/// rich formatting for trade opens, closes, and status updates.
use reqwest::Client;
use std::sync::Arc;
use std::time::Duration;

use crate::config::Config;

// ─── TelegramNotifier ────────────────────────────────────────────────────────

/// Async Telegram notification sender for the V3 LoL trading bot.
#[derive(Clone)]
pub struct TelegramNotifier {
    client: Arc<Client>,
    bot_token: String,
    chat_id: String,
    dry_run: bool,
}

impl TelegramNotifier {
    /// Create a new TelegramNotifier from bot config.
    pub fn new(config: &Config) -> Self {
        Self {
            client: Arc::new(
                Client::builder()
                    .timeout(Duration::from_secs(10))
                    .build()
                    .unwrap_or_default(),
            ),
            bot_token: config.tg_bot_token.clone(),
            chat_id: config.tg_chat_id.clone(),
            dry_run: config.dry_run,
        }
    }

    /// Check if Telegram is configured (both token and chat_id present).
    pub fn is_configured(&self) -> bool {
        !self.bot_token.is_empty() && !self.chat_id.is_empty()
    }

    // ─── Core Send Methods ───────────────────────────────────────────────────

    /// Send a message (blocking — awaits delivery). Returns true on success.
    async fn send(&self, text: &str) -> bool {
        if !self.is_configured() {
            tracing::debug!("[TG] Not configured, skipping message");
            return false;
        }

        let url = format!(
            "https://api.telegram.org/bot{}/sendMessage",
            self.bot_token
        );

        match self
            .client
            .post(&url)
            .json(&serde_json::json!({
                "chat_id": self.chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": true,
            }))
            .send()
            .await
        {
            Ok(resp) => {
                if resp.status().is_success() {
                    true
                } else {
                    tracing::warn!(
                        "[TG] API returned status {}: {}",
                        resp.status(),
                        resp.text().await.unwrap_or_default()
                    );
                    false
                }
            }
            Err(e) => {
                tracing::warn!("[TG] Send error: {}", e);
                false
            }
        }
    }

    /// Send a message in the background (non-blocking, fire-and-forget).
    fn send_bg(&self, text: String) {
        let notifier = self.clone();
        tokio::spawn(async move {
            notifier.send(&text).await;
        });
    }

    // ─── Notification Methods ────────────────────────────────────────────────

    /// Notify bot startup.
    pub fn notify_startup(
        &self,
        bankroll: f64,
        open_positions: usize,
        total_trades: u32,
    ) {
        let now = now_utc_str();
        let mode = if self.dry_run { "🧪 DRY_RUN" } else { "🔴 LIVE" };

        let text = format!(
            "🚀 <b>V3 Rust Bot STARTED</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             • <b>Mode:</b> {mode}\n\
             • <b>Bankroll:</b> ${bankroll:.2}\n\
             • <b>Open positions:</b> {open_positions}\n\
             • <b>Total trades:</b> {total_trades}\n\
             • <b>Strategy:</b> Limit Ladder (4 levels)\n\
             • <b>Feed:</b> WebSocket\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }

    /// Notify bot shutdown (blocking — ensures delivery before exit).
    pub async fn notify_shutdown(
        &self,
        total_trades: u32,
        total_pnl: f64,
        bankroll: f64,
    ) {
        let now = now_utc_str();

        let text = format!(
            "⛔ <b>V3 Rust Bot STOPPED</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Total trades:</b> {total_trades}\n\
             📈 <b>P&amp;L:</b> ${total_pnl:+.2}\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             🕐 {now}"
        );
        self.send(&text).await;
    }

    /// Notify a new position opened (limit order filled).
    pub fn notify_open(
        &self,
        market_key: &str,
        fav_team: &str,
        levels_str: &str,
        fill_details: &[String],
        avg_entry: f64,
        pre_drop: f64,
        drop_pct: f64,
        size_usd: f64,
        stop_price: f64,
        stop_loss_pct: f64,
        bankroll: f64,
        fill_count: usize,
        max_fills: usize,
        open_count: usize,
    ) {
        let now = now_utc_str();
        let sweep = if levels_str.contains('+') { "SWEEP " } else { "" };
        let fill_lines: String = fill_details
            .iter()
            .map(|d| format!("  ⚡ {d}"))
            .collect::<Vec<_>>()
            .join("\n");

        let text = format!(
            "🟢 <b>{sweep}OPEN — V3 — LIMIT</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Market:</b> <code>{market_key}</code>\n\
             👥 <b>Side:</b> {fav_team}\n\
             🎯 <b>Filled:</b> {levels_str}\n\
             {fill_lines}\n\
             💰 <b>Avg entry:</b> {avg_entry:.4}\n\
             📉 <b>Pre-drop:</b> {pre_drop:.4}\n\
             🔻 <b>Drop:</b> {drop_pct:+.1}%\n\
             💵 <b>Size:</b> ${size_usd:.2}\n\
             🛑 <b>Stop:</b> {stop_price:.4} (-{stop_pct:.0}%)\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             #️⃣ <b>Fills:</b> {fill_count}/{max_fills}\n\
             📂 <b>Open positions:</b> {open_count}\n\
             🕐 {now}",
            stop_pct = stop_loss_pct * 100.0,
        );
        self.send_bg(text);
    }

    /// Notify a position closed (profit target, stop loss, recovery, or max hold).
    pub fn notify_close(
        &self,
        market_key: &str,
        fav_team: &str,
        reason: &str,
        entry_price: f64,
        exit_price: f64,
        pnl_pct: f64,
        pnl_usd: f64,
        hold_time_secs: f64,
        bankroll: f64,
        total_trades: u32,
        wins: u32,
        total_pnl: f64,
    ) {
        let now = now_utc_str();

        let (emoji, outcome) = if pnl_pct >= 0.0 {
            ("🟢", "WIN")
        } else {
            ("🔴", "LOSS")
        };

        let reason_str = match reason {
            "profit_target" => "🎯 Profit Target",
            "recovery" => "📈 Recovery",
            "max_hold" => "⏰ Max Hold",
            "stop" => "🛑 Stop Loss",
            "manual" => "🔧 Manual Close",
            "resolved" => "✅ Market Resolved",
            other => other,
        };

        let losses = total_trades.saturating_sub(wins);
        let wr = if total_trades > 0 {
            wins as f64 / total_trades as f64 * 100.0
        } else {
            0.0
        };

        let text = format!(
            "{emoji} <b>CLOSE — V3 — {outcome}</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Market:</b> <code>{market_key}</code>\n\
             👥 <b>Side:</b> {fav_team}\n\
             💰 <b>Entry:</b> {entry_price:.4}\n\
             💰 <b>Exit:</b> {exit_price:.4}\n\
             📊 <b>P&amp;L:</b> {pnl_pct:+.1}% (${pnl_usd:+.2})\n\
             ⏱️ <b>Hold:</b> {hold_time_secs:.0}s\n\
             📋 <b>Reason:</b> {reason_str}\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             📈 <b>Total P&amp;L:</b> ${total_pnl:+.2}\n\
             🏆 <b>Record:</b> {wins}W/{losses}L ({wr:.0}%)\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }

    /// Notify discovery results (periodic scan summary).
    pub fn notify_discovery(&self, new_markets: usize, total_tracked: usize) {
        if new_markets == 0 {
            return; // Don't spam on no-change scans
        }

        let now = now_utc_str();
        let text = format!(
            "🔍 <b>Discovery Scan</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🆕 <b>New markets:</b> {new_markets}\n\
             📊 <b>Total tracked:</b> {total_tracked}\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }

    /// Notify an error or warning condition.
    pub fn notify_error(&self, context: &str, error: &str) {
        let now = now_utc_str();
        let text = format!(
            "⚠️ <b>V3 Bot Alert</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📋 <b>Context:</b> {context}\n\
             ❌ <b>Error:</b> {error}\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }

    /// Send a custom status/heartbeat message.
    pub fn notify_status(
        &self,
        bankroll: f64,
        open_positions: usize,
        total_pnl: f64,
        total_trades: u32,
        wins: u32,
        tracked_markets: usize,
    ) {
        let now = now_utc_str();
        let losses = total_trades.saturating_sub(wins);
        let wr = if total_trades > 0 {
            wins as f64 / total_trades as f64 * 100.0
        } else {
            0.0
        };

        let text = format!(
            "📊 <b>V3 Bot Status</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             🏦 <b>Bankroll:</b> ${bankroll:.2}\n\
             📈 <b>Total P&amp;L:</b> ${total_pnl:+.2}\n\
             📂 <b>Open positions:</b> {open_positions}\n\
             🏆 <b>Record:</b> {wins}W/{losses}L ({wr:.0}%)\n\
             🔍 <b>Tracked markets:</b> {tracked_markets}\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }

    /// Notify a ladder order placement.
    pub fn notify_ladder_placed(
        &self,
        market_key: &str,
        fav_team: &str,
        num_levels: usize,
        total_size_usd: f64,
        price_range: &str,
    ) {
        let now = now_utc_str();
        let text = format!(
            "📋 <b>LADDER PLACED</b>\n\
             ━━━━━━━━━━━━━━━━━━\n\
             📊 <b>Market:</b> <code>{market_key}</code>\n\
             👥 <b>Side:</b> {fav_team}\n\
             🎯 <b>Levels:</b> {num_levels}\n\
             💵 <b>Total size:</b> ${total_size_usd:.2}\n\
             📉 <b>Price range:</b> {price_range}\n\
             🕐 {now}"
        );
        self.send_bg(text);
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Get current UTC time as a formatted string.
fn now_utc_str() -> String {
    let now = chrono::Utc::now();
    now.format("%H:%M:%S UTC").to_string()
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_notifier() -> TelegramNotifier {
        // Create a notifier with empty credentials (won't actually send)
        let mut config = Config::from_env();
        config.tg_bot_token = String::new();
        config.tg_chat_id = String::new();
        config.dry_run = true;
        TelegramNotifier::new(&config)
    }

    #[test]
    fn test_not_configured() {
        let notifier = make_test_notifier();
        assert!(!notifier.is_configured());
    }

    #[test]
    fn test_configured() {
        let mut config = Config::from_env();
        config.tg_bot_token = "123456:ABC-DEF".to_string();
        config.tg_chat_id = "-100123456789".to_string();
        let notifier = TelegramNotifier::new(&config);
        assert!(notifier.is_configured());
    }

    #[test]
    fn test_now_utc_str_format() {
        let s = now_utc_str();
        // Should end with " UTC" and have HH:MM:SS format
        assert!(s.ends_with(" UTC"));
        assert!(s.len() >= 12); // "HH:MM:SS UTC"
    }

    #[test]
    fn test_clone() {
        let notifier = make_test_notifier();
        let cloned = notifier.clone();
        assert_eq!(cloned.bot_token, notifier.bot_token);
        assert_eq!(cloned.chat_id, notifier.chat_id);
        assert_eq!(cloned.dry_run, notifier.dry_run);
    }

    #[tokio::test]
    async fn test_send_unconfigured_returns_false() {
        let notifier = make_test_notifier();
        let result = notifier.send("test message").await;
        assert!(!result);
    }

    #[tokio::test]
    async fn test_notify_startup_no_panic() {
        // Just verify it doesn't panic with unconfigured notifier
        let notifier = make_test_notifier();
        notifier.notify_startup(25.0, 0, 0);
    }

    #[tokio::test]
    async fn test_notify_close_no_panic() {
        let notifier = make_test_notifier();
        notifier.notify_close(
            "lol-tes-al-2026-05-01_g1",
            "TES",
            "profit_target",
            0.65,
            0.72,
            10.8,
            2.50,
            45.0,
            27.50,
            1,
            1,
            2.50,
        );
    }

    #[tokio::test]
    async fn test_notify_open_no_panic() {
        let notifier = make_test_notifier();
        notifier.notify_open(
            "lol-tes-al-2026-05-01_g1",
            "TES",
            "L1+L2",
            &["L1: 0.62 x $3.75".to_string(), "L2: 0.58 x $6.25".to_string()],
            0.60,
            0.72,
            -16.7,
            10.0,
            0.48,
            0.20,
            15.0,
            1,
            2,
            1,
        );
    }

    #[tokio::test]
    async fn test_notify_error_no_panic() {
        let notifier = make_test_notifier();
        notifier.notify_error("WebSocket", "Connection refused");
    }

    #[test]
    fn test_notify_discovery_skips_zero() {
        // Should not panic and should skip sending when new_markets == 0
        let notifier = make_test_notifier();
        notifier.notify_discovery(0, 5);
    }

    #[tokio::test]
    async fn test_notify_status_no_panic() {
        let notifier = make_test_notifier();
        notifier.notify_status(25.0, 2, 3.50, 5, 3, 8);
    }
}
