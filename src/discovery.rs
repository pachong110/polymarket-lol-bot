/// Market discovery — finds live LoL esports markets on Polymarket.
///
/// Scrapes the Polymarket esports page for event slugs, fetches event details
/// from the Gamma API, extracts individual game markets with token IDs, and
/// filters out resolved markets via midpoint checks.
use regex::Regex;
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashSet;
use std::time::Duration;

use crate::config::Config;
use crate::types::Market;

// ─── API Response Types ──────────────────────────────────────────────────────

#[derive(Deserialize)]
struct GammaEvent {
    slug: Option<String>,
    title: Option<String>,
    markets: Option<Vec<GammaMarket>>,
}

#[derive(Deserialize)]
struct GammaMarket {
    question: Option<String>,
    #[serde(rename = "clobTokenIds")]
    clob_token_ids: Option<serde_json::Value>,
    #[serde(rename = "conditionId")]
    condition_id: Option<String>,
}

#[derive(Deserialize)]
struct MidpointResp {
    mid: Option<String>,
}

// ─── Constants ───────────────────────────────────────────────────────────────

const GAMMA_BASE: &str = "https://gamma-api.polymarket.com";
const CLOB_BASE: &str = "https://clob.polymarket.com";
const ESPORTS_PAGE: &str = "https://polymarket.com/esports/live";
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36";

// ─── Public API ──────────────────────────────────────────────────────────────

/// Fetch the current midpoint price for a token from the CLOB API.
pub async fn get_midpoint(client: &Client, token_id: &str) -> Option<f64> {
    let url = format!("{}/midpoint?token_id={}", CLOB_BASE, token_id);
    let resp = client
        .get(&url)
        .header("User-Agent", USER_AGENT)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .ok()?;

    if resp.status() != 200 {
        return None;
    }

    let data: MidpointResp = resp.json().await.ok()?;
    data.mid.and_then(|s| s.parse::<f64>().ok())
}

/// Discover all live LoL markets on Polymarket.
///
/// Steps:
/// 1. Fetch the esports/live page HTML
/// 2. Extract event slugs via regex patterns
/// 3. Filter to LoL-only slugs
/// 4. Fetch each event from Gamma API
/// 5. Extract individual game markets (token pairs)
/// 6. Filter out resolved markets (price near 0 or 1)
pub async fn discover(config: &Config, client: &Client) -> Vec<Market> {
    tracing::info!("[Discovery] Scanning for live esports markets...");

    // Step 1: Fetch esports page
    let html = match fetch_esports_page(client).await {
        Some(h) => h,
        None => return Vec::new(),
    };

    // Step 2: Extract all slugs from the page
    let slugs = extract_slugs(&html);

    // Step 3: Filter to LoL only
    let filtered: Vec<String> = slugs
        .into_iter()
        .filter(|s| classify(s) == "lol")
        .collect();

    tracing::info!("[Discovery] Found {} potential LoL matches", filtered.len());

    if filtered.is_empty() {
        return Vec::new();
    }

    // Step 4-6: Fetch events and extract live markets
    let mut live_markets = Vec::new();

    for slug in &filtered {
        let event = match fetch_event(client, slug).await {
            Some(e) => e,
            None => continue,
        };

        let markets = extract_markets(&event);

        for mkt in markets {
            // Check if market is resolved
            if is_resolved(client, &mkt.token_a, &mkt.token_b).await {
                tracing::debug!("[Discovery] Skipping resolved: {}_g{}", slug, mkt.game_number);
                continue;
            }

            tracing::info!(
                "[Discovery] LIVE: {} G{} | {} vs {}",
                slug,
                mkt.game_number,
                mkt.team_a,
                mkt.team_b
            );
            live_markets.push(mkt);
        }

        // Rate limit between event fetches
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    tracing::info!("[Discovery] Total live markets: {}", live_markets.len());
    live_markets
}

// ─── Internal Helpers ────────────────────────────────────────────────────────

/// Classify a slug by game type.
fn classify(slug: &str) -> &str {
    if slug.starts_with("lol-") {
        "lol"
    } else if slug.starts_with("dota2-") || slug.starts_with("dota-") {
        "dota2"
    } else if slug.starts_with("hok-") || slug.starts_with("honor-of-kings-") {
        "hok"
    } else if slug.starts_with("mlbb-") || slug.starts_with("mobile-legends-") {
        "mlbb"
    } else {
        "unknown"
    }
}

/// Fetch the Polymarket esports live page HTML.
async fn fetch_esports_page(client: &Client) -> Option<String> {
    match client
        .get(ESPORTS_PAGE)
        .header("User-Agent", USER_AGENT)
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(resp) => match resp.text().await {
            Ok(text) => Some(text),
            Err(e) => {
                tracing::warn!("[Discovery] Failed to read page body: {}", e);
                None
            }
        },
        Err(e) => {
            tracing::warn!("[Discovery] Page fetch failed: {}", e);
            None
        }
    }
}

/// Extract all event slugs from the HTML page using multiple regex patterns.
fn extract_slugs(html: &str) -> HashSet<String> {
    let mut slugs = HashSet::new();

    // Pattern 1: /event/<slug>
    let event_re = Regex::new(r"/event/([a-zA-Z0-9_-]+)").unwrap();
    for cap in event_re.captures_iter(html) {
        slugs.insert(cap[1].to_string());
    }

    // Pattern 2: /esports/<game>/<region>/<slug>
    let esports_re = Regex::new(
        r"/esports/[^/]+/[^/]+/(lol-[a-zA-Z0-9_-]+|dota2-[a-zA-Z0-9_-]+|hok-[a-zA-Z0-9_-]+|mlbb-[a-zA-Z0-9_-]+)"
    ).unwrap();
    for cap in esports_re.captures_iter(html) {
        slugs.insert(cap[1].to_string());
    }

    // Pattern 3: /sports/<game>/<slug>
    let sports_re = Regex::new(
        r"/sports/[^/]+/(lol-[a-zA-Z0-9_-]+|dota2-[a-zA-Z0-9_-]+)"
    ).unwrap();
    for cap in sports_re.captures_iter(html) {
        slugs.insert(cap[1].to_string());
    }

    slugs
}

/// Fetch event details from the Gamma API.
async fn fetch_event(client: &Client, slug: &str) -> Option<GammaEvent> {
    let url = format!("{}/events?slug={}", GAMMA_BASE, slug);
    let resp = client
        .get(&url)
        .header("User-Agent", USER_AGENT)
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .ok()?;

    if resp.status() != 200 {
        tracing::debug!("[Discovery] Gamma API returned {} for slug={}", resp.status(), slug);
        return None;
    }

    let events: Vec<GammaEvent> = resp.json().await.ok()?;
    events.into_iter().next()
}

/// Extract individual game markets from a Gamma event.
fn extract_markets(event: &GammaEvent) -> Vec<Market> {
    let slug = event.slug.as_deref().unwrap_or("");
    let title = event.title.as_deref().unwrap_or("");

    // Parse team names from title (e.g., "LoL: TES vs AL (Bo3)")
    let title_clean = title
        .replace("LoL: ", "")
        .replace("DOTA 2: ", "")
        .replace("HoK: ", "")
        .replace("MLBB: ", "");
    let parts: Vec<&str> = title_clean.split(" vs ").collect();

    let team_a = if parts.len() == 2 {
        parts[0].split(" (").next().unwrap_or("Team A").trim().to_string()
    } else {
        "Team A".to_string()
    };
    let team_b = if parts.len() == 2 {
        parts[1].split(" (").next().unwrap_or("Team B").trim().to_string()
    } else {
        "Team B".to_string()
    };

    let game_re = Regex::new(r"game\s*(\d+)").unwrap();
    let mut markets = Vec::new();

    if let Some(mkts) = &event.markets {
        for mkt in mkts {
            let question = mkt.question.as_deref().unwrap_or("").to_lowercase();

            // Only interested in "winner of game X" or "match winner" markets
            if !question.contains("winner")
                || (!question.contains("game") && !question.contains("match"))
            {
                continue;
            }

            // Extract game number (default to 1 for "match winner")
            let game_number = game_re
                .captures(&question)
                .and_then(|c| c.get(1))
                .and_then(|m| m.as_str().parse::<u32>().ok())
                .unwrap_or(1);

            // Parse token IDs — can be JSON array or string containing JSON
            let tokens: Vec<String> = match &mkt.clob_token_ids {
                Some(serde_json::Value::Array(arr)) => {
                    arr.iter().filter_map(|v| v.as_str().map(String::from)).collect()
                }
                Some(serde_json::Value::String(s)) => {
                    serde_json::from_str::<Vec<String>>(s).unwrap_or_default()
                }
                _ => continue,
            };

            if tokens.len() != 2 {
                continue;
            }

            let market_key = format!("{}_g{}", slug, game_number);

            markets.push(Market {
                slug: slug.to_string(),
                market_key,
                title: title.to_string(),
                token_a: tokens[0].clone(),
                token_b: tokens[1].clone(),
                team_a: team_a.clone(),
                team_b: team_b.clone(),
                game_number,
                condition_id: mkt.condition_id.clone(),
            });
        }
    }

    markets
}

/// Check if a market is resolved (one side near 0 or 1).
async fn is_resolved(client: &Client, token_a: &str, token_b: &str) -> bool {
    let ma = get_midpoint(client, token_a).await;
    let mb = get_midpoint(client, token_b).await;

    match (ma, mb) {
        (Some(a), Some(b)) => {
            a < 0.005 || a > 0.995 || b < 0.005 || b > 0.995
        }
        _ => {
            // If we can't fetch prices, assume not resolved (will retry later)
            false
        }
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify() {
        assert_eq!(classify("lol-tes-al-2026-05-01"), "lol");
        assert_eq!(classify("dota2-team-spirit-og-2026"), "dota2");
        assert_eq!(classify("hok-edg-jdg-2026"), "hok");
        assert_eq!(classify("mlbb-onic-rsg-2026"), "mlbb");
        assert_eq!(classify("csgo-navi-faze"), "unknown");
    }

    #[test]
    fn test_extract_slugs() {
        let html = r#"
            <a href="/event/lol-tes-al-2026-05-01">TES vs AL</a>
            <a href="/esports/lol/lck/lol-t1-geng-2026-05-02">T1 vs GenG</a>
            <a href="/sports/lol/lol-drx-kt-2026">DRX vs KT</a>
        "#;
        let slugs = extract_slugs(html);
        assert!(slugs.contains("lol-tes-al-2026-05-01"));
        assert!(slugs.contains("lol-t1-geng-2026-05-02"));
        assert!(slugs.contains("lol-drx-kt-2026"));
    }

    #[test]
    fn test_extract_markets_basic() {
        let event = GammaEvent {
            slug: Some("lol-tes-al-2026-05-01".to_string()),
            title: Some("LoL: TES vs AL (Bo3)".to_string()),
            markets: Some(vec![
                GammaMarket {
                    question: Some("Winner of Game 1?".to_string()),
                    clob_token_ids: Some(serde_json::json!(["token_a_123", "token_b_456"])),
                    condition_id: None,
                },
                GammaMarket {
                    question: Some("Winner of Game 2?".to_string()),
                    clob_token_ids: Some(serde_json::json!(["token_a_789", "token_b_012"])),
                    condition_id: None,
                },
                GammaMarket {
                    question: Some("Total kills over/under?".to_string()),
                    clob_token_ids: Some(serde_json::json!(["token_x", "token_y"])),
                    condition_id: None,
                },
            ]),
        };

        let markets = extract_markets(&event);
        assert_eq!(markets.len(), 2);
        assert_eq!(markets[0].game_number, 1);
        assert_eq!(markets[0].team_a, "TES");
        assert_eq!(markets[0].team_b, "AL");
        assert_eq!(markets[0].market_key, "lol-tes-al-2026-05-01_g1");
        assert_eq!(markets[1].game_number, 2);
        assert_eq!(markets[1].market_key, "lol-tes-al-2026-05-01_g2");
    }
}
