/// LiveClient — Polymarket CLOB V2 order signing & API client.
///
/// Full order lifecycle:
///   1. Derive API key (CLOB auth via EIP-712 signature) — or set pre-derived creds
///   2. Place limit BUY / SELL orders (EIP-712 signed, HMAC-authenticated)
///   3. Cancel individual orders or cancel-all
///   4. Query open orders
///
/// Compatible with Polymarket CTF Exchange V2 on Polygon (chainId = 137).
/// Signature type 0 (EOA).

use hmac::{Hmac, Mac};
use k256::ecdsa::{RecoveryId, SigningKey, VerifyingKey};
use k256::elliptic_curve::sec1::ToEncodedPoint as _;
use rand::Rng;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sha3::{Digest, Keccak256};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

// ─── Constants ──────────────────────────────────────────────────────────────

/// CTF Exchange V2 (non-neg-risk) — Polygon mainnet
const EXCHANGE_ADDRESS: &str = "0xE111180000d2663C0091e4f400237545B87B996B";
/// Neg-risk CTF Exchange V2 — Polygon mainnet
const NEG_RISK_EXCHANGE_ADDRESS: &str = "0xe2222d279d744050d28e00520010520000310F59";
/// Polygon chain ID
const CHAIN_ID: u64 = 137;
/// Signature type for EOA wallets
const SIGNATURE_TYPE_EOA: u8 = 0;
/// USDC decimals (6)
const DECIMALS: f64 = 1_000_000.0;
/// Minimum order size in shares
const MIN_ORDER_SHARES: f64 = 5.0;
/// Tick size
const TICK_SIZE: f64 = 0.01;

// ─── Public Data Types ──────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenOrder {
    pub id: String,
    #[serde(default)]
    pub market: Option<String>,
    #[serde(default)]
    pub asset_id: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub original_size: String,
    #[serde(default)]
    pub size_matched: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub created_at: serde_json::Value,  // Can be string or integer
    #[serde(default)]
    pub order_id: String,
}

// ─── Internal Data Types ────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiCredentials {
    #[serde(rename = "apiKey")]
    api_key: String,
    secret: String,
    passphrase: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DeriveApiKeyResponse {
    #[serde(rename = "apiKey")]
    api_key: String,
    secret: String,
    passphrase: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderResponse {
    #[serde(default, rename = "orderID")]
    order_id: String,
    #[serde(default)]
    success: bool,
    #[serde(default, rename = "errorMsg")]
    error_msg: String,
    #[serde(default)]
    status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CancelAllResponse {
    #[serde(default)]
    canceled: Option<Vec<String>>,
    #[serde(default, rename = "not_canceled")]
    not_canceled: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy)]
pub enum Side {
    Buy,
    Sell,
}

// ─── EIP-712 Type Hashes ────────────────────────────────────────────────────

/// keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)")
fn eip712_domain_type_hash() -> [u8; 32] {
    keccak256_str("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)")
}

/// keccak256("Order(uint256 salt,address maker,address signer,uint256 tokenId,
///   uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,
///   uint256 timestamp,bytes32 metadata,bytes32 builder)")
fn order_type_hash() -> [u8; 32] {
    keccak256_str(
        "Order(uint256 salt,address maker,address signer,uint256 tokenId,\
         uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,\
         uint256 timestamp,bytes32 metadata,bytes32 builder)",
    )
}

// ─── LiveClient ─────────────────────────────────────────────────────────────

pub struct LiveClient {
    signing_key: SigningKey,
    wallet_address: String,
    clob_host: String,
    http: Client,
    credentials: Option<ApiCredentials>,
}

impl LiveClient {
    // ── Construction ─────────────────────────────────────────────────────

    /// Create from a hex private key (with or without `0x` prefix) and CLOB host URL.
    pub fn new(private_key: &str, clob_host: &str) -> Self {
        let key_hex = private_key.strip_prefix("0x").unwrap_or(private_key);
        let key_bytes = hex::decode(key_hex).expect("Invalid private key hex");
        let signing_key =
            SigningKey::from_bytes(key_bytes.as_slice().into()).expect("Invalid private key");

        // Derive wallet address from public key
        let verifying_key = VerifyingKey::from(&signing_key);
        let public_key_point = verifying_key.to_encoded_point(false);
        let public_key_bytes = &public_key_point.as_bytes()[1..]; // skip 0x04 prefix
        let address_hash = keccak256_bytes(public_key_bytes);
        let wallet_address =
            eip55_checksum(&format!("0x{}", hex::encode(&address_hash[12..32])));

        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("Failed to build HTTP client");

        tracing::info!(
            wallet = %wallet_address,
            host = %clob_host,
            "LiveClient initialised"
        );

        Self {
            signing_key,
            wallet_address,
            clob_host: clob_host.trim_end_matches('/').to_string(),
            http,
            credentials: None,
        }
    }

    // ── Credential Management ───────────────────────────────────────────

    /// Derive API credentials from the CLOB `/auth/derive-api-key` endpoint.
    /// Signs a ClobAuth EIP-712 message and exchanges it for HMAC credentials.
    pub async fn derive_api_key(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let timestamp = now_secs();
        let nonce = rand::thread_rng().gen_range(0u64..u64::MAX);

        let domain = build_clob_auth_domain_separator();
        let struct_hash =
            build_clob_auth_struct_hash(&self.wallet_address, timestamp, nonce);
        let digest = build_typed_data_hash(&domain, &struct_hash);
        let signature = self.sign_digest(&digest)?;

        let url = format!("{}/auth/derive-api-key", self.clob_host);

        let resp = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &signature)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_NONCE", nonce.to_string())
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;

        if !status.is_success() {
            return Err(format!("derive_api_key failed: HTTP {} — {}", status, body).into());
        }

        let creds: DeriveApiKeyResponse = serde_json::from_str(&body).map_err(|e| {
            format!("Failed to parse derive-api-key response: {} — body: {}", e, body)
        })?;

        tracing::info!(api_key = %creds.api_key, "API key derived successfully");

        self.credentials = Some(ApiCredentials {
            api_key: creds.api_key,
            secret: creds.secret,
            passphrase: creds.passphrase,
        });

        Ok(())
    }

    /// Set pre-derived API credentials (skip `derive_api_key`).
    pub fn set_credentials(&mut self, api_key: &str, api_secret: &str, api_passphrase: &str) {
        self.credentials = Some(ApiCredentials {
            api_key: api_key.to_string(),
            secret: api_secret.to_string(),
            passphrase: api_passphrase.to_string(),
        });
        tracing::info!(api_key = %api_key, "API credentials set from env");
    }

    /// Whether credentials are available.
    pub fn has_credentials(&self) -> bool {
        self.credentials.is_some()
    }

    /// Wallet address (EIP-55 checksummed).
    pub fn wallet_address(&self) -> &str {
        &self.wallet_address
    }

    // ── Order Placement ─────────────────────────────────────────────────

    /// Place a limit **BUY** order.
    ///
    /// * `token_id`    – condition token ID
    /// * `price`       – price per share (0.01 … 0.99)
    /// * `size_shares` – number of shares
    /// * `neg_risk`    – whether this is a neg-risk market
    ///
    /// Returns the order ID on success.
    pub async fn place_limit_buy(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
        neg_risk: bool,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.place_order(token_id, price, size_shares, Side::Buy, neg_risk, "GTC")
            .await
    }

    /// Place a limit **SELL** order.  Same parameters as `place_limit_buy`.
    pub async fn place_limit_sell(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
        neg_risk: bool,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.place_order(token_id, price, size_shares, Side::Sell, neg_risk, "GTC")
            .await
    }

    // ── Order Cancellation ──────────────────────────────────────────────

    /// Cancel a single order by ID.  Returns `true` if the API accepted the cancel.
    pub async fn cancel_order(
        &self,
        order_id: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        let body = serde_json::json!({ "orderID": order_id });
        let body_str = serde_json::to_string(&body)?;
        let timestamp = now_secs();
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "DELETE", "/order", &body_str)?;

        let url = format!("{}/order", self.clob_host);

        let resp = self
            .http
            .delete(&url)
            .header("Content-Type", "application/json")
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .body(body_str)
            .send()
            .await?;

        let status = resp.status();
        let resp_body = resp.text().await?;

        if status.is_success() {
            tracing::info!(order_id = %order_id, "Order cancelled");
            Ok(true)
        } else {
            tracing::warn!(
                order_id = %order_id,
                status = %status,
                body = %resp_body,
                "Cancel order failed"
            );
            Ok(false)
        }
    }

    /// Cancel **all** open orders.  Returns the number of orders cancelled.
    pub async fn cancel_all(&self) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        let body_str = "{}";
        let timestamp = now_secs();
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "DELETE", "/cancel-all", body_str)?;

        let url = format!("{}/cancel-all", self.clob_host);

        let resp = self
            .http
            .delete(&url)
            .header("Content-Type", "application/json")
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .body(body_str.to_string())
            .send()
            .await?;

        let status = resp.status();
        let resp_body = resp.text().await?;

        if status.is_success() {
            let parsed: CancelAllResponse =
                serde_json::from_str(&resp_body).unwrap_or(CancelAllResponse {
                    canceled: Some(vec![]),
                    not_canceled: None,
                });
            let count = parsed.canceled.map(|v| v.len()).unwrap_or(0);
            tracing::info!(cancelled = count, "All orders cancelled");
            Ok(count)
        } else {
            tracing::warn!(status = %status, body = %resp_body, "Cancel all failed");
            Err(format!("cancel_all failed: HTTP {} — {}", status, resp_body).into())
        }
    }

    // ── Query ───────────────────────────────────────────────────────────

    /// Fetch all open orders for this wallet (paginated).
    /// Uses cursor "MA==" (base64 of "0") as starting point.
    /// Loops until next_cursor == "LTE=" (base64 of "-1" = end).
    /// Query the CLOB for the wallet's available USDC (collateral) balance.
    /// Returns balance in dollars (e.g. 37.26).
    pub async fn get_balance(
        &self,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        let timestamp = now_secs();
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "GET", "/balance-allowance", "")?;

        let url = format!(
            "{}/balance-allowance?asset_type=COLLATERAL",
            self.clob_host
        );

        let resp = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;

        if !status.is_success() {
            return Err(
                format!("get_balance failed: HTTP {} — {}", status, body).into(),
            );
        }

        // Response: {"balance":"37263586","allowances":{...}}
        let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| {
            format!("Failed to parse balance: {} — body: {}", e, body)
        })?;

        let balance_raw: f64 = parsed
            .get("balance")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0);

        // Balance is in 6-decimal units (USDC)
        Ok(balance_raw / 1_000_000.0)
    }

    pub async fn get_open_orders(
        &self,
    ) -> Result<Vec<OpenOrder>, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;
        let mut all_orders: Vec<OpenOrder> = Vec::new();
        let mut next_cursor = "MA==".to_string(); // base64("0") = start
        let end_cursor = "LTE="; // base64("-1") = end

        loop {
            let timestamp = now_secs();
            // HMAC signs ONLY the path, NOT query params
            let hmac_sig =
                self.build_hmac_signature(creds, timestamp, "GET", "/data/orders", "")?;

            let url = format!(
                "{}/data/orders?next_cursor={}",
                self.clob_host, next_cursor
            );

            let resp = self
                .http
                .get(&url)
                .header("POLY_ADDRESS", &self.wallet_address)
                .header("POLY_SIGNATURE", &hmac_sig)
                .header("POLY_TIMESTAMP", timestamp.to_string())
                .header("POLY_API_KEY", &creds.api_key)
                .header("POLY_PASSPHRASE", &creds.passphrase)
                .send()
                .await?;

            let status = resp.status();
            let body = resp.text().await?;

            if !status.is_success() {
                return Err(
                    format!("get_open_orders failed: HTTP {} — {}", status, body).into(),
                );
            }

            let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| {
                format!("Failed to parse open orders: {} — body: {}", e, body)
            })?;

            // Extract orders from "data" array
            if let Some(data) = parsed.get("data") {
                let page: Vec<OpenOrder> =
                    serde_json::from_value(data.clone()).unwrap_or_default();
                all_orders.extend(page);
            }

            // Check next_cursor for pagination
            match parsed.get("next_cursor").and_then(|v| v.as_str()) {
                Some(cursor) if cursor != end_cursor && !cursor.is_empty() => {
                    next_cursor = cursor.to_string();
                }
                _ => break, // End of pages or no cursor
            }
        }

        Ok(all_orders)
    }

    /// Query a single order by its ID. Returns status and size_matched.
    /// This is the RELIABLE way to detect fills — check if status == "MATCHED"
    /// or size_matched > "0".
    pub async fn get_order_by_id(
        &self,
        order_id: &str,
    ) -> Result<OpenOrder, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        // HMAC path includes the order ID
        let path = format!("/data/order/{}", order_id);
        let timestamp = now_secs();
        let hmac_sig = self.build_hmac_signature(creds, timestamp, "GET", &path, "")?;

        let url = format!("{}{}", self.clob_host, path);

        let resp = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;

        if !status.is_success() {
            return Err(
                format!("get_order_by_id failed: HTTP {} — {}", status, body).into(),
            );
        }

        let order: OpenOrder = serde_json::from_str(&body).map_err(|e| {
            format!("Failed to parse order: {} — body: {}", e, body)
        })?;

        Ok(order)
    }

    /// Query trade history (fills) for this wallet.
    /// Can filter by after_timestamp to get only recent fills.
    pub async fn get_trades(
        &self,
        after_timestamp: Option<u64>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        let timestamp = now_secs();
        // HMAC signs only the base path
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "GET", "/data/trades", "")?;

        let mut url = format!(
            "{}/data/trades?maker_address={}&next_cursor=MA==",
            self.clob_host, self.wallet_address
        );
        if let Some(after) = after_timestamp {
            url.push_str(&format!("&after={}", after));
        }

        let resp = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;

        if !status.is_success() {
            return Err(
                format!("get_trades failed: HTTP {} — {}", status, body).into(),
            );
        }

        let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| {
            format!("Failed to parse trades: {} — body: {}", e, body)
        })?;

        let trades: Vec<serde_json::Value> = if let Some(data) = parsed.get("data") {
            serde_json::from_value(data.clone()).unwrap_or_default()
        } else {
            Vec::new()
        };

        Ok(trades)
    }

    /// Query trades for a specific order ID and return the volume-weighted average fill price.
    /// This is the ONLY reliable way to get the actual execution price for FAK orders,
    /// because the order's `price` field just returns the limit price (e.g. 0.01).
    pub async fn get_trades_for_order(
        &self,
        order_id: &str,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        let timestamp = now_secs();
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "GET", "/data/trades", "")?;

        // Query trades filtered by maker_address, then filter client-side by order_id.
        // The API doesn't support direct order_id filtering, but recent trades are few.
        let url = format!(
            "{}/data/trades?maker_address={}&next_cursor=MA==",
            self.clob_host, self.wallet_address
        );

        let resp = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;

        if !status.is_success() {
            return Err(
                format!("get_trades_for_order failed: HTTP {} — {}", status, body).into(),
            );
        }

        let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| {
            format!("Failed to parse trades: {} — body: {}", e, body)
        })?;

        let trades = match parsed.get("data") {
            Some(data) => data.as_array().cloned().unwrap_or_default(),
            None => {
                // Some API versions return array directly
                match parsed.as_array() {
                    Some(arr) => arr.clone(),
                    None => Vec::new(),
                }
            }
        };

        // Filter trades matching our order_id (could be maker_order_id or taker_order_id)
        let mut total_value = 0.0_f64;
        let mut total_size = 0.0_f64;

        for trade in &trades {
            let maker_oid = trade.get("maker_order_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let taker_oid = trade.get("taker_order_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            if maker_oid == order_id || taker_oid == order_id {
                let price: f64 = trade.get("price")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let size: f64 = trade.get("size")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);

                if price > 0.0 && size > 0.0 {
                    total_value += price * size;
                    total_size += size;
                    tracing::info!(
                        "Trade match: order={} price={:.4} size={:.2}",
                        &order_id[..std::cmp::min(20, order_id.len())],
                        price, size
                    );
                }
            }
        }

        if total_size > 0.0 {
            let avg_price = total_value / total_size;
            tracing::info!(
                "VWAP fill price for order {}: {:.4} ({:.2} shares across {} trades checked)",
                &order_id[..std::cmp::min(20, order_id.len())],
                avg_price, total_size, trades.len()
            );
            Ok(avg_price)
        } else {
            tracing::warn!(
                "No matching trades found for order {} (checked {} trades)",
                &order_id[..std::cmp::min(20, order_id.len())],
                trades.len()
            );
            Err("No matching trades found".into())
        }
    }

    // ─── Internal: Core Order Placement ─────────────────────────────────

    /// Build, sign, and submit an order to the CLOB.
    pub async fn place_order(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
        side: Side,
        neg_risk: bool,
        order_type: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let creds = self.require_creds()?;

        // ── Validate ────────────────────────────────────────────────────
        if size_shares < MIN_ORDER_SHARES {
            return Err(format!(
                "Order size {:.2} shares below minimum of {} shares",
                size_shares, MIN_ORDER_SHARES
            )
            .into());
        }

        // Round price to tick size
        let price = (price / TICK_SIZE).round() * TICK_SIZE;
        if price <= 0.0 || price >= 1.0 {
            return Err(format!("Price {:.4} out of valid range (0, 1)", price).into());
        }

        // Round shares to 2 dp (Polymarket convention)
        let size_shares = (size_shares * 100.0).round() / 100.0;

        // ── Amounts in 6-decimal units ──────────────────────────────────
        let (maker_amount, taker_amount) = match side {
            Side::Buy => {
                // BUY: maker pays USDC, taker delivers shares
                let maker = (size_shares * price * DECIMALS).round() as u128;
                let taker = (size_shares * DECIMALS).round() as u128;
                (maker, taker)
            }
            Side::Sell => {
                // SELL: maker delivers shares, taker pays USDC
                let maker = (size_shares * DECIMALS).round() as u128;
                let taker = (size_shares * price * DECIMALS).round() as u128;
                (maker, taker)
            }
        };

        // ── V2 order parameters ─────────────────────────────────────────
        let salt: u64 = rand::thread_rng().gen_range(0u64..=(1u64 << 53) - 1);
        let order_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let metadata = [0u8; 32];
        let builder_bytes = [0u8; 32];

        let exchange_addr = if neg_risk {
            NEG_RISK_EXCHANGE_ADDRESS
        } else {
            EXCHANGE_ADDRESS
        };

        let side_num: u8 = match side {
            Side::Buy => 0,
            Side::Sell => 1,
        };

        // ── EIP-712 signing ─────────────────────────────────────────────
        let order_struct_hash = build_order_struct_hash(
            salt as u128,
            &self.wallet_address,
            &self.wallet_address,
            token_id,
            maker_amount,
            taker_amount,
            side_num,
            SIGNATURE_TYPE_EOA,
            order_timestamp,
            &metadata,
            &builder_bytes,
        );

        let domain_separator = build_exchange_domain_separator(exchange_addr);
        let digest = build_typed_data_hash(&domain_separator, &order_struct_hash);
        let signature = self.sign_digest(&digest)?;

        // ── Build JSON payload ──────────────────────────────────────────
        let order_payload = serde_json::json!({
            "salt": salt,
            "maker": self.wallet_address,
            "signer": self.wallet_address,
            "tokenId": token_id,
            "makerAmount": maker_amount.to_string(),
            "takerAmount": taker_amount.to_string(),
            "side": match side { Side::Buy => "BUY", Side::Sell => "SELL" },
            "expiration": "0",
            "signatureType": SIGNATURE_TYPE_EOA,
            "signature": signature,
            "timestamp": order_timestamp.to_string(),
            "metadata": "0x0000000000000000000000000000000000000000000000000000000000000000",
            "builder": "0x0000000000000000000000000000000000000000000000000000000000000000",
        });

        let body = serde_json::json!({
            "order": order_payload,
            "owner": creds.api_key,
            "orderType": order_type,
        });

        let body_str = serde_json::to_string(&body)?;
        let timestamp = now_secs();
        let hmac_sig =
            self.build_hmac_signature(creds, timestamp, "POST", "/order", &body_str)?;

        let url = format!("{}/order", self.clob_host);

        tracing::debug!(body = %body_str, "Placing order");

        // ── Submit ──────────────────────────────────────────────────────
        let resp = self
            .http
            .post(&url)
            .header("Content-Type", "application/json")
            .header("POLY_ADDRESS", &self.wallet_address)
            .header("POLY_SIGNATURE", &hmac_sig)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .body(body_str)
            .send()
            .await?;

        let status = resp.status();
        let resp_body = resp.text().await?;

        if !status.is_success() {
            return Err(
                format!("place_order failed: HTTP {} — {}", status, resp_body).into(),
            );
        }

        let order_resp: OrderResponse = serde_json::from_str(&resp_body).map_err(|e| {
            format!("Failed to parse order response: {} — body: {}", e, resp_body)
        })?;

        if !order_resp.error_msg.is_empty() {
            return Err(format!("Order rejected: {}", order_resp.error_msg).into());
        }

        let order_id = if !order_resp.order_id.is_empty() {
            order_resp.order_id
        } else {
            "submitted".to_string()
        };

        tracing::info!(
            side = ?side,
            token_id = %&token_id[..std::cmp::min(16, token_id.len())],
            price = %price,
            shares = %size_shares,
            order_id = %order_id,
            neg_risk = %neg_risk,
            "Order placed"
        );

        Ok(order_id)
    }

    // ─── Internal: Crypto ───────────────────────────────────────────────

    /// Sign a 32-byte digest with secp256k1, returning `0x{r}{s}{v}` hex.
    fn sign_digest(
        &self,
        digest: &[u8; 32],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        use k256::ecdsa::signature::hazmat::PrehashSigner;

        let (sig, recovery_id): (k256::ecdsa::Signature, RecoveryId) =
            self.signing_key.sign_prehash(digest)?;

        let r = sig.r().to_bytes();
        let s = sig.s().to_bytes();
        let v = recovery_id.to_byte() + 27;

        let mut sig_bytes = Vec::with_capacity(65);
        sig_bytes.extend_from_slice(&r);
        sig_bytes.extend_from_slice(&s);
        sig_bytes.push(v);

        Ok(format!("0x{}", hex::encode(&sig_bytes)))
    }

    /// Build HMAC-SHA256 signature for L2 API authentication.
    /// Message = `{timestamp}{method}{path}{body}`, secret is URL-safe base64.
    fn build_hmac_signature(
        &self,
        creds: &ApiCredentials,
        timestamp: u64,
        method: &str,
        path: &str,
        body: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let message = format!("{}{}{}{}", timestamp, method, path, body);

        let secret_bytes = base64::decode_urlsafe(&creds.secret).map_err(|e| {
            format!("Failed to decode API secret from base64: {}", e)
        })?;

        let mut mac = HmacSha256::new_from_slice(&secret_bytes)
            .map_err(|e| format!("HMAC key error: {}", e))?;
        mac.update(message.as_bytes());
        let result = mac.finalize();

        Ok(base64::encode_urlsafe(&result.into_bytes()))
    }

    /// Convenience: unwrap credentials or return a clear error.
    fn require_creds(&self) -> Result<&ApiCredentials, Box<dyn std::error::Error + Send + Sync>> {
        self.credentials
            .as_ref()
            .ok_or_else(|| "API credentials not set. Call derive_api_key() or set_credentials() first.".into())
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// EIP-712 Helpers
// ═══════════════════════════════════════════════════════════════════════════

/// Domain separator for the CTF Exchange (name = "Polymarket CTF Exchange", version = "2").
fn build_exchange_domain_separator(exchange_address: &str) -> [u8; 32] {
    let type_hash = eip712_domain_type_hash();
    let name_hash = keccak256_str("Polymarket CTF Exchange");
    let version_hash = keccak256_str("2");

    let mut data = Vec::with_capacity(160);
    data.extend_from_slice(&type_hash);
    data.extend_from_slice(&name_hash);
    data.extend_from_slice(&version_hash);
    data.extend_from_slice(&u256_from_u64(CHAIN_ID));
    data.extend_from_slice(&address_to_u256(exchange_address));

    keccak256_bytes(&data)
}

/// Domain separator for CLOB auth (name = "ClobAuthDomain", version = "1", no verifyingContract).
fn build_clob_auth_domain_separator() -> [u8; 32] {
    let type_hash =
        keccak256_str("EIP712Domain(string name,string version,uint256 chainId)");
    let name_hash = keccak256_str("ClobAuthDomain");
    let version_hash = keccak256_str("1");

    let mut data = Vec::with_capacity(128);
    data.extend_from_slice(&type_hash);
    data.extend_from_slice(&name_hash);
    data.extend_from_slice(&version_hash);
    data.extend_from_slice(&u256_from_u64(CHAIN_ID));

    keccak256_bytes(&data)
}

/// Struct hash for ClobAuth(address, timestamp, nonce).
fn build_clob_auth_struct_hash(address: &str, timestamp: u64, nonce: u64) -> [u8; 32] {
    let type_hash =
        keccak256_str("ClobAuth(address address,uint256 timestamp,uint256 nonce)");

    let mut data = Vec::with_capacity(128);
    data.extend_from_slice(&type_hash);
    data.extend_from_slice(&address_to_u256(address));
    data.extend_from_slice(&u256_from_u64(timestamp));
    data.extend_from_slice(&u256_from_u64(nonce));

    keccak256_bytes(&data)
}

/// V2 Order struct hash for EIP-712 signing.
fn build_order_struct_hash(
    salt: u128,
    maker: &str,
    signer: &str,
    token_id: &str,
    maker_amount: u128,
    taker_amount: u128,
    side: u8,
    signature_type: u8,
    timestamp: u64,
    metadata: &[u8; 32],
    builder: &[u8; 32],
) -> [u8; 32] {
    let type_hash = order_type_hash();

    let mut data = Vec::with_capacity(416);
    data.extend_from_slice(&type_hash);
    data.extend_from_slice(&u256_from_u128(salt));
    data.extend_from_slice(&address_to_u256(maker));
    data.extend_from_slice(&address_to_u256(signer));
    data.extend_from_slice(&token_id_to_u256(token_id));
    data.extend_from_slice(&u256_from_u128(maker_amount));
    data.extend_from_slice(&u256_from_u128(taker_amount));
    data.extend_from_slice(&u256_from_u8(side));
    data.extend_from_slice(&u256_from_u8(signature_type));
    data.extend_from_slice(&u256_from_u64(timestamp));
    data.extend_from_slice(metadata);
    data.extend_from_slice(builder);

    keccak256_bytes(&data)
}

/// Final EIP-712 typed data hash: `keccak256("\x19\x01" ‖ domainSeparator ‖ structHash)`
fn build_typed_data_hash(domain_separator: &[u8; 32], struct_hash: &[u8; 32]) -> [u8; 32] {
    let mut data = Vec::with_capacity(66);
    data.push(0x19);
    data.push(0x01);
    data.extend_from_slice(domain_separator);
    data.extend_from_slice(struct_hash);
    keccak256_bytes(&data)
}

// ═══════════════════════════════════════════════════════════════════════════
// Encoding Helpers
// ═══════════════════════════════════════════════════════════════════════════

/// EIP-55 mixed-case checksum encoding for Ethereum addresses.
fn eip55_checksum(address: &str) -> String {
    let addr = address
        .strip_prefix("0x")
        .unwrap_or(address)
        .to_lowercase();
    let hash = keccak256_str(&addr);
    let hash_hex = hex::encode(hash);

    let mut result = String::from("0x");
    for (i, c) in addr.chars().enumerate() {
        if c.is_ascii_alphabetic() {
            let nibble = u8::from_str_radix(&hash_hex[i..i + 1], 16).unwrap_or(0);
            if nibble >= 8 {
                result.push(c.to_ascii_uppercase());
            } else {
                result.push(c);
            }
        } else {
            result.push(c);
        }
    }
    result
}

/// keccak256 of a UTF-8 string.
fn keccak256_str(s: &str) -> [u8; 32] {
    keccak256_bytes(s.as_bytes())
}

/// keccak256 of arbitrary bytes.
fn keccak256_bytes(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(data);
    let result = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

/// Encode a `u64` as a 32-byte big-endian uint256.
fn u256_from_u64(val: u64) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[24..32].copy_from_slice(&val.to_be_bytes());
    buf
}

/// Encode a `u128` as a 32-byte big-endian uint256.
fn u256_from_u128(val: u128) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[16..32].copy_from_slice(&val.to_be_bytes());
    buf
}

/// Encode a `u8` as a 32-byte big-endian uint256.
fn u256_from_u8(val: u8) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[31] = val;
    buf
}

/// Convert an Ethereum address (hex string) to a 32-byte left-padded uint256.
fn address_to_u256(addr: &str) -> [u8; 32] {
    let addr_hex = addr.strip_prefix("0x").unwrap_or(addr);
    let addr_bytes = hex::decode(addr_hex).unwrap_or_else(|_| vec![0u8; 20]);
    let mut buf = [0u8; 32];
    let start = 32 - addr_bytes.len();
    buf[start..32].copy_from_slice(&addr_bytes);
    buf
}

/// Convert a token ID (large decimal string, up to uint256) to 32 bytes.
///
/// Handles both values that fit in `u128` and truly large values via
/// manual big-number division by 256.
fn token_id_to_u256(token_id: &str) -> [u8; 32] {
    let mut buf = [0u8; 32];

    // Fast path: fits in u128
    if let Ok(val) = token_id.parse::<u128>() {
        buf[16..32].copy_from_slice(&val.to_be_bytes());
        return buf;
    }

    // Slow path: manual decimal → big-endian bytes via repeated /256
    let digits: Vec<u8> = token_id
        .bytes()
        .filter(|b| b.is_ascii_digit())
        .map(|b| b - b'0')
        .collect();

    if digits.is_empty() {
        return buf;
    }

    let mut num = digits;
    let mut result_bytes: Vec<u8> = Vec::new();

    loop {
        if num.iter().all(|&d| d == 0) {
            break;
        }

        let mut remainder: u16 = 0;
        let mut quotient: Vec<u8> = Vec::new();
        let mut leading_zero = true;

        for &digit in &num {
            remainder = remainder * 10 + digit as u16;
            let q = (remainder / 256) as u8;
            remainder %= 256;
            if q != 0 || !leading_zero {
                quotient.push(q);
                leading_zero = false;
            }
        }

        result_bytes.push(remainder as u8);

        if quotient.is_empty() {
            quotient.push(0);
        }
        num = quotient;
    }

    // Copy into buf right-aligned (big-endian)
    let len = result_bytes.len().min(32);
    for i in 0..len {
        buf[31 - i] = result_bytes[i];
    }

    buf
}

/// Current Unix timestamp in seconds.
fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

// ═══════════════════════════════════════════════════════════════════════════
// Base64 helpers (zero extra crate dependencies)
// ═══════════════════════════════════════════════════════════════════════════

mod base64 {
    use std::fmt;

    const CHARS: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    /// Standard base64 encode.
    pub fn encode(data: &[u8]) -> String {
        let mut result = String::new();
        for chunk in data.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
            let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };

            let triple = (b0 << 16) | (b1 << 8) | b2;

            result.push(CHARS[((triple >> 18) & 0x3F) as usize] as char);
            result.push(CHARS[((triple >> 12) & 0x3F) as usize] as char);

            if chunk.len() > 1 {
                result.push(CHARS[((triple >> 6) & 0x3F) as usize] as char);
            } else {
                result.push('=');
            }

            if chunk.len() > 2 {
                result.push(CHARS[(triple & 0x3F) as usize] as char);
            } else {
                result.push('=');
            }
        }
        result
    }

    /// URL-safe base64 encode (replaces `+` → `-`, `/` → `_`).
    pub fn encode_urlsafe(data: &[u8]) -> String {
        encode(data).replace('+', "-").replace('/', "_")
    }

    #[derive(Debug)]
    pub struct DecodeError;

    impl fmt::Display for DecodeError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "base64 decode error")
        }
    }

    impl std::error::Error for DecodeError {}

    /// Decode standard or URL-safe base64.
    pub fn decode(input: &str) -> Result<Vec<u8>, DecodeError> {
        let standard: String = input
            .chars()
            .map(|c| match c {
                '-' => '+',
                '_' => '/',
                other => other,
            })
            .collect();
        decode_standard(&standard)
    }

    /// Alias for `decode` — accepts URL-safe input.
    pub fn decode_urlsafe(input: &str) -> Result<Vec<u8>, DecodeError> {
        decode(input)
    }

    fn decode_standard(input: &str) -> Result<Vec<u8>, DecodeError> {
        let input = input.trim_end_matches('=');
        let mut output = Vec::new();
        let mut buf: u32 = 0;
        let mut bits: u32 = 0;

        for c in input.chars() {
            let val = match c {
                'A'..='Z' => c as u32 - 'A' as u32,
                'a'..='z' => c as u32 - 'a' as u32 + 26,
                '0'..='9' => c as u32 - '0' as u32 + 52,
                '+' => 62,
                '/' => 63,
                _ => return Err(DecodeError),
            };

            buf = (buf << 6) | val;
            bits += 6;

            if bits >= 8 {
                bits -= 8;
                output.push(((buf >> bits) & 0xFF) as u8);
            }
        }

        Ok(output)
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_address_derivation() {
        let client = LiveClient::new(
            "0xa5cffae413deeff94269f698a67f2d85fe7054901be67e816768fb0a5089ff71",
            "https://clob.polymarket.com",
        );
        assert_eq!(
            client.wallet_address().to_lowercase(),
            "0x693267c572709fb9a802087a7513d67dbfa0f8c2"
        );
    }

    #[test]
    fn test_keccak256() {
        let hash = keccak256_str("hello");
        assert_eq!(
            hex::encode(hash),
            "1c8aff950685c2ed4bc3174f3472287b56d9517b9c948127319a09a7a36deac8"
        );
    }

    #[test]
    fn test_u256_encoding() {
        let val = u256_from_u64(137);
        assert_eq!(val[31], 137);
        assert_eq!(val[30], 0);
    }

    #[test]
    fn test_token_id_to_u256_small() {
        let result = token_id_to_u256("12345");
        let expected = u256_from_u128(12345);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_token_id_to_u256_large() {
        // A typical Polymarket token ID (exceeds u128)
        let token_id =
            "71321045679252212594626385532706912750332728571942532289631379312455583992563";
        let result = token_id_to_u256(token_id);
        assert!(result.iter().any(|&b| b != 0), "Should not be all zeros");
    }

    #[test]
    fn test_base64_roundtrip() {
        let data = b"hello world";
        let encoded = base64::encode(data);
        let decoded = base64::decode(&encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[test]
    fn test_base64_urlsafe_roundtrip() {
        let data = b"\xff\xfe\xfd\xfc\xfb\xfa";
        let encoded = base64::encode_urlsafe(data);
        let decoded = base64::decode_urlsafe(&encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[test]
    fn test_eip712_order_type_hash() {
        let type_hash = order_type_hash();
        assert_eq!(
            hex::encode(type_hash),
            "bb86318a2138f5fa8ae32fbe8e659f8fcf13cc6ae4014a707893055433818589",
            "V2 Order type hash mismatch"
        );
    }

    #[test]
    fn test_domain_separator_non_neg_risk() {
        let domain =
            build_exchange_domain_separator("0xE111180000d2663C0091e4f400237545B87B996B");
        assert_eq!(
            hex::encode(domain),
            "3264e159346253e26a64e00b69032db0e7d32f94628de3e6eecb50304d7af3d2",
            "V2 non-neg-risk domain separator mismatch"
        );
    }

    #[test]
    fn test_domain_separator_neg_risk() {
        let domain =
            build_exchange_domain_separator("0xe2222d279d744050d28e00520010520000310F59");
        assert_eq!(
            hex::encode(domain),
            "9b858f53327b0bd13af8ec14cfb35234fb9eb7b0504d1a4e61f433840d30e81a",
            "V2 neg-risk domain separator mismatch"
        );
    }

    #[test]
    fn test_order_struct_hash() {
        let metadata = [0u8; 32];
        let builder = [0u8; 32];
        let struct_hash = build_order_struct_hash(
            12345,
            "0x693267c572709Fb9A802087a7513d67DBfA0F8c2",
            "0x693267c572709Fb9A802087a7513d67DBfA0F8c2",
            "123456789",
            50000,
            5000000,
            0, // BUY
            0, // EOA
            1777629993769,
            &metadata,
            &builder,
        );
        assert_eq!(
            hex::encode(struct_hash),
            "a681aeca174411f8e39995ba491750073a0456fe6f35502ce648a3b9a4be5511",
            "V2 struct hash mismatch"
        );
    }

    #[test]
    fn test_order_amounts_buy() {
        // Buy 10 shares at $0.65
        let size_shares = 10.0;
        let price = 0.65;
        let maker_amount = (size_shares * price * DECIMALS).round() as u128;
        let taker_amount = (size_shares * DECIMALS).round() as u128;
        assert_eq!(maker_amount, 6_500_000); // 6.5 USDC
        assert_eq!(taker_amount, 10_000_000); // 10 shares
    }

    #[test]
    fn test_order_amounts_sell() {
        // Sell 10 shares at $0.65
        let size_shares = 10.0;
        let price = 0.65;
        let maker_amount = (size_shares * DECIMALS).round() as u128;
        let taker_amount = (size_shares * price * DECIMALS).round() as u128;
        assert_eq!(maker_amount, 10_000_000); // 10 shares
        assert_eq!(taker_amount, 6_500_000); // 6.5 USDC
    }

    #[test]
    fn test_eip55_checksum() {
        assert_eq!(
            eip55_checksum("0x693267c572709fb9a802087a7513d67dbfa0f8c2"),
            "0x693267c572709Fb9A802087a7513d67DBfA0F8c2"
        );
    }
}
