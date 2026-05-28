# 🦀 Polymarket LoL Dip-Buying Bot (V3 Rust)

Automated dip-buying bot for **League of Legends esports markets** on [Polymarket](https://polymarket.com). Written in pure Rust — single binary, zero Python dependencies, ~4,600 lines of code.

---

## 📋 Table of Contents

- [Strategy Overview](#strategy-overview)
- [How It Works](#how-it-works)
- [Architecture](#architecture)
- [Source Files](#source-files)
- [Configuration](#configuration)
- [Build & Run](#build--run)
- [Tests](#tests)
- [Order Flow](#order-flow)
- [Position Management](#position-management)
- [Ladder Logic](#ladder-logic)
- [Fill Detection](#fill-detection)
- [Market Discovery](#market-discovery)
- [Telegram Notifications](#telegram-notifications)
- [Key Design Decisions](#key-design-decisions)
- [Polymarket Specifics](#polymarket-specifics)
- [Troubleshooting](#troubleshooting)
- [Disclaimer](#disclaimer)

---

## Strategy Overview

The bot exploits **mean-reversion on heavy favorites** in LoL esports markets. When a team is heavily favored (≥70% implied probability), temporary price dips caused by in-game events (first blood, early tower, etc.) tend to revert as the favorite's structural advantage reasserts itself.

```
┌─────────────────────────────────────────────────────────┐
│  Market: Gen.G vs Dplus KIA - Game 1 Winner             │
│  Gen.G favorite at 0.85 (85% implied probability)       │
│                                                         │
│  Bot places:                                            │
│    L0: BUY 6 shares @ 0.75 (-12% dip)  [$4.56]          │
│    L1: BUY 7 shares @ 0.64 (-25% dip)  [$4.56]          │
│                                                         │
│  If L0 fills (price dips to 0.75):                      │
│    → Cancel L1 on exchange                              │
│    → Open position: 6 shares @ $0.75 avg                │
│    → Monitor for exit triggers                          │
│                                                         │
│  Exit scenarios:                                        │
│    TP: price hits 0.825 (+10%) → FAK sell → profit      │
│    SL: price hits 0.60 (-20%) → FAK sell → cut loss     │
│    MAX_HOLD: 300s elapsed → FAK sell at market          │
│    RECOVERY: price hits 0.95 × entry → sell near even   │
└─────────────────────────────────────────────────────────┘
```

### Why This Works

1. **Esports markets are thin** — LoL match markets have $500-$5000 in liquidity. A single large sell can push price down 10-20%.
2. **Favorites win ~70-90% of the time** — structural edge means dips are usually temporary.
3. **Fast resolution** — games last 25-40 minutes. No overnight risk.
4. **Binary outcome** — price goes to $1.00 (win) or $0.00 (lose). No ambiguity.

### Risk

- If the favorite actually loses, position goes to $0.00 (100% loss on that trade).
- The 10% TP vs 20% SL gives a ~2:1 risk/reward, but requires >67% win rate to be profitable.
- With favorites at 70%+ implied probability, historical win rates support this.

---

## How It Works

### Lifecycle of a Trade

```
1. DISCOVER  → Find live LoL "Game X Winner" markets via Gamma API
2. FILTER    → Only trade markets where favorite ≥ 70% (PRE_DROP_MIN)
3. LADDER    → Place 2 limit buy orders at -12% and -25% below current price
4. WAIT      → Monitor via WebSocket for price movement
5. FILL      → Order fills when price dips to our level
6. CANCEL    → Cancel remaining ladder orders on exchange
7. HOLD      → Monitor position for exit triggers (TP/SL/MaxHold/Recovery)
8. EXIT      → FAK sell at 0.01 (market sell) when trigger hits
9. REPEAT    → Update bankroll, re-enable ladder placement
```

### What Triggers a Sell

| Trigger | Condition | Rationale |
|---------|-----------|-----------|
| **Take Profit** | price ≥ entry × (1 + 0.10) | Lock in 10% gain |
| **Stop Loss** | price ≤ entry × (1 - 0.20) | Cut losses at 20% |
| **Max Hold** | elapsed > 300 seconds | Don't hold forever |
| **Recovery** | price ≥ entry × 0.95 | Near break-even exit |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         MAIN (tokio runtime)                    │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────┐            │
│  │  Discovery  │  │  WS Capturer │  │   User WS    │            │
│  │  (Task 1)   │  │  (Task 2)    │  │  (Task 3)    │            │
│  │             │  │              │  │              │            │
│  │ Gamma API   │  │ Market WS    │  │ User WS      │            │
│  │ every 60s   │  │ price feed   │  │ fill events  │            │ 
│  │ find markets│  │ 50-100ms     │  │ ~50ms detect │            │
│  └──────┬──────┘  └──────┬───────┘  └──────┬───────┘            │
│         │                │                 │                    │
│         ▼                ▼                 ▼                    │
│  ┌─────────────────────────────────────────────────────┐        │
│  │              EXECUTOR (Task 4 — main loop)          │        │
│  │                                                     │        │
│  │  ┌────────────┐  ┌────────────┐  ┌─────────────┐    │        │
│  │  │  Ladder    │  │   Fill     │  │  Position   │    │        │
│  │  │  Refresh   │  │  Detection │  │  Monitor    │    │        │
│  │  │  (place    │  │  (WS +     │  │  (TP/SL/    │    │        │
│  │  │  orders)   │  │  REST)     │  │  MaxHold)   │    │        │
│  │  └─────┬──────┘  └─────┬──────┘  └──────┬──────┘    │        │
│  │        │               │                │           │        │
│  │        ▼               ▼                ▼           │        │
│  │  ┌─────────────────────────────────────────────┐    │        │
│  │  │            LiveClient (CLOB API)            │    │        │
│  │  │                                             │    │        │
│  │  │  • EIP-712 order signing (secp256k1)        │    │        │
│  │  │  • HMAC-SHA256 API authentication           │    │        │
│  │  │  • Place/Cancel/Query orders                │    │        │
│  │  │  • GTC limit buys, FAK sells                │    │        │
│  │  └─────────────────────────────────────────────┘    │        │
│  └─────────────────────────────────────────────────────┘        │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐                             │
│  │  Telegram    │  │  Trade Log   │                             │
│  │  (async,     │  │  (JSON lines │                             │
│  │  fire&forget)│  │  append)     │                             │
│  └──────────────┘  └──────────────┘                             │
└─────────────────────────────────────────────────────────────────┘
```

### Concurrency Model

- **4 tokio tasks** running concurrently on a multi-threaded runtime
- **Channel-based communication**: Discovery → Executor (new markets), WS → Executor (price updates), UserWS → Executor (fill events)
- **No shared mutable state** — each task owns its data, communicates via `mpsc` channels
- **Non-blocking I/O** — all HTTP and WebSocket calls are async

---

## Source Files

| File | Lines | Description |
|------|-------|-------------|
| `main.rs` | ~180 | Entry point, signal handling, spawns 4 async tasks, shutdown coordination |
| `executor.rs` | ~1580 | **Core engine**: ladder calculation, order placement, fill processing, position monitoring, exit logic, cancel-on-fill, cancel-all-on-max-positions |
| `live_client.rs` | ~1250 | **CLOB API client**: EIP-712 typed data signing, HMAC auth, order placement (GTC/FAK), cancel, query, pagination |
| `ws_capturer.rs` | ~500 | Market WebSocket: connects to Polymarket WS, subscribes to token price channels, emits PriceUpdate events |
| `user_ws.rs` | ~350 | User WebSocket: real-time fill/trade events for our wallet, auth via API key |
| `discovery.rs` | ~300 | Market discovery: queries Gamma API for live LoL events, extracts "Game X Winner" markets, resolves token IDs |
| `telegram.rs` | ~400 | Telegram notifications: startup, fills, exits, errors, PnL summaries. Fire-and-forget (never blocks executor) |
| `config.rs` | ~90 | All configuration from environment variables with sensible defaults |
| `types.rs` | ~200 | Shared types: `Position`, `BotState`, `MarketState`, `RestingOrder`, `PriceUpdate` |

---

## Configuration

All settings via environment variables. No config files, no recompilation needed.

### Trading Parameters

```bash
export POSITION_PCT=0.25          # Fraction of bankroll per position (25%)
export MAX_CONCURRENT=3           # Max simultaneous open positions
export STOP_LOSS_PCT=0.20         # Stop loss threshold (20% below entry)
export PROFIT_TARGET=0.10         # Take profit threshold (10% above entry)
export RECOVERY_PCT=0.95          # Recovery exit (95% of entry price)
export MAX_HOLD_SECS=300          # Max hold time before forced exit (5 min)
export MIN_HOLD_SECS=0            # Min hold before TP allowed (0 = instant)
export PRE_DROP_MIN=0.70          # Only trade favorites with price ≥ 0.70
export PRICE_FLOOR=0.40           # Never place orders below this price
export LADDER_DRIFT=0.05          # Refresh ladders when price drifts 5%+
export MAX_FILLS=2                # Max fills per market before cooldown
export INITIAL_BANKROLL=36.49     # Starting bankroll in pUSD
```

### Timing

```bash
export FILL_CHECK_MS=5000         # REST fill check fallback interval (ms)
export MONITOR_MS=200             # Position monitor tick interval (ms)
export DISCOVERY_SECS=60          # Market re-discovery interval (seconds)
```

### Credentials (Required)

```bash
export POLYMARKET_PRIVATE_KEY=0x...    # Ethereum private key (for EIP-712 signing)
export POLYMARKET_API_KEY=...          # CLOB L2 API key (UUID format)
export POLYMARKET_API_SECRET=...       # CLOB L2 API secret (base64)
export POLYMARKET_API_PASSPHRASE=...   # CLOB L2 API passphrase (hex)
```

### Telegram (Optional)

```bash
export TG_BOT_TOKEN=123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11
export TG_CHAT_ID=-1001234567890
```

### Mode

```bash
export DRY_RUN=false              # true = paper trading (no real orders)
export USE_WEBSOCKET=true         # true = WebSocket price feed, false = REST
```

---

## Build & Run

### Prerequisites

- Rust 1.70+ (edition 2021)
- Linux x86_64 (tested on Ubuntu 22.04)
- Network access to Polymarket APIs

### Build

```bash
cargo build --release
# Binary at: ./target/release/v3-lol-bot (7.4 MB)
```

### Run

```bash
# Create a run script with your credentials
cat > run.sh << 'EOF'
#!/bin/bash
export DRY_RUN=false
export USE_WEBSOCKET=true
export POLYMARKET_PRIVATE_KEY=0x...
export POLYMARKET_API_KEY=...
export POLYMARKET_API_SECRET="..."
export POLYMARKET_API_PASSPHRASE=...
export TG_BOT_TOKEN=...
export TG_CHAT_ID=...
export INITIAL_BANKROLL=36.49
export MAX_CONCURRENT=3
export POSITION_PCT=0.25
exec ./v3-lol-bot
EOF

chmod +x run.sh
./run.sh
```

### Run in Background (Production)

```bash
# Using screen
screen -dmS bot bash -c './run.sh > bot.log 2>&1'

# Check logs
tail -f bot.log

# Attach to session
screen -r bot
```

---

## Tests

```bash
cargo test
# 48 tests pass

# Tests cover:
# - Ladder calculation (normal, small bankroll, low price, edge cases)
# - Order book operations (place, cancel, query by market)
# - Position tracking (open, close, PnL calculation)
# - Fill detection logic (partial fills, full fills)
# - EIP-712 signing (struct hash, domain separator, keccak256)
# - HMAC authentication
# - WebSocket message parsing (market updates, user fills)
# - Telegram message formatting
# - Price rounding (2 decimal places)
# - Configuration defaults
```

---

## Order Flow

### Placing a Buy Order

```
1. Calculate ladder level price: ref_price × (1 - dip_pct)
2. Calculate shares: budget_usd / order_price
3. Round price to 0.01 tick size
4. Verify shares ≥ 5 (exchange minimum)
5. Build EIP-712 Order struct:
   - salt: random u128
   - maker: our wallet address
   - signer: our wallet address
   - tokenId: market's conditional token ID
   - makerAmount: budget in USDC (6 decimals)
   - takerAmount: shares (6 decimals)
   - side: 0 (BUY)
   - expiration: 0 (no expiry)
   - signatureType: 0 (EOA)
6. Sign with secp256k1 (EIP-712 typed data)
7. POST to /order with HMAC auth headers
8. Store order_id in internal order book
```

### Selling a Position (FAK at 0.01)

```
1. Build EIP-712 Order struct:
   - makerAmount: shares (6 decimals)
   - takerAmount: shares × 0.01 (minimum price, 6 decimals)
   - side: 1 (SELL)
   - order_type: FAK (Fill-and-Kill)
2. Sign and POST to /order
3. FAK immediately fills against best bids on the book
4. Unfilled remainder is cancelled (killed)
5. Effective execution: market sell at best available prices
```

### Why FAK at 0.01?

Polymarket has **no market order type**. The `price` field in a FAK order acts as a **worst-price limit** (slippage protection). Setting it to 0.01 means "fill at any price above 1 cent" — effectively a market sell that walks down the entire bid side of the book.

---

## Position Management

### State Machine

```
                    ┌──────────┐
                    │  IDLE    │ (no position, placing ladders)
                    └────┬─────┘
                         │ fill detected
                         ▼
                    ┌──────────┐
                    │  OPEN    │ (holding position, monitoring)
                    └────┬─────┘
                         │ exit trigger
                         ▼
                    ┌──────────┐
                    │  CLOSED  │ (FAK sell executed, PnL logged)
                    └────┬─────┘
                         │ bankroll updated
                         ▼
                    ┌──────────┐
                    │  IDLE    │ (ready for next trade)
                    └──────────┘
```

### Bankroll Management

- Bankroll starts at `INITIAL_BANKROLL`
- On profitable exit: `bankroll += proceeds` (compounds)
- On loss: `bankroll -= loss` (shrinks)
- Position size = `bankroll × POSITION_PCT` (scales with bankroll)
- No leverage, no borrowing — only trades with available balance

### Concurrent Position Limits

- `MAX_CONCURRENT=3` means max 3 open positions simultaneously
- When max reached: **cancel ALL resting orders on ALL other markets** on the exchange
- When a position closes: re-enable ladder placement on other markets
- This prevents over-commitment of capital

---

## Ladder Logic

### Level Calculation

The bot places buy orders at fixed percentage dips below the current favorite price:

```
Default config (small bankroll ≤ $50):
  Level 0: -12% dip, 50% of trade_size
  Level 1: -25% dip, 50% of trade_size

Example: favorite at 0.85, bankroll $36.49
  trade_size = $36.49 × 0.25 = $9.12
  L0: price = 0.85 × 0.88 = 0.75, size = $4.56, shares = 6.1 ✓
  L1: price = 0.85 × 0.75 = 0.64, size = $4.56, shares = 7.1 ✓
```

### Minimum Order Size Handling

Polymarket enforces a **5-share minimum** per order. With small bankrolls, splitting across too many levels results in orders below this minimum. The bot handles this with:

1. **Try each level** — calculate shares at each dip level
2. **Skip levels below 5 shares** — don't place invalid orders
3. **Fallback** — if ALL levels fail, consolidate entire budget at the deepest level

### Ladder Refresh

Ladders are refreshed when the reference price drifts by more than `LADDER_DRIFT` (default 5%):

```
last_ladder_price = 0.85
current_price = 0.90
drift = |0.90 - 0.85| / 0.85 = 5.9% > 5% threshold
→ Cancel old orders, place new ladder at updated prices
```

### On-Fill Behavior

When ANY ladder level fills:
1. Cancel remaining ladder orders for that market **on the exchange**
2. Open position with filled shares
3. If max positions reached: cancel ALL orders on ALL other markets
4. Begin position monitoring (TP/SL/MaxHold)

---

## Fill Detection

### Dual Detection System

The bot uses two complementary methods for detecting order fills:

#### 1. User WebSocket (Primary — ~50ms)

```
Connect to: wss://ws-subscriptions-clob.polymarket.com/ws/user
Auth: API key + timestamp + signature
Subscribe to: market asset IDs

On "trade" event:
  → Extract order_id, side, size, price
  → Match against internal order book
  → Trigger on_fill() immediately
```

#### 2. REST Polling (Fallback — every 5s)

```
For each resting order_id:
  GET /data/order/{order_id}
  Check: size_matched > 0?
  If yes → order filled, trigger on_fill()
```

The REST fallback catches fills that the WebSocket might miss (reconnection gaps, network issues).

---

## Market Discovery

### How Markets Are Found

```
1. Query Gamma API: GET /events?tag=esports&closed=false
2. Filter for LoL events (slug contains "lol-")
3. For each event, find "Game X Winner" markets
4. Extract:
   - condition_id (market identifier)
   - token_id (YES token for the favorite)
   - Current price (from outcome_prices)
5. Only track markets where:
   - Not closed
   - Has valid token IDs
   - Is a "Game Winner" market (not props/totals)
6. Re-scan every 60 seconds for new markets
```

### What Markets Are Traded

The bot ONLY trades **"Game X Winner"** markets (e.g., "Gen.G vs Dplus KIA - Game 1 Winner"). It does NOT trade:
- Series winner (BO3/BO5 overall)
- Props (first blood, baron, kills)
- Over/under totals
- Handicap markets

This is because Game Winner markets have:
- Clear binary outcome
- Highest liquidity
- Most predictable mean-reversion behavior

---

## Telegram Notifications

The bot sends real-time Telegram messages for key events:

### Startup
```
🚀 V3 LoL Bot Started
Mode: LIVE
Bankroll: $36.49
Max Positions: 3
Markets: 7 tracked
```

### Order Placed
```
📊 Ladder placed: Gen.G vs DK G1
  L0: BUY 6 @ 0.75 ($4.56)
  L1: BUY 7 @ 0.64 ($4.56)
```

### Fill Detected
```
🎯 FILL: Gen.G vs DK G1
  6 shares @ $0.75
  Cost: $4.50
  Target: $0.825 (+10%)
  Stop: $0.60 (-20%)
```

### Position Closed
```
✅ SOLD: Gen.G vs DK G1
  Reason: TAKE_PROFIT
  Entry: $0.75 → Exit: $0.83
  PnL: +$0.48 (+10.7%)
  Bankroll: $36.97
```

All notifications are **fire-and-forget** (spawned as separate tokio tasks) — they never block the executor loop.

---

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Pure Rust** | Single binary, no runtime deps, ~7MB, starts in <100ms |
| **FAK at 0.01 for sells** | Polymarket has no market orders. FAK at min price = market sell |
| **User WebSocket for fills** | 50ms vs 5s detection. Critical for fast TP exits |
| **2 ladder levels (small bankroll)** | 4 levels × small budget = all below 5-share minimum |
| **Shares in order size** | Polymarket's `size` field = shares, not USD |
| **neg_risk=false** | LoL markets use V2 exchange (non-neg-risk contract) |
| **Cancel remaining on fill** | Prevents multiple fills on same market (over-exposure) |
| **Cancel ALL on max positions** | Prevents opening position #4 when limit is 3 |
| **200ms monitor interval** | WS prices update every 50-100ms; 200ms is practical floor |
| **Graceful shutdown** | Ctrl+C → cancel_all_on_exchange() → no orphaned orders |
| **Atomic state saves** | Position open/close writes state to disk immediately |
| **Fill count cooldown** | After 2 fills on same market, wait 120s before re-entering |

---

## Polymarket Specifics

### Exchange Contracts

| Type | Address | Used For |
|------|---------|----------|
| V2 (non-neg-risk) | `0xE111180000d2663C0091e4f400237545B87B996B` | LoL esports markets |
| V2 (neg-risk) | `0xC5d563A36AE78145C45a50134d48A1215220f80a` | NOT used by this bot |

### Order Types

| Type | Behavior | Used For |
|------|----------|----------|
| **GTC** (Good-Til-Cancelled) | Rests on book until filled or cancelled | Buy ladders |
| **FAK** (Fill-and-Kill) | Fills immediately, remainder cancelled | Sell exits |
| **FOK** (Fill-or-Kill) | Must fill entirely or not at all | Not used |

### API Endpoints

| Endpoint | Auth | Purpose |
|----------|------|---------|
| `POST /order` | HMAC + EIP-712 | Place orders |
| `DELETE /order` | HMAC | Cancel single order |
| `DELETE /cancel-all` | HMAC | Cancel all orders |
| `GET /data/orders` | HMAC | List orders (paginated) |
| `GET /data/order/{id}` | HMAC | Get single order status |
| `WSS /ws/market` | None | Market price feed |
| `WSS /ws/user` | API key auth | User fill events |

### EIP-712 Order Signing

Orders are signed using EIP-712 typed structured data:

```
Domain:
  name: "Polymarket CTF Exchange"
  version: "1"
  chainId: 137 (Polygon)
  verifyingContract: 0xE111180000d2663C0091e4f400237545B87B996B

Order struct:
  salt: uint256 (random)
  maker: address (our wallet)
  signer: address (our wallet)
  tokenId: uint256 (conditional token)
  makerAmount: uint256 (what we give, 6 decimals)
  takerAmount: uint256 (what we get, 6 decimals)
  side: uint8 (0=BUY, 1=SELL)
  signatureType: uint8 (0=EOA)
  expiration: uint256 (0=never)
  metadata: bytes32 (zeros)
  builder: bytes32 (zeros)
```

---

## Troubleshooting

### Bot starts but places no orders

- Check `Status` log line — if "0 favorites (≥0.70)", no market meets the threshold
- Lower `PRE_DROP_MIN` to 0.65 if markets are close but below 0.70
- Verify WebSocket is connected: look for `[WS] ✅ Connected!` in logs

### Orders rejected by exchange

- Verify shares ≥ 5 (exchange minimum)
- Verify price is on 0.01 tick grid
- Check wallet has sufficient pUSD balance
- Ensure API credentials are valid and not expired

### WebSocket disconnects

- Bot auto-reconnects on WS failure
- REST fill check continues as fallback
- Check network connectivity to `wss://ws-subscriptions-clob.polymarket.com`

### "Unauthorized/Invalid api key"

- API credentials may have expired — re-derive via `derive_api_key()`
- Ensure `POLY_ADDRESS` header matches the wallet that created the API key
- Check timestamp is within ±5 seconds of server time

### Bot exits with code 255

- SSH connection dropped (if running via SSH)
- Use `screen` or `systemd` for persistent execution
- Not a bot crash — just the SSH session dying

---

## Performance

| Metric | Value |
|--------|-------|
| Binary size | 7.4 MB |
| Startup time | < 200ms |
| Memory usage | ~15 MB RSS |
| CPU usage | < 1% (idle), ~3% (active trading) |
| Fill detection | ~50ms (WebSocket), ~5s (REST fallback) |
| Order placement | ~200-400ms (API round-trip) |
| Price feed latency | ~50-100ms (WebSocket) |

---

## Disclaimer

⚠️ **This bot trades real money on Polymarket.** Use at your own risk.

- Past performance does not guarantee future results
- Esports outcomes are inherently unpredictable
- The bot can and will lose money on individual trades
- Never trade with money you can't afford to lose
- Always test with `DRY_RUN=true` before going live
- The authors are not responsible for any financial losses

---

## License

Private — all rights reserved.
