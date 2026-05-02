# 🦀 Polymarket LoL Dip-Buying Bot (V3 Rust)

Automated dip-buying bot for **League of Legends esports markets** on [Polymarket](https://polymarket.com). Written in pure Rust — single binary, zero Python dependencies.

## Strategy

The bot monitors live LoL match markets and places **limit buy orders at dip levels** below the current favorite's price. When orders fill (price dips), it holds the position and sells on recovery via take-profit, stop-loss, or max-hold triggers.

```
Favorite at 0.85 → Place buy ladders at 0.75 (-12%) and 0.64 (-25%)
Price dips to 0.75 → Order fills, position opened
Price recovers to 0.83 → Take-profit triggered, FAK sell executed
```

## Features

- **Real-time WebSocket price feed** — market prices update every 50-100ms
- **User WebSocket for fill detection** — ~50ms fill detection vs 5s REST polling
- **EIP-712 order signing** — on-chain Polymarket CLOB V2 compatible
- **HMAC-authenticated API** — L2 auth for order management
- **Ladder orders** — multiple buy levels with configurable dip % and weight distribution
- **Smart position management** — TP / SL / max-hold / recovery exits
- **FAK market sells** — Fill-and-Kill at 0.01 walks the book for instant exits
- **Auto-discovery** — finds live LoL markets automatically via Gamma API
- **Telegram notifications** — real-time alerts for fills, exits, and errors
- **Concurrent position limits** — max N positions, auto-cancels excess orders
- **On-fill cleanup** — cancels remaining ladder levels on exchange after a fill
- **Graceful shutdown** — Ctrl+C cancels all open orders before exit

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│  Discovery   │────▶│  WS Capturer │────▶│  Executor   │
│ (Gamma API)  │     │ (Market WS)  │     │ (Core Logic)│
└─────────────┘     └──────────────┘     └──────┬──────┘
                     ┌──────────────┐           │
                     │   User WS    │───────────┤
                     │ (Fill Events)│           │
                     └──────────────┘     ┌─────▼──────┐
                                          │ LiveClient  │
                                          │ (CLOB API)  │
                                          └─────┬──────┘
                                          ┌─────▼──────┐
                                          │  Telegram   │
                                          │ (Notifier)  │
                                          └────────────┘
```

**4 concurrent tasks:**
1. **Discovery** — scans for new live LoL markets every 60s
2. **Market WebSocket** — real-time price feed for all tracked tokens
3. **User WebSocket** — real-time fill/trade events for our orders
4. **Executor loop** — ladder placement, fill detection, position monitoring, exits

## Source Files

| File | Lines | Description |
|------|-------|-------------|
| `main.rs` | ~180 | Entry point, spawns 4 async tasks |
| `executor.rs` | ~1580 | Core engine: ladders, fills, exits, cancels |
| `live_client.rs` | ~1250 | CLOB API: EIP-712 signing, HMAC auth, orders |
| `ws_capturer.rs` | ~500 | Market WebSocket price feed |
| `user_ws.rs` | ~350 | User WebSocket for fill detection |
| `discovery.rs` | ~300 | Live market discovery via Gamma API |
| `telegram.rs` | ~400 | Telegram notification system |
| `config.rs` | ~90 | Configuration from environment variables |
| `types.rs` | ~200 | Shared types: Position, BotState, etc. |

## Configuration

All settings via environment variables — no config files needed:

```bash
# Trading
export POSITION_PCT=0.25          # 25% of bankroll per position
export MAX_CONCURRENT=3           # Max simultaneous positions
export STOP_LOSS_PCT=0.20         # 20% stop loss
export PROFIT_TARGET=0.10         # 10% take profit
export RECOVERY_PCT=0.95          # Sell if recovers to 95% of entry
export MAX_HOLD_SECS=300          # Max hold time (seconds)
export MIN_HOLD_SECS=0            # Min hold before selling (0 = instant TP)
export PRE_DROP_MIN=0.70          # Only trade favorites ≥ 70%
export PRICE_FLOOR=0.40           # Don't place orders below this price
export LADDER_DRIFT=0.05          # Refresh ladders on 5% price drift

# Timing
export FILL_CHECK_MS=5000         # REST fill check interval
export MONITOR_MS=200             # Position monitor interval
export DISCOVERY_SECS=60          # Market discovery interval

# Credentials (required)
export POLYMARKET_PRIVATE_KEY=0x...    # Ethereum private key
export POLYMARKET_API_KEY=...          # CLOB API key
export POLYMARKET_API_SECRET=...       # CLOB API secret
export POLYMARKET_API_PASSPHRASE=...   # CLOB API passphrase

# Telegram (optional)
export TG_BOT_TOKEN=...
export TG_CHAT_ID=...

# Mode
export DRY_RUN=false              # true = simulated, false = live
export USE_WEBSOCKET=true         # WebSocket price feed
export INITIAL_BANKROLL=36.49     # Starting bankroll in USD
```

## Build & Run

```bash
# Build
cargo build --release

# Run
./target/release/v3-lol-bot

# Or with env vars inline
DRY_RUN=true INITIAL_BANKROLL=100 ./target/release/v3-lol-bot
```

## Tests

```bash
cargo test
# 48 tests covering: ladder calculation, order book, position tracking,
# fill detection, PnL calculation, EIP-712 signing, WebSocket parsing,
# Telegram formatting, and more.
```

## Key Design Decisions

- **FAK at 0.01 for sells** — Polymarket has no market order type. FAK (Fill-and-Kill) at price 0.01 fills against best bids and walks down the book, acting as an instant market sell.
- **User WebSocket for fills** — ~50ms detection vs 5s REST polling. REST kept as fallback.
- **Shares not USD in order size** — Polymarket's `size` field in OrderArgs is denominated in shares.
- **Min order: 5 shares** — Exchange-enforced minimum. Ladder levels below this are skipped.
- **neg_risk=false** — LoL esports markets use the V2 (non-neg-risk) exchange contract.
- **2 ladder levels at small bankroll** — With < $50, individual levels on a 4-level ladder fall below the 5-share minimum. The bot uses 2 levels (50/50 split at -12% and -25% dip) to ensure both pass.

## ⚠️ Disclaimer

This bot trades real money on Polymarket. Use at your own risk. The authors are not responsible for any financial losses. Always test with `DRY_RUN=true` first.

## License

Private — all rights reserved.
