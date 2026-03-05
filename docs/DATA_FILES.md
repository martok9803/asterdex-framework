# Data Files

Runtime root: `/mnt/storage/asterdex`

## Context (decision inputs)

| File | Description |
|------|-------------|
| `context/llm_bundle.json` | Full decision context: market, flow rollups, positions, account, regime, integrity checks |
| `context/features_snapshot.json` | Derived features per symbol (EMA, RSI, ATR, trend, VWAP, OFI, etc.) |
| `context/regime.json` | Per-symbol regime labels (STRONG_TREND_UP/DOWN, WEAK_TREND, RANGE, HIGH_VOL_BREAKOUT) |
| `context/macro_snapshot.json` | Dune Analytics macro bias: exchange net flows, stablecoin inflows, composite signal |
| `context/recent_feed.jsonl` | Recent merged tick/features feed |
| `context/latest_snapshot.json` | Status snapshot |

## Decisions

| File | Description |
|------|-------------|
| `decision.json` | Latest chosen decision (consumed by executor) |
| `decisions/history.jsonl` | All chosen decisions with timestamps and decision IDs |
| `decisions/reasoning.jsonl` | Per-symbol scoring assessments (HOLD/OPEN/CLOSE with full reason strings) |
| `decisions/decision_journal.md` | Markdown audit trail |

## Trades

| File | Description |
|------|-------------|
| `trades/history.jsonl` | Closed trades with entry/exit/pnl/fees/result |
| `trades/entries.jsonl` | Entry execution telemetry (order IDs, fill prices, slippage) |
| `trades/closes.jsonl` | Close execution telemetry |
| `trades/adjustments.jsonl` | SL adjustment log (breakeven moves, trailing stops) |

## Audit

| File | Description |
|------|-------------|
| `logs/live_events.jsonl` | Primary audit journal — every position lifecycle event (OPEN, CLOSE, TP_HIT, SL_HIT, SIGNAL_DEGRADE_CLOSE, ADJUST_SL, RECONCILED_CLOSED) |
| `logs/funding_payments.jsonl` | Funding rate payments received/paid |

## Market data

| Directory | Description |
|-----------|-------------|
| `feeds/{SYMBOL}.jsonl` | Per-symbol market tick streams (buy/sell volume, spread, OI, funding) |
| `candles/{SYMBOL}/{tf}.jsonl` | OHLCV candles by timeframe (5m, 15m, 1h, 4h, 1d) |
| `orderbook/{SYMBOL}.jsonl` | Top-of-book L2 depth snapshots (top 10 bids/asks) |

## State

| File | Description |
|------|-------------|
| `state/latency_pipeline.jsonl` | Decision/exec/e2e latency measurements (ms) |
| `state/overall_pnl.json` | Cumulative realized PnL from exchange userTrades |
| `state/rotation_counts.json` | File rotation counters |
| `app/runtime_state.json` | SIM positions, closed trades, risk state, challenge day |
| `app/status.json` | Dashboard snapshot (account, positions, PnL, win rate) |

## File rotation

Large files are gzip-archived when they exceed size limits:

| Type | Max size | Archive path |
|------|----------|-------------|
| Feeds | 25 MB | `archive/feeds/YYYY-MM-DD/{name}-{ts}.jsonl.gz` |
| Orderbook | 25 MB | `archive/orderbook/...` |
| Reasoning | 15 MB | `archive/decisions/...` |

Rotation check runs every 300s within the main loop.
