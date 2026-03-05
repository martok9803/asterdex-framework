# Architecture

## Single-process decision path

`main.py` runs a single polling loop that handles everything:

1. **Data ingest** — REST snapshots (price, funding, OI, depth, bid/ask) + WebSocket stream (miniTicker, forceOrder/liquidations)
2. **Candle refresh** — Fetches OHLCV from API, writes per-symbol per-timeframe files (5m, 15m, 1h, 4h, 1d)
3. **Feature computation** — `features.py` derives ~25 indicators from candles + recent feed ticks
4. **Regime classification** — `regime.py` labels each symbol's market state
5. **Bundle assembly** — `write_llm_bundle()` produces a single JSON with all context
6. **Decision cycle** — `rule_engine.py:decide_cycle(bundle)` scores all symbols, picks best action
7. **Execution** — `process_decision()` places orders (live) or updates sim ledger
8. **Logging** — entries, closes, adjustments, live events, reasoning trails
9. **Reporting** — Telegram alerts on opens/closes + periodic digest

No separate decision daemon needed. Decision is produced and consumed in memory each loop. Files are audit artifacts, not primary transport.

## Modes

- `DRY_RUN=true` (default): simulated fills, in-memory position ledger, persisted to `runtime_state.json`
- `DRY_RUN=false`: live orders against exchange API, positions reconciled from exchange

## Decision types

| Action | Priority | Description |
|--------|----------|-------------|
| `CLOSE` | 1 (highest) | TP/SL hit or signal degradation exit |
| `ADJUST_SL` | 2 | Breakeven move or trailing stop tighten |
| `OPEN` | 3 | New entry (highest-scoring candidate) |
| `HOLD` | — | No action (logged to reasoning.jsonl) |

Within a cycle, closes are always processed before adjustments, which are processed before opens.

## Macro overlay

`scripts/macro_feed.py` runs as a standalone daemon (every 10 min), independent of main.py. It polls Dune Analytics for exchange net flows and writes `context/macro_snapshot.json`. The rule engine reads this file opportunistically — if it exists and is fresh (<30 min), the macro bias adjusts long/short scores by up to ±0.15. If the file is missing or stale, it's ignored silently.

## Concurrency

- Main loop is single-threaded with `ThreadPoolExecutor` for parallel REST fetches
- WebSocket runs in a daemon thread for real-time price/liquidation data
- File rotation runs periodically within the main loop
- `macro_feed.py` runs in a separate process (no shared state, file-based IPC only)
- Single-instance lock (`/tmp/asterdex-main.lock`) prevents duplicate bots
