# AsterDex Trading Framework

Production-grade perpetual futures trading framework with built-in risk management, position lifecycle, monitoring stack, and exchange adapter.

**Bring your own strategy** — the framework handles everything else: data ingestion, feature computation, regime classification, position management, risk controls, observability, and execution.

## What's included

| Component | Description |
|-----------|-------------|
| **Exchange Client** | HMAC-SHA256 signed REST adapter (Binance Futures-compatible), order placement, position queries, orderbook logging |
| **Risk Engine** | Daily loss limits, loss pause cooldowns, margin checks, position sizing |
| **Position Management** | ATR-derived SL/TP, stepped SL ratchet (4 levels), TP1 partial close (50%), breakeven stops, trailing stops, signal degradation exit |
| **Feature Computation** | EMA-50/100/200, RSI-14, MACD, ATR (micro+macro), VWAP, trend scores, orderbook imbalance, range position |
| **Regime Classification** | STRONG_TREND / WEAK_TREND / RANGE / HIGH_VOL_BREAKOUT per symbol |
| **Monitoring** | Prometheus exporter + Grafana dashboards (trading, macro, storage, system) |
| **Telegram Alerts** | Real-time notifications for opens, closes, SL moves, and periodic digests |
| **Audit Trail** | JSONL logs for entries, closes, adjustments, reasoning, funding payments |

## Architecture

```
Exchange REST + WebSocket
        |
        v
   main.py (poll loop, every 2-10s)
        |
        +---> candles/{SYMBOL}/{tf}.jsonl      OHLCV cache
        +---> feeds/{SYMBOL}.jsonl             market ticks
        +---> features.py                      EMA, RSI, ATR, VWAP, trend scores
        +---> regime.py                        market regime classification
        |
        v
   context/llm_bundle.json                    full decision context snapshot
        |
        v
   rule_engine.py: decide_cycle()             YOUR strategy logic here
        |
        v
   decision.json                              chosen action (OPEN / CLOSE / ADJUST_SL / HOLD)
        |
        v
   main.py: process_decision()
        |
        +---> DRY_RUN=true  -> sim position ledger
        +---> DRY_RUN=false -> live orders via API
        +---> trades/history.jsonl             closed trade records
        +---> logs/live_events.jsonl           audit journal
        +---> Telegram alerts
        +---> Prometheus exporter -> Grafana
```

## Building your strategy

The only file you need to modify is `app/scripts/rule_engine.py`. It ships with a simple EMA crossover + RSI example.

### Entry: `open_candidate()`

This function receives:
- `m` — market snapshot with derived indicators (EMA, RSI, ATR, VWAP, trend scores, orderbook imbalance)
- `f1`, `f5` — 1-minute and 5-minute flow rollups (delta, buy/sell volume, price return, OI change)
- `regime` — current market regime label
- `equity`, `avail` — account equity and available margin

Return a dict with `action: 'OPEN'` (with entry/tp/sl/leverage) or `action: 'HOLD'`.

### Decision cycle: `decide_cycle()`

The framework's `decide_cycle()` already handles:
- Position monitoring (TP/SL hit detection)
- Stepped SL ratchet (4 levels: risk cut, breakeven, trail 50%, trail 40%)
- TP1 partial close (50% at breakeven)
- Signal degradation exit (close on sustained reversal)
- Regime gates (block entries during HIGH_VOL_BREAKOUT)
- Max concurrent positions
- Churn prevention (adaptive confidence boost after repeated degrades)

You only need to implement the scoring logic in `open_candidate()`.

## Position management

The framework provides a 4-step SL ratchet that activates automatically:

| Step | Trigger | SL moves to |
|------|---------|-------------|
| 1 | Price moves 0.5x SL distance | Halfway between entry and original SL |
| 2 | Price moves 1.0x SL distance | Breakeven + 5% buffer (triggers TP1 partial close) |
| 3 | Price moves 1.5x SL distance | Trails at 50% of original SL distance |
| 4 | Price moves 2.0x SL distance | Trails at 40% of original SL distance |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r app/requirements.txt

cp .env.example .env
# Fill in: ASTERDEX_API_KEY, ASTERDEX_API_SECRET, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

python app/main.py
```

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `ASTERDEX_BASE_URL` | — | Exchange REST endpoint |
| `ASTERDEX_WS_URL` | — | Exchange WebSocket endpoint |
| `ASTERDEX_API_KEY` | — | API key |
| `ASTERDEX_API_SECRET` | — | API secret |
| `ASTERDEX_ENV` | `testnet` | `testnet` or `live` |
| `DRY_RUN` | `true` | `true` = simulated, `false` = live orders |
| `ASTERDEX_ACCOUNT_EQUITY_USD` | `0` | Starting equity for risk sizing |
| `DAILY_LOSS_LIMIT_PCT` | `30` | Max daily drawdown % before blocking trades |
| `POLL_SECONDS` | `10` | Main loop cadence |
| `TELEGRAM_BOT_TOKEN` | — | Telegram bot token |
| `TELEGRAM_CHAT_ID` | — | Telegram chat ID |

## Monitoring

Prometheus exporter on port 9108 + Grafana dashboards under `monitoring/`.

```bash
cd monitoring && docker-compose up -d
```

Metrics include: decision/execution latency, account balance, daily PnL, win rate, profit factor, open positions, per-symbol PnL, storage sizes.

## Tools

| Script | Purpose |
|--------|---------|
| `tools/replay_position.py` | Replay a position's lifecycle timeline |
| `tools/check_event_consistency.py` | Validate audit trail integrity |
| `tools/hype_churn_report.py` | Detect overtrading / churn patterns |
| `tools/update_overall_pnl.py` | Fetch realized PnL from exchange API |

## Safety

- `DRY_RUN=true` by default
- Daily loss limit blocks new opens when breached
- Loss pause (configurable cooldown after drawdown threshold)
- HIGH_VOL_BREAKOUT regime blocks all entries
- Max leverage capped per symbol
- Single-instance lock prevents duplicate bots
- Taker fee accounting on all simulated fills

## License

MIT
