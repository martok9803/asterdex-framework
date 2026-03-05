# AsterDEX Observability — Event Model & Correlation Rules

## Event Journal

**File:** `/mnt/storage/asterdex/logs/live_events.jsonl`

Append-only JSONL file recording every position lifecycle event.

### Event Types

| Event Type | Trigger | Source Function |
|---|---|---|
| `OPEN_EXECUTED` | Position successfully opened (order placed) | `process_decision` |
| `CLOSE_EXECUTED` | Manual close via CLOSE/CLOSE_ALL decision | `force_close_sim_position` |
| `TP_HIT` | Take-profit level hit | `maybe_close_position` or `force_close_sim_position` |
| `SL_HIT` | Stop-loss level hit | `maybe_close_position` or `force_close_sim_position` |
| `SIGNAL_DEGRADE_CLOSE` | Hold score degraded below threshold | `force_close_sim_position` |
| `RECONCILED_CLOSED` | Position disappeared from exchange during reconciliation | Reconciliation block in `run_bot` |
| `ADJUST_SL` | Stop-loss moved (breakeven/trailing) | `process_decision` ADJUST_SL |

### Event Schema

```json
{
  "ts_utc": 1772350000.123,
  "ts_sofia": "2026-03-01T12:00:00.123+02:00",
  "event_id": "evt-1772350000123-1",
  "event_type": "CLOSE_EXECUTED",
  "symbol": "HYPE",
  "side": "SHORT",
  "decision_id": "rule-1772350000-1234",
  "strategy": "OPENCLAW_AGENT_GPT53",
  "source": "bot",
  "entry": 31.097,
  "exit": 30.500,
  "tp": 28.782,
  "sl": 32.394,
  "price_now": 30.500,
  "qty": 5.39,
  "notional_usd": 167.40,
  "leverage": 6,
  "pnl_gross": 3.21,
  "pnl_net": 3.15,
  "fee_usd": 0.06,
  "reason_code": "SIGNAL_DEGRADE",
  "reason_text": "Hold score degraded",
  "order_ids": {"tp": 1552702955, "sl": 1552703068},
  "execution_match": "decision_id"
}
```

### Correlation Rules

Close alerts use deterministic matching (not symbol-only):

1. **Primary: `decision_id` match** — Search `closed_trades` for exact `decision_id` match. This is the strongest correlation since both the decision and the trade carry the same ID.

2. **Fallback: `(symbol, side, ts_window)` heuristic** — If no decision_id match, find a trade with matching symbol AND side within a 30-second window. This handles cases where decision_id propagation was lost.

3. **Unresolved** — If neither match succeeds, the alert includes `execution_match=unresolved` as an explicit warning. No stale trade data is used.

### Persistence Order (Close Events)

For every terminal close:
1. Append to `live_events.jsonl` (journal)
2. Append to `trades/history.jsonl` (trade record)
3. Append to `runtime_state.closed_trades` (in-memory + periodic flush)
4. Emit Telegram alert using the close event data

### Data Files

| File | Purpose | Format |
|---|---|---|
| `logs/live_events.jsonl` | Primary audit journal | JSONL |
| `trades/history.jsonl` | Trade records (entry/exit/pnl) | JSONL |
| `trades/entries.jsonl` | Entry execution telemetry | JSONL |
| `trades/closes.jsonl` | Close execution telemetry | JSONL |
| `trades/adjustments.jsonl` | SL adjustment log | JSONL |
| `decisions/history.jsonl` | All consumed decisions | JSONL |
| `decisions/reasoning.jsonl` | Scoring assessments | JSONL |
| `app/runtime_state.json` | Current positions + closed trades | JSON |
| `app/status.json` | Dashboard snapshot | JSON |

## Tools

### `tools/replay_position.py`
Replay a position's lifecycle:
```bash
python tools/replay_position.py HYPE 2026-03-01T09:29 2026-03-01T09:35
python tools/replay_position.py SOL  # all SOL events
```

### `tools/check_event_consistency.py`
Validate journal consistency:
```bash
python tools/check_event_consistency.py
```
Checks:
- Every trade in history has a journal event
- No stale-side mismatches (decision side != event side)
- execution_match distribution (decision_id vs heuristic vs unresolved)
- Runtime state vs history file counts

## Postmortem: Stale-Side Close Alert Bug

### What failed
`_send_decision_event()` matched close execution data by scanning `closed_trades` in reverse, matching on **symbol name only**. When a HYPE SHORT was closed by signal degradation, the function found the most recent HYPE trade — which was an old HYPE LONG — and rendered the alert with stale LONG data while the analysis text showed SHORT.

### Why
The correlation logic had no decision_id match, no side constraint, and no timestamp proximity check. Any historical trade for the same symbol would match.

Additionally, live CLOSE/CLOSE_ALL actions in `process_decision()` deleted positions from `sim_positions` without creating trade records when `dry_run=False`, meaning the correct close trade sometimes wasn't in `closed_trades` at all.

### Guardrails now in place
1. **Three-tier correlation**: decision_id > (symbol+side+30s window) > explicit unresolved flag
2. **`execution_match` field**: Every close alert and journal event carries the match method used
3. **Mandatory trade persistence**: Live CLOSE/CLOSE_ALL now calls `force_close_sim_position()` to create a durable trade record before deletion
4. **Reconciliation events**: Positions that disappear from the exchange emit `RECONCILED_CLOSED` events instead of being silently removed
5. **Audit tools**: `check_event_consistency.py` can detect any regression
