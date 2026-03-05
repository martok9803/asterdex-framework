#!/usr/bin/env python3
"""Replay a position's lifecycle: decisions, executions, adjustments, close events.

Usage:
    python tools/replay_position.py HYPE 2026-03-01T09:29 2026-03-01T09:35
    python tools/replay_position.py SOL  # all events for SOL
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

DATA_ROOT = Path("/mnt/storage/asterdex")
LIVE_EVENTS = DATA_ROOT / "logs" / "live_events.jsonl"
TRADES_HISTORY = DATA_ROOT / "trades" / "history.jsonl"
DECISION_HISTORY = DATA_ROOT / "decisions" / "history.jsonl"
ENTRIES_LOG = DATA_ROOT / "trades" / "entries.jsonl"
CLOSES_LOG = DATA_ROOT / "trades" / "closes.jsonl"
ADJUST_LOG = DATA_ROOT / "trades" / "adjustments.jsonl"


def load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for ln in path.read_text(errors="ignore").splitlines():
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            continue
    return out


def parse_ts(s: str) -> float:
    """Parse ISO-ish timestamp to epoch."""
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            continue
    return float(s)


def ts_iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def main():
    if len(sys.argv) < 2:
        print("Usage: replay_position.py SYMBOL [start_time] [end_time]")
        sys.exit(1)

    symbol = sys.argv[1].upper()
    t_start = parse_ts(sys.argv[2]) if len(sys.argv) > 2 else 0.0
    t_end = parse_ts(sys.argv[3]) if len(sys.argv) > 3 else float("inf")

    timeline = []

    # Live events journal
    for e in load_jsonl(LIVE_EVENTS):
        if e.get("symbol") != symbol:
            continue
        ts = float(e.get("ts_utc", 0))
        if t_start <= ts <= t_end:
            timeline.append((ts, "EVENT", e.get("event_type", "?"), e))

    # Decision history
    for d in load_jsonl(DECISION_HISTORY):
        sym = str(d.get("symbol", "")).upper()
        if sym != symbol:
            continue
        ts = float(d.get("created_at", 0) or 0)
        if t_start <= ts <= t_end:
            action = d.get("action", "?")
            timeline.append((ts, "DECISION", action, d))

    # Entry log
    for e in load_jsonl(ENTRIES_LOG):
        if str(e.get("sym", "")).upper() != symbol:
            continue
        ts = float(e.get("ts", 0))
        if t_start <= ts <= t_end:
            timeline.append((ts, "ENTRY_LOG", e.get("side", "?"), e))

    # Close log
    for c in load_jsonl(CLOSES_LOG):
        if str(c.get("sym", "")).upper() != symbol:
            continue
        ts = float(c.get("ts", 0))
        if t_start <= ts <= t_end:
            timeline.append((ts, "CLOSE_LOG", c.get("reason", "?"), c))

    # Adjustment log
    for a in load_jsonl(ADJUST_LOG):
        if str(a.get("sym", "")).upper() != symbol:
            continue
        ts = float(a.get("ts", 0))
        if t_start <= ts <= t_end:
            timeline.append((ts, "ADJUST_LOG", a.get("type", "?"), a))

    # Trade history
    for t in load_jsonl(TRADES_HISTORY):
        if str(t.get("pair", "")).upper() != symbol:
            continue
        ts = float(t.get("ts", 0))
        if t_start <= ts <= t_end:
            timeline.append((ts, "TRADE", t.get("result", "?"), t))

    timeline.sort(key=lambda x: x[0])

    if not timeline:
        print(f"No events found for {symbol} in window [{t_start}, {t_end}]")
        sys.exit(0)

    print(f"=== {symbol} Timeline ({len(timeline)} events) ===")
    print(f"Window: {ts_iso(t_start) if t_start > 0 else 'all'} to {ts_iso(t_end) if t_end < float('inf') else 'all'}")
    print()

    for ts, source, label, data in timeline:
        ts_str = ts_iso(ts)
        # Compact summary per source
        if source == "EVENT":
            did = data.get("decision_id", "-")
            side = data.get("side", "?")
            entry = data.get("entry", 0)
            exit_p = data.get("exit", 0)
            pnl = data.get("pnl_net", 0)
            match = data.get("execution_match", "?")
            print(f"  {ts_str} | {source:12} | {label:24} | {side} entry={entry} exit={exit_p} pnl={pnl:.4f} match={match} did={did}")
        elif source == "DECISION":
            did = data.get("decision_id", "-")
            side = data.get("side", "?")
            conf = data.get("confidence", 0)
            executed = data.get("_executed", False)
            print(f"  {ts_str} | {source:12} | {label:24} | {side} conf={conf:.2f} executed={executed} did={did}")
        elif source == "TRADE":
            side = data.get("direction", "?")
            entry = data.get("entry", 0)
            exit_p = data.get("exit", 0)
            pnl = data.get("pnl_usd", 0)
            did = data.get("decision_id", "-")
            print(f"  {ts_str} | {source:12} | {label:24} | {side} entry={entry} exit={exit_p} pnl=${pnl:.2f} did={did}")
        elif source == "ENTRY_LOG":
            side = data.get("side", "?")
            fp = data.get("fp", 0)
            slip = data.get("slip_bps", 0)
            print(f"  {ts_str} | {source:12} | {label:24} | {side} fill={fp} slip={slip}bps")
        elif source == "CLOSE_LOG":
            side = data.get("side", "?")
            exit_p = data.get("exit", 0)
            pnl = data.get("pnl", 0)
            print(f"  {ts_str} | {source:12} | {label:24} | {side} exit={exit_p} pnl=${pnl:.2f}")
        elif source == "ADJUST_LOG":
            old_sl = data.get("old_sl", 0)
            new_sl = data.get("new_sl", 0)
            print(f"  {ts_str} | {source:12} | {label:24} | SL {old_sl} -> {new_sl}")
        else:
            print(f"  {ts_str} | {source:12} | {label:24} | {json.dumps(data, default=str)[:120]}")

    print()


if __name__ == "__main__":
    main()
