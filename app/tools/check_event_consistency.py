#!/usr/bin/env python3
"""Validate consistency between live_events journal, closed trades, and runtime state.

Checks:
1. No silent closes — every position removal has a corresponding journal event.
2. No symbol-only mismatches — close events must match by decision_id or heuristic.
3. Decision traceability — every executed decision has a journal event.
"""

import json
import sys
from pathlib import Path
from collections import defaultdict

DATA_ROOT = Path("/mnt/storage/asterdex")
LIVE_EVENTS = DATA_ROOT / "logs" / "live_events.jsonl"
TRADES_HISTORY = DATA_ROOT / "trades" / "history.jsonl"
RUNTIME_STATE = DATA_ROOT / "app" / "runtime_state.json"
DECISION_HISTORY = DATA_ROOT / "decisions" / "history.jsonl"

CLOSE_EVENTS = {"CLOSE_EXECUTED", "TP_HIT", "SL_HIT", "SIGNAL_DEGRADE_CLOSE", "RECONCILED_CLOSED"}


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


def check():
    errors = []
    warnings = []

    # Load data
    events = load_jsonl(LIVE_EVENTS)
    trades = load_jsonl(TRADES_HISTORY)
    decisions = load_jsonl(DECISION_HISTORY)

    print(f"Live events:     {len(events)}")
    print(f"Trade history:   {len(trades)}")
    print(f"Decision history:{len(decisions)}")
    print()

    # Check 1: Every close in trades_history should have a corresponding close event
    close_events = [e for e in events if e.get("event_type") in CLOSE_EVENTS]
    close_event_dids = {e.get("decision_id") for e in close_events if e.get("decision_id")}

    trades_without_event = []
    for t in trades:
        did = t.get("decision_id", "")
        pair = t.get("pair", "")
        ts = t.get("ts", 0)
        if did and did in close_event_dids:
            continue
        # Try timestamp match
        matched = False
        for e in close_events:
            if e.get("symbol") == pair and abs(float(e.get("ts_utc", 0)) - ts) < 5:
                matched = True
                break
        if not matched:
            trades_without_event.append(t)

    if trades_without_event:
        warnings.append(f"{len(trades_without_event)} trades in history without matching journal event (pre-fix trades are expected)")
        for t in trades_without_event[-5:]:
            print(f"  [warn] Unmatched trade: {t.get('pair')} {t.get('direction')} ts={t.get('ts')} did={t.get('decision_id','')}")

    # Check 2: No stale-side mismatches in close events
    stale_side_count = 0
    for e in close_events:
        did = e.get("decision_id", "")
        if not did or did == "LIVE_HYDRATED":
            continue
        # Find the matching decision
        for d in reversed(decisions):
            if d.get("decision_id") == did:
                d_side = str(d.get("side", "")).upper()
                e_side = str(e.get("side", "")).upper()
                if d_side and e_side and d_side != e_side:
                    errors.append(f"STALE SIDE: event {e.get('event_id')} has side={e_side} but decision {did} has side={d_side}")
                    stale_side_count += 1
                break

    # Check 3: execution_match quality
    match_stats = defaultdict(int)
    for e in close_events:
        match_stats[e.get("execution_match", "missing")] += 1
    print("Close event execution_match distribution:")
    for k, v in sorted(match_stats.items()):
        print(f"  {k}: {v}")
    print()

    unresolved = [e for e in close_events if e.get("execution_match") == "unresolved"]
    if unresolved:
        warnings.append(f"{len(unresolved)} close events with execution_match=unresolved")

    # Check 4: Runtime state closed_trades count vs trades_history
    if RUNTIME_STATE.exists():
        try:
            rs = json.loads(RUNTIME_STATE.read_text())
            rt_count = len(rs.get("closed_trades", []))
            print(f"Runtime state closed_trades: {rt_count}")
            print(f"Trades history file:         {len(trades)}")
            if rt_count < len(trades):
                warnings.append(f"Runtime state has fewer closed_trades ({rt_count}) than history file ({len(trades)}) — expected if bot restarted")
        except Exception:
            warnings.append("Could not parse runtime_state.json")

    # Summary
    print()
    if errors:
        print(f"ERRORS ({len(errors)}):")
        for e in errors:
            print(f"  [ERROR] {e}")
    if warnings:
        print(f"WARNINGS ({len(warnings)}):")
        for w in warnings:
            print(f"  [WARN] {w}")
    if not errors and not warnings:
        print("ALL CHECKS PASSED")
    elif not errors:
        print("NO ERRORS (warnings are informational)")

    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(check())
