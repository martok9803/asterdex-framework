#!/usr/bin/env python3
"""Daily churn report from bot journals.

Usage:
    python tools/hype_churn_report.py                   # today, all symbols
    python tools/hype_churn_report.py HYPE               # today, HYPE only
    python tools/hype_churn_report.py HYPE 2026-03-01    # specific date
    python tools/hype_churn_report.py --all 2026-03-01   # all symbols, specific date

Verdict:
    HEALTHY     - <3 cycles/day, median hold >30min, <20% churn share
    BORDERLINE  - 3-6 cycles/day, or median hold 10-30min, or 20-40% churn share
    CHURN       - >6 cycles/day, or median hold <10min, or >40% churn share
"""

import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from collections import defaultdict

DATA_ROOT = Path("/mnt/storage/asterdex")
DECISIONS_HISTORY = DATA_ROOT / "decisions" / "history.jsonl"
ENTRIES_LOG = DATA_ROOT / "trades" / "entries.jsonl"
TRADES_HISTORY = DATA_ROOT / "trades" / "history.jsonl"
LIVE_EVENTS = DATA_ROOT / "logs" / "live_events.jsonl"

CHURN_HOLD_THRESHOLD = 600  # cycles < 10min = churn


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


def get_cycles(decisions: list[dict], symbol: str, day_start: float, day_end: float) -> list[dict]:
    """Extract OPEN->CLOSE cycles for a symbol in a day window."""
    sym_exec = sorted(
        [d for d in decisions
         if str(d.get("symbol", "")).upper() == symbol
         and d.get("_executed")
         and d.get("action") in ("OPEN", "CLOSE", "CLOSE_ALL")],
        key=lambda x: float(x.get("created_at", 0) or 0),
    )

    cycles = []
    current_open = None
    for d in sym_exec:
        ts = float(d.get("created_at", 0) or 0)
        if ts < day_start or ts > day_end:
            if d.get("action") == "OPEN":
                current_open = d  # track opens from previous day that close today
            continue

        if d.get("action") == "OPEN":
            current_open = d
        elif d.get("action") in ("CLOSE", "CLOSE_ALL") and current_open:
            open_ts = float(current_open.get("created_at", 0) or 0)
            close_ts = float(d.get("created_at", 0) or 0)
            hold_s = close_ts - open_ts
            cycles.append({
                "symbol": symbol,
                "side": current_open.get("side", "?"),
                "open_ts": open_ts,
                "close_ts": close_ts,
                "hold_s": hold_s,
                "conf_open": float(current_open.get("confidence", 0) or 0),
                "reason": str(d.get("reason", ""))[:80],
                "is_churn": hold_s < CHURN_HOLD_THRESHOLD,
                "open_did": current_open.get("decision_id", ""),
                "close_did": d.get("decision_id", ""),
            })
            current_open = None

    return cycles


def verdict(cycles: list[dict]) -> str:
    if not cycles:
        return "HEALTHY"
    churn = [c for c in cycles if c["is_churn"]]
    churn_pct = len(churn) / len(cycles) * 100
    holds = sorted([c["hold_s"] for c in cycles])
    median_hold = holds[len(holds) // 2]

    if len(cycles) > 6 or median_hold < 600 or churn_pct > 40:
        return "CHURN"
    if len(cycles) > 3 or median_hold < 1800 or churn_pct > 20:
        return "BORDERLINE"
    return "HEALTHY"


def fmt_ts(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%H:%M:%S")


def main():
    # Parse args
    symbol_filter = None
    date_str = None
    all_symbols = False

    for arg in sys.argv[1:]:
        if arg == "--all":
            all_symbols = True
        elif len(arg) <= 5 and arg.isalpha():
            symbol_filter = arg.upper()
        elif "-" in arg:
            date_str = arg

    if date_str:
        day = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    else:
        day = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    day_start = day.timestamp()
    day_end = (day + timedelta(days=1)).timestamp()

    decisions = load_jsonl(DECISIONS_HISTORY)
    entries = load_jsonl(ENTRIES_LOG)

    if symbol_filter:
        symbols = [symbol_filter]
    elif all_symbols:
        symbols = sorted({str(d.get("symbol", "")).upper() for d in decisions if d.get("symbol")})
    else:
        symbols = ["SOL", "ETH", "XRP", "BTC", "BNB", "HYPE"]

    print(f"=== Daily Churn Report: {day.strftime('%Y-%m-%d')} ===")
    print(f"Symbols: {', '.join(symbols)}")
    print()

    overall_verdict = "HEALTHY"

    for sym in symbols:
        cycles = get_cycles(decisions, sym, day_start, day_end)
        sym_entries = [e for e in entries if e.get("sym") == sym
                       and day_start <= e.get("ts", 0) <= day_end]

        churn = [c for c in cycles if c["is_churn"]]
        normal = [c for c in cycles if not c["is_churn"]]
        v = verdict(cycles)

        if v == "CHURN":
            overall_verdict = "CHURN"
        elif v == "BORDERLINE" and overall_verdict != "CHURN":
            overall_verdict = "BORDERLINE"

        holds = [c["hold_s"] for c in cycles]
        median_hold = sorted(holds)[len(holds) // 2] if holds else 0
        churn_pct = len(churn) / max(len(cycles), 1) * 100

        print(f"--- {sym} [{v}] ---")
        print(f"  Cycles: {len(cycles)} (churn: {len(churn)}, normal: {len(normal)})")
        print(f"  Entry fills: {len(sym_entries)}")
        print(f"  Median hold: {median_hold:.0f}s ({median_hold/60:.1f}min)")
        print(f"  Churn share: {churn_pct:.0f}%")

        if cycles:
            confs = [c["conf_open"] for c in cycles]
            print(f"  Confidence range: {min(confs):.2f} - {max(confs):.2f} (avg {sum(confs)/len(confs):.3f})")

            # Estimated fee damage from churn
            est_notional = 155  # rough average
            fee_per_cycle = est_notional * 0.00035 * 2
            churn_fees = len(churn) * fee_per_cycle
            total_fees = len(cycles) * fee_per_cycle
            print(f"  Est. fees total: ${total_fees:.2f} (churn: ${churn_fees:.2f})")

        if churn:
            holds_str = ", ".join(f"{c['hold_s']:.0f}s" for c in churn[:8])
            if len(churn) > 8:
                holds_str += "..."
            print(f"  Churn cycle holds: {holds_str}")

        print()

    print(f"{'='*50}")
    print(f"OVERALL VERDICT: {overall_verdict}")
    print(f"{'='*50}")

    return 0 if overall_verdict == "HEALTHY" else (1 if overall_verdict == "BORDERLINE" else 2)


if __name__ == "__main__":
    sys.exit(main())
