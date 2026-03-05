from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

from .candle_io import CANDLES_ROOT, load_candles

EPS = 1e-9
MICRO_CANDIDATES = ("5m", "15m", "30m")
MACRO_CANDIDATES = ("1h", "4h", "1d")


def _clip01(v: float) -> float:
    return max(0.0, min(1.0, v))


def _trend_score(candles: list[dict], steps: int = 10) -> int:
    cs = candles[-steps:]
    if len(cs) < 2:
        return 0
    s = 0
    for i in range(1, len(cs)):
        p, c = cs[i - 1], cs[i]
        # +1 HH, +1 HL, -1 LL, -1 LH (simple deterministic heuristic)
        if c["high"] > p["high"]:
            s += 1
        elif c["high"] < p["high"]:
            s -= 1
        if c["low"] > p["low"]:
            s += 1
        elif c["low"] < p["low"]:
            s -= 1
    return int(s)


def _ema(values: list[float], period: int) -> float:
    if not values:
        return 0.0
    alpha = 2.0 / (period + 1.0)
    e = float(values[0])
    for v in values[1:]:
        e = alpha * float(v) + (1.0 - alpha) * e
    return e


def _rsi(values: list[float], period: int = 14) -> float:
    if len(values) < period + 1:
        return 50.0
    gains = []
    losses = []
    for i in range(1, len(values)):
        d = float(values[i]) - float(values[i - 1])
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    avg_gain = mean(gains[-period:]) if gains else 0.0
    avg_loss = mean(losses[-period:]) if losses else 0.0
    if avg_loss <= EPS:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _pick_tf(symbol: str, candidates: tuple[str, ...], n: int = 200) -> tuple[str, list[dict]]:
    best_tf = candidates[0]
    best_rows: list[dict] = []
    for tf in candidates:
        # Prefer non-forming candles; fallback to include forming if history is sparse.
        rows = load_candles(symbol, tf, n=n, include_forming=False)
        if len(rows) < 30:
            rows = load_candles(symbol, tf, n=n, include_forming=True)
        if len(rows) >= 30:
            return tf, rows
        if len(rows) > len(best_rows):
            best_tf, best_rows = tf, rows
    return best_tf, best_rows




def compute_vwap(candles: list[dict], n_candles: int) -> float:
    sel = candles[-max(1, n_candles):]
    cum_pv = 0.0
    cum_vol = 0.0
    for c in sel:
        high = float(c.get("high", 0.0) or 0.0)
        low = float(c.get("low", 0.0) or 0.0)
        close = float(c.get("close", 0.0) or 0.0)
        volume = float(c.get("volume", 0.0) or 0.0)
        if volume <= 0:
            volume = abs(float(c.get("buy_vol_delta", 0.0) or 0.0)) + abs(float(c.get("sell_vol_delta", 0.0) or 0.0))
        typical = (high + low + close) / 3.0
        cum_pv += typical * volume
        cum_vol += volume
    if cum_vol <= 0:
        # fallback to simple average typical price when no usable volume proxy exists
        if not sel:
            return 0.0
        return sum((float(c.get("high",0))+float(c.get("low",0))+float(c.get("close",0)))/3.0 for c in sel)/len(sel)
    return cum_pv / cum_vol

def _symbol_features(symbol: str) -> tuple[dict, bool]:
    micro_tf, micro = _pick_tf(symbol, MICRO_CANDIDATES)
    macro_tf, macro = _pick_tf(symbol, MACRO_CANDIDATES)
    candles_ok = len(micro) >= 30 and len(macro) >= 30

    if not micro or not macro:
        return {
            "micro_tf": micro_tf,
            "macro_tf": macro_tf,
            "notes": "insufficient candles",
        }, False

    price = float(micro[-1]["close"])

    minutes_per_candle = {'5m': 5, '15m': 15, '30m': 30}.get(micro_tf, 5)
    n_candles_4h = max(8, int(240 / minutes_per_candle))
    vwap = compute_vwap(micro, n_candles_4h)
    vwap_dist_pct = ((price - vwap) / vwap * 100.0) if vwap > 0 else 0.0

    atr_micro = mean([(c["high"] - c["low"]) for c in micro[-14:]]) if len(micro) >= 1 else 0.0
    atr_macro = mean([(c["high"] - c["low"]) for c in macro[-14:]]) if len(macro) >= 1 else 0.0

    closes_micro = [float(c["close"]) for c in micro]
    # Normalize EMA to a consistent ~250-minute window regardless of candle timeframe.
    # 5m → 50 candles, 15m → 17 candles, 30m → 8 candles — all cover ~250 real minutes.
    _minutes_per_candle = {'5m': 5, '15m': 15, '30m': 30}.get(micro_tf, 5)
    _n_ema = max(10, int(250 / _minutes_per_candle))
    ema_50 = _ema(closes_micro[-_n_ema:], _n_ema)  # key name kept for bundle compatibility
    ema_100 = _ema(closes_micro[-400:], 100)
    ema_200 = _ema(closes_micro[-600:], 200)
    rsi_14 = _rsi(closes_micro[-200:], 14)
    macd_fast = _ema(closes_micro[-300:], 12)
    macd_slow = _ema(closes_micro[-300:], 26)
    macd_line = macd_fast - macd_slow

    body_dom_micro = mean([
        abs(c["close"] - c["open"]) / max(c["high"] - c["low"], EPS) for c in micro[-10:]
    ]) if len(micro) >= 1 else 0.0

    trend_micro = _trend_score(micro, steps=10)
    trend_macro = _trend_score(macro, steps=10)

    c20 = micro[-20:] if len(micro) >= 20 else micro
    low20 = min([c["low"] for c in c20]) if c20 else price
    high20 = max([c["high"] for c in c20]) if c20 else price
    range_pos_20 = _clip01((price - low20) / max(high20 - low20, EPS))

    flow_window = micro[-12:] if len(micro) >= 12 else micro
    buy_sum = sum(c.get("buy_vol_delta", 0.0) for c in flow_window)
    sell_sum = sum(c.get("sell_vol_delta", 0.0) for c in flow_window)

    # Orderbook features from recent feed if present
    feed_path = Path("/mnt/storage/asterdex/context/recent_feed.jsonl")
    ob_rows = []
    if feed_path.exists():
        try:
            rows = [json.loads(x) for x in feed_path.read_text(encoding="utf-8", errors="ignore").splitlines() if x.strip()]
            ob_rows = [r for r in rows[-240:] if str(r.get("symbol", "")).upper() == symbol.upper()]
        except Exception:
            ob_rows = []
    ob_imb_vals = [float(r.get("orderbook_imbalance", 0.0) or 0.0) for r in ob_rows if isinstance(r, dict)]
    spread_vals = [float(r.get("spread_pct", 0.0) or 0.0) for r in ob_rows if isinstance(r, dict)]
    orderbook_imbalance = mean(ob_imb_vals[-20:]) if ob_imb_vals else 0.0
    spread_pct = mean(spread_vals[-20:]) if spread_vals else 0.0
    delta = buy_sum - sell_sum
    delta_abs = buy_sum + sell_sum
    price_change = float(flow_window[-1]["close"] - flow_window[0]["close"]) if len(flow_window) >= 2 else 0.0
    delta_efficiency = abs(price_change) / max(abs(delta), EPS)

    # Passive signal for future rounds: taker buy pressure ratio (0..1)
    # Prefer candle-level taker-buy fields when present; fallback to feed-derived buy/sell split.
    tb = 0.0
    tv = 0.0
    for c in flow_window:
        v = float(c.get("volume", 0.0) or 0.0)
        V = float(c.get("taker_buy_base_vol", 0.0) or 0.0)
        if v > 0 and V >= 0:
            tv += v
            tb += V
    if tv > 0:
        taker_buy_ratio = tb / tv
    else:
        taker_buy_ratio = buy_sum / max((buy_sum + sell_sum), EPS)

    oi_change = sum(c.get("oi_delta", 0.0) for c in flow_window)
    # minutes based on selected micro tf
    tf_minutes = 5 if micro_tf == "5m" else (15 if micro_tf == "15m" else (30 if micro_tf == "30m" else 5))
    window_minutes = max(1, tf_minutes * max(1, len(flow_window)))
    oi_slope = oi_change / window_minutes

    notes = []
    if body_dom_micro >= 0.55:
        notes.append("strong bodies")
    if abs(trend_micro) <= 1:
        notes.append("micro chop")
    if delta_efficiency < 1e-3:
        notes.append("flow absorption")

    feats = {
        "micro_tf": micro_tf,
        "macro_tf": macro_tf,
        "price": price,
        "vwap": round(float(vwap), 8),
        "vwap_dist_pct": round(float(vwap_dist_pct), 4),
        "atr_micro": atr_micro,
        "atr_macro": atr_macro,
        "ema_50": ema_50,
        "ema_100": ema_100,
        "ema_200": ema_200,
        "rsi_14": rsi_14,
        "macd_line": macd_line,
        "orderbook_imbalance": orderbook_imbalance,
        "spread_pct": spread_pct,
        "body_dom_micro": body_dom_micro,
        "trend_micro": trend_micro,
        "trend_macro": trend_macro,
        "range_pos_20": range_pos_20,
        "buy_sum": buy_sum,
        "sell_sum": sell_sum,
        "delta": delta,
        "delta_abs": delta_abs,
        "price_change": price_change,
        "delta_efficiency": delta_efficiency,
        "taker_buy_ratio": round(float(taker_buy_ratio), 4),
        "oi_change": oi_change,
        "oi_slope": oi_slope,
        "notes": ", ".join(notes) if notes else "balanced",
    }
    return feats, candles_ok


def generate_features_snapshot(out_path: Path) -> dict:
    symbols = []
    if CANDLES_ROOT.exists():
        symbols = sorted([p.name for p in CANDLES_ROOT.iterdir() if p.is_dir()])

    data = {
        "ts": time.time(),
        "iso": datetime.now(timezone.utc).isoformat(),
        "sources": {"candles_ok": True},
        "symbols": {},
    }

    all_ok = True
    for sym in symbols:
        feats, ok = _symbol_features(sym)
        data["symbols"][sym] = feats
        all_ok = all_ok and ok

    data["sources"]["candles_ok"] = bool(all_ok and len(symbols) > 0)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return data


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/mnt/storage/asterdex/context/features_snapshot.json")
    args = ap.parse_args()
    generate_features_snapshot(Path(args.out))


if __name__ == "__main__":
    main()
