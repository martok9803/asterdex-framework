#!/usr/bin/env python3
"""
Example strategy: EMA crossover + RSI filter.

This is a minimal demonstration strategy for the AsterDex Trading Framework.
Replace the scoring logic in `open_candidate()` with your own signals.

The framework handles everything else: position lifecycle, risk management,
SL/TP ratcheting, partial closes, regime gates, and execution.
"""
from __future__ import annotations

import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

BUNDLE = Path('/mnt/storage/asterdex/context/llm_bundle.json')
DECISION = Path('/mnt/storage/asterdex/decision.json')
DECISIONS_H = Path('/mnt/storage/asterdex/decisions/history.jsonl')
REASONING_H = Path('/mnt/storage/asterdex/decisions/reasoning.jsonl')
TRADES_H = Path('/mnt/storage/asterdex/trades/history.jsonl')
TIMING_LOG = Path('/mnt/storage/asterdex/decisions/timing_blocks.jsonl')

SYMS = ('SOL', 'ETH', 'XRP', 'BNB')
MAX_OPEN_POSITIONS = 3
COOLDOWN_SEC = 300
LOOP_SEC = 6
STRATEGY = 'EXAMPLE_EMA_RSI'


def _read_tail_lines(path: Path, n: int) -> list[str]:
    """Read last *n* raw lines using bounded memory (seek from end)."""
    try:
        size = path.stat().st_size
    except Exception:
        return []
    if size == 0:
        return []
    if size <= 256 * 1024:
        try:
            return path.read_text(encoding='utf-8', errors='ignore').splitlines()
        except Exception:
            return []
    chunk = max(8192, n * 512)
    try:
        with open(path, 'rb') as f:
            f.seek(0, 2)
            end = f.tell()
            pos = max(0, end - chunk)
            while True:
                f.seek(pos)
                raw = f.read(end - pos)
                lines = raw.decode('utf-8', errors='ignore').splitlines()
                if pos > 0:
                    lines = lines[1:]
                if len(lines) >= n or pos == 0:
                    break
                chunk *= 2
                pos = max(0, end - chunk)
        return lines
    except Exception:
        return []


def tail_jsonl(path: Path, n: int) -> list[dict]:
    if not path.exists():
        return []
    lines = _read_tail_lines(path, n)
    out = []
    for ln in lines[-n:]:
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def last_action_age(decisions: list[dict], sym: str, now: float) -> float:
    for row in reversed(decisions):
        d = row.get('decision', row)
        if str(d.get('symbol', '')).upper() == sym and d.get('created_at'):
            return max(0.0, now - float(d.get('created_at')))
    return 1e9


def last_trade_was_sl(trades: list[dict], sym: str) -> bool:
    for t in reversed(trades):
        if str(t.get('pair', '')).upper() == sym:
            return str(t.get('result', '')).upper() == 'SL'
    return False


def count_recent_degrades(decisions: list[dict], now: float, window_sec: float = 1800) -> int:
    count = 0
    for row in reversed(decisions):
        d = row.get('decision', row)
        ts = float(d.get('created_at', 0) or 0)
        if ts <= 0 or (now - ts) > window_sec:
            continue
        if str(d.get('action', '')).upper() == 'CLOSE' and 'SIGNAL_DEGRADE' in str(d.get('reason', '')):
            count += 1
    return count


# ---------------------------------------------------------------------------
# EXAMPLE STRATEGY — Replace this with your own scoring logic
# ---------------------------------------------------------------------------

def open_candidate(sym: str, m: dict, f1: dict, f5: dict, now: float,
                   decisions: list[dict], trades: list[dict],
                   equity: float, avail: float, regime: str = 'RANGE',
                   degrade_boost: float = 0.0) -> dict:
    """
    Score a symbol for entry using a simple EMA crossover + RSI filter.

    This is a DEMO strategy. In production, you'd replace the scoring
    section below with your own signals (orderflow, ML model, etc.).

    The framework provides `m` (market snapshot with derived indicators),
    `f1`/`f5` (1m/5m flow rollups), and `regime` (market regime label).
    """
    d = m.get('derived', {})
    price = float(m.get('price', 0.0) or 0.0)
    atr_micro = float(d.get('atr_micro', 0.0) or 0.0)
    atr_macro = float(d.get('atr_macro', atr_micro) or atr_micro)

    if price <= 0 or atr_micro <= 0:
        return {'action': 'HOLD', 'symbol': sym, 'side': 'LONG',
                'confidence': 0.62, 'reason': 'HOLD: missing price/ATR'}

    atr = max(atr_micro, atr_macro * 0.6)

    age = last_action_age(decisions, sym, now)
    if age < COOLDOWN_SEC:
        return {'action': 'HOLD', 'symbol': sym, 'side': 'LONG',
                'confidence': 0.62,
                'reason': f'HOLD: cooldown {age:.0f}s < {COOLDOWN_SEC}s'}

    # ── Example scoring: EMA crossover + RSI ──────────────────────────
    # Replace this block with your own strategy logic.
    ema50 = float(d.get('ema_50', 0.0) or 0.0)
    ema200 = float(d.get('ema_200', 0.0) or 0.0)
    rsi = float(d.get('rsi_14', 50.0) or 50.0)

    long_score = 0.0
    short_score = 0.0

    # EMA crossover: price above EMA-50 above EMA-200 = bullish
    if ema50 > 0 and ema200 > 0:
        if price > ema50 > ema200:
            long_score += 0.40
        elif price < ema50 < ema200:
            short_score += 0.40

    # RSI filter: avoid exhausted entries
    if rsi > 70:
        long_score -= 0.15
        short_score += 0.10
    elif rsi < 30:
        short_score -= 0.15
        long_score += 0.10

    # ── End of example scoring ────────────────────────────────────────

    # Anti-chop: require aligned delta after SL
    if last_trade_was_sl(trades, sym):
        delta1 = float(f1.get('delta', 0.0) or 0.0)
        delta5 = float(f5.get('delta', 0.0) or 0.0)
        if not ((delta1 > 0 and delta5 > 0) or (delta1 < 0 and delta5 < 0)):
            return {'action': 'HOLD', 'symbol': sym, 'side': 'LONG',
                    'confidence': 0.64,
                    'reason': 'HOLD: anti-chop after SL'}

    side = 'LONG' if long_score >= short_score else 'SHORT'
    score = max(long_score, short_score)
    conf = clamp(0.62 + score * 0.18, 0.62, 0.90)

    # Regime-adjusted confidence threshold
    if regime in ('STRONG_TREND_UP', 'STRONG_TREND_DOWN'):
        min_conf = 0.64
    elif regime == 'RANGE':
        min_conf = 0.68
    else:
        min_conf = 0.66

    effective_min_conf = min_conf + degrade_boost
    if conf < effective_min_conf:
        return {'action': 'HOLD', 'symbol': sym, 'side': side,
                'confidence': round(conf, 2),
                'reason': f'HOLD: confidence {conf:.2f} < {effective_min_conf:.2f} (regime={regime})'}

    # ATR-based SL/TP
    sl_mult = 2.6
    tp_mult = max(3.6, sl_mult * 1.8)

    if side == 'LONG':
        sl = price - atr * sl_mult
        tp = price + atr * tp_mult
    else:
        sl = price + atr * sl_mult
        tp = price - atr * tp_mult

    rr = abs(tp - price) / max(abs(price - sl), 1e-9)
    if rr < 1.8:
        return {'action': 'HOLD', 'symbol': sym, 'side': side,
                'confidence': round(conf, 2),
                'reason': f'HOLD: RR {rr:.2f} < 1.80'}

    # Margin check
    margin_pct = 0.10 if conf < 0.70 else (0.12 if conf < 0.80 else 0.15)
    req_margin = equity * margin_pct
    if req_margin > avail:
        return {'action': 'HOLD', 'symbol': sym, 'side': side,
                'confidence': round(conf, 2),
                'reason': f'HOLD: margin {req_margin:.2f} > available {avail:.2f}'}

    # Regime-adjusted leverage
    if regime in ('STRONG_TREND_UP', 'STRONG_TREND_DOWN'):
        lev = 8
    elif regime == 'RANGE':
        lev = 5
    elif regime == 'HIGH_VOL_BREAKOUT':
        lev = 4
    else:
        lev = 6

    reason = (
        f"OPEN: score={score:.3f}, conf={conf:.2f}, rr={rr:.2f}, "
        f"atr={atr:.6f}, regime={regime}"
    )
    return {
        'action': 'OPEN', 'symbol': sym, 'side': side,
        'entry': round(price, 8), 'take_profit': round(tp, 8),
        'stop_loss': round(sl, 8),
        'leverage': int(max(5, lev)), 'risk_pct': round(margin_pct, 3),
        'confidence': round(conf, 2), 'score': round(score, 4),
        'regime': regime, 'reason': reason,
    }


def decide_cycle(bundle: dict) -> tuple[list[dict], dict | None]:
    """
    Main decision loop. Evaluates all symbols and returns:
    - assessments: per-symbol reasoning (logged to reasoning.jsonl)
    - chosen: best action to execute (or None)

    Priority: CLOSE > PARTIAL_CLOSE > ADJUST_SL > OPEN
    """
    now = time.time()
    integrity = bundle.get('integrity', {})
    bts = float(bundle.get('bundle_ts', 0.0) or 0.0)
    age = now - bts if bts > 0 else 1e9
    market = bundle.get('market_now', {}).get('by_symbol', {})
    flow = bundle.get('flow_rollups', {}).get('by_symbol', {})
    pos = bundle.get('positions', {}).get('by_symbol', {})
    acct = bundle.get('account', {})
    equity = float(acct.get('equity', 0.0) or 0.0)
    avail = float(acct.get('available_margin', 0.0) or 0.0)

    decisions_hist = tail_jsonl(DECISIONS_H, 50)
    trades_hist = tail_jsonl(TRADES_H, 50)
    regime_by_sym: dict = (bundle.get('regime') or {}).get('symbols') or {}

    # Adaptive churn gate
    degrade_count_30m = count_recent_degrades(decisions_hist, now, 1800)
    CHURN_GATE_STEPS = ((2, 0.03), (3, 0.06), (4, 0.09))
    degrade_boost = 0.0
    for threshold, boost in reversed(CHURN_GATE_STEPS):
        if degrade_count_30m >= threshold:
            degrade_boost = boost
            break

    assessments: list[dict] = []

    if age > 30:
        for sym in SYMS:
            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                'reason': f'HOLD: stale bundle age={age:.1f}s'})
        return assessments, None

    if not integrity.get('bundle_ok', False):
        for sym in SYMS:
            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                'reason': 'HOLD: bundle_ok=false'})
        return assessments, None

    best_open = None
    best_close = None
    best_adjust_sl = None
    best_partial_close = None

    open_count = sum(
        1 for p_check in pos.values()
        if isinstance(p_check, dict) and p_check.get('in_position')
    )

    for sym in SYMS:
        m = market.get(sym, {})
        if not m:
            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                'reason': 'HOLD: missing symbol in bundle'})
            continue

        sym_regime = str((regime_by_sym.get(sym) or {}).get('regime', 'RANGE') or 'RANGE')
        price = float(m.get('price', 0.0) or 0.0)
        p = pos.get(sym)

        # ── Position management (framework-provided) ──────────────────
        if isinstance(p, dict) and p.get('in_position'):
            side = str(p.get('side', 'LONG')).upper()
            sl = float(p.get('sl', 0.0) or 0.0)
            tp = float(p.get('tp', 0.0) or 0.0)

            # Check TP/SL hit
            if sl > 0 and tp > 0:
                if side == 'LONG':
                    hit = price <= sl or price >= tp
                else:
                    hit = price >= sl or price <= tp
            else:
                hit = False

            if hit:
                cand = {
                    'action': 'CLOSE', 'symbol': sym, 'side': side,
                    'entry': float(p.get('entry', price) or price),
                    'take_profit': tp, 'stop_loss': sl,
                    'leverage': int(p.get('leverage', 5) or 5),
                    'risk_pct': 0.0, 'confidence': 0.90,
                    'reason': f"CLOSE: {side} tp/sl hit, price={price:.6f}",
                }
                assessments.append({'ts': now, **cand})
                if best_close is None:
                    best_close = cand
            else:
                d_pos = m.get('derived', {})
                entry_p = float(p.get('entry', 0.0) or 0.0)

                # Infer original SL distance from TP
                if side == 'LONG':
                    tp_dist = max(tp - entry_p, 0.0)
                else:
                    tp_dist = max(entry_p - tp, 0.0)
                sl_dist_orig = (tp_dist / 1.8) if tp_dist > 0 else max(abs(entry_p - sl), 1e-9)
                buffer = sl_dist_orig * 0.05

                # Stepped SL ratchet + TP1 partial close
                adjust_cand = None
                tp1_done = bool(p.get('tp1_done', False))
                current_sl_step = int(p.get('sl_step', 0) or 0)

                if entry_p > 0 and sl > 0 and sl_dist_orig > 0:
                    if side == 'LONG':
                        favorable_move = price - entry_p
                    else:
                        favorable_move = entry_p - price

                    _EPS = 1e-9
                    if favorable_move >= sl_dist_orig * 2.0 - _EPS:
                        target_step = 4
                    elif favorable_move >= sl_dist_orig * 1.5 - _EPS:
                        target_step = 3
                    elif favorable_move >= sl_dist_orig * 1.0 - _EPS:
                        target_step = 2
                    elif favorable_move >= sl_dist_orig * 0.5 - _EPS:
                        target_step = 1
                    else:
                        target_step = 0

                    new_sl = None
                    if target_step >= 4:
                        if side == 'LONG':
                            new_sl = round(price - sl_dist_orig * 0.40, 8)
                        else:
                            new_sl = round(price + sl_dist_orig * 0.40, 8)
                    elif target_step >= 3:
                        if side == 'LONG':
                            new_sl = round(price - sl_dist_orig * 0.50, 8)
                        else:
                            new_sl = round(price + sl_dist_orig * 0.50, 8)
                    elif target_step >= 2:
                        if side == 'LONG':
                            new_sl = round(entry_p + buffer, 8)
                        else:
                            new_sl = round(entry_p - buffer, 8)
                    elif target_step >= 1:
                        if side == 'LONG':
                            new_sl = round(entry_p - sl_dist_orig * 0.5, 8)
                        else:
                            new_sl = round(entry_p + sl_dist_orig * 0.5, 8)

                    # TP1 partial close at step 2
                    if target_step >= 2 and not tp1_done:
                        if side == 'LONG':
                            be_sl = round(entry_p + buffer, 8)
                        else:
                            be_sl = round(entry_p - buffer, 8)
                        adjust_cand = {
                            'action': 'PARTIAL_CLOSE', 'symbol': sym, 'side': side,
                            'close_pct': 0.5, 'new_sl': be_sl, 'new_sl_step': 2,
                            'confidence': 0.90,
                            'reason': f'TP1 {sym} {side}: partial close 50%, SL -> {be_sl:.6f}',
                        }
                    elif new_sl is not None:
                        sl_improves = (
                            (side == 'LONG' and new_sl > sl) or
                            (side == 'SHORT' and new_sl < sl)
                        )
                        if sl_improves:
                            adjust_cand = {
                                'action': 'ADJUST_SL', 'symbol': sym, 'side': side,
                                'new_sl': new_sl, 'new_sl_step': target_step,
                                'confidence': 0.90,
                                'reason': f'RATCHET_STEP{target_step} {sym} {side}: SL {sl:.6f} -> {new_sl:.6f}',
                            }

                if adjust_cand:
                    assessments.append({'ts': now, **adjust_cand})
                    if adjust_cand.get('action') == 'PARTIAL_CLOSE':
                        if best_partial_close is None:
                            best_partial_close = adjust_cand
                    else:
                        if best_adjust_sl is None:
                            best_adjust_sl = adjust_cand
                else:
                    # Signal degradation exit
                    pos_age = float(p.get('age_sec', 0.0) or 0.0)
                    unrealised_usd = float(p.get('running_pnl_usd', 0.0) or 0.0)
                    unrealised_pct = (unrealised_usd / max(equity, 1.0)) * 100.0

                    if pos_age >= 120 and unrealised_pct < 0.5:
                        trend_micro_h = float(d_pos.get('trend_micro', 0.0) or 0.0)
                        ema50_h = float(d_pos.get('ema_50', 0.0) or 0.0)
                        f5_h = (flow.get(sym, {}) or {}).get('5m', {})
                        delta_5m_h = float(f5_h.get('delta', 0.0) or 0.0)
                        tm_norm = clamp(trend_micro_h / 10.0, -1.0, 1.0)

                        hold_score = 0.0
                        if side == 'LONG':
                            hold_score += 0.25 * tm_norm
                            hold_score += 0.20 if delta_5m_h > 0 else (-0.20 if delta_5m_h < 0 else 0.0)
                            hold_score += 0.15 if price > ema50_h else -0.15
                        else:
                            hold_score -= 0.25 * tm_norm
                            hold_score += 0.20 if delta_5m_h < 0 else (-0.20 if delta_5m_h > 0 else 0.0)
                            hold_score += 0.15 if price < ema50_h else -0.15

                        if hold_score <= -0.25:
                            degrade_cand = {
                                'action': 'CLOSE', 'symbol': sym, 'side': side,
                                'entry': entry_p, 'take_profit': tp, 'stop_loss': sl,
                                'leverage': int(p.get('leverage', 5) or 5),
                                'risk_pct': 0.0, 'confidence': 0.90,
                                'reason': f"SIGNAL_DEGRADE {sym} {side}: hold_score={hold_score:.3f}",
                            }
                            assessments.append({'ts': now, **degrade_cand})
                            if best_close is None:
                                best_close = degrade_cand
                        else:
                            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                                'side': side,
                                                'reason': f"HOLD: in-position {side}, hold_score={hold_score:.3f}"})
                    else:
                        assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                            'side': side,
                                            'reason': f"HOLD: in-position {side}, price={price:.6f}"})
            continue

        # Skip HIGH_VOL_BREAKOUT
        if sym_regime == 'HIGH_VOL_BREAKOUT':
            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                'reason': 'HOLD: HIGH_VOL_BREAKOUT regime'})
            continue

        # Max positions
        if open_count >= MAX_OPEN_POSITIONS:
            assessments.append({'ts': now, 'symbol': sym, 'action': 'HOLD',
                                'reason': f'HOLD: max {MAX_OPEN_POSITIONS} positions open'})
            continue

        f1 = (flow.get(sym, {}) or {}).get('1m', {})
        f5 = (flow.get(sym, {}) or {}).get('5m', {})
        cand = open_candidate(sym, m, f1, f5, now, decisions_hist, trades_hist,
                              equity, avail, sym_regime, degrade_boost=degrade_boost)
        assessments.append({'ts': now, **cand})
        if cand.get('action') == 'OPEN' and (best_open is None or cand.get('score', -1e9) > best_open.get('score', -1e9)):
            best_open = cand

    # Priority: close > partial_close > adjust_sl > open
    chosen = best_close if best_close is not None else (
        best_partial_close if best_partial_close is not None else (
            best_adjust_sl if best_adjust_sl is not None else best_open
        )
    )
    if chosen:
        chosen = dict(chosen)
        chosen['decision_id'] = f"rule-{int(now*1000)}-{random.randint(1000,9999)}"
        chosen['created_at'] = now
        chosen['strategy'] = STRATEGY
        chosen['consumed'] = False
    return assessments, chosen


def main() -> None:
    print('rule_engine started')
    last_bundle_ts = 0.0
    while True:
        try:
            if not BUNDLE.exists():
                time.sleep(LOOP_SEC)
                continue
            bundle = json.loads(BUNDLE.read_text(encoding='utf-8'))
            bts = float(bundle.get('bundle_ts', 0.0) or 0.0)
            if bts <= last_bundle_ts:
                time.sleep(LOOP_SEC)
                continue
            last_bundle_ts = bts

            assessments, chosen = decide_cycle(bundle)

            with REASONING_H.open('a', encoding='utf-8') as f:
                for row in assessments:
                    f.write(json.dumps(row, separators=(',', ':')) + '\n')

            if chosen:
                DECISION.write_text(json.dumps(chosen, indent=2), encoding='utf-8')
                with DECISIONS_H.open('a', encoding='utf-8') as f:
                    f.write(json.dumps(chosen, separators=(',', ':')) + '\n')
                print(f"{int(time.time())} chosen={chosen['action']} {chosen['symbol']} {chosen['side']} conf={chosen['confidence']}")
            else:
                print(f"{int(time.time())} chosen=NONE")
        except Exception as e:
            print(f"rule_engine error: {type(e).__name__}: {e}")
        time.sleep(LOOP_SEC)


if __name__ == '__main__':
    main()
