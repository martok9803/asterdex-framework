#!/usr/bin/env python3
"""
Dune.com macro feed daemon.

Polls Dune Analytics for exchange net flows and stablecoin inflows,
writes a composite macro bias to context/macro_snapshot.json every 10 min.

Runs standalone alongside main.py and rule_engine.py.
"""
from __future__ import annotations

import json
import logging
import os
import statistics
import time
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[1] / '.env')
except Exception:
    pass

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('macro_feed')

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DUNE_API_KEY: str = os.getenv('DUNE_API_KEY', '')
POLL_SECONDS: int = 600                       # 10 min
MAX_CACHE_AGE: int = 7200                      # 2 h — re-execute query if cached results older
OUTPUT: Path = Path('/mnt/storage/asterdex/context/macro_snapshot.json')
HISTORY: Path = Path('/mnt/storage/asterdex/context/macro_history.jsonl')

# Candidate query IDs (user can swap in better ones).
# Tried in order; first one that returns usable data wins.
EXCHANGE_NETFLOW_QIDS: list[int] = [4144028, 3521153]
STABLECOIN_INFLOW_QIDS: list[int] = [3524878, 3556553]

DUNE_BASE = 'https://api.dune.com/api/v1'

# ---------------------------------------------------------------------------
# HTTP helpers (stdlib only — no requests dependency)
# ---------------------------------------------------------------------------
import urllib.request
import urllib.error


def _dune_get(path: str) -> dict | None:
    """GET from Dune API. Returns parsed JSON or None on error."""
    url = f'{DUNE_BASE}{path}'
    req = urllib.request.Request(url, headers={
        'X-Dune-API-Key': DUNE_API_KEY,
        'Accept': 'application/json',
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        log.warning('Dune GET %s → HTTP %s', path, e.code)
        return None
    except Exception as e:
        log.warning('Dune GET %s → %s: %s', path, type(e).__name__, e)
        return None


def _dune_post(path: str, body: dict | None = None) -> dict | None:
    """POST to Dune API. Returns parsed JSON or None on error."""
    url = f'{DUNE_BASE}{path}'
    data = json.dumps(body or {}).encode()
    req = urllib.request.Request(url, data=data, method='POST', headers={
        'X-Dune-API-Key': DUNE_API_KEY,
        'Content-Type': 'application/json',
        'Accept': 'application/json',
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        log.warning('Dune POST %s → HTTP %s', path, e.code)
        return None
    except Exception as e:
        log.warning('Dune POST %s → %s: %s', path, type(e).__name__, e)
        return None


# ---------------------------------------------------------------------------
# Dune query result fetching
# ---------------------------------------------------------------------------

def _results_age(data: dict) -> float:
    """Seconds since the cached result was generated, or inf if unknown."""
    ts = data.get('execution_ended_at') or data.get('submitted_at') or ''
    if not ts:
        return float('inf')
    try:
        from datetime import datetime, timezone
        # Dune timestamps: "2026-02-27T12:34:56.789Z"
        ts = ts.replace('Z', '+00:00')
        dt = datetime.fromisoformat(ts)
        return max(0.0, time.time() - dt.timestamp())
    except Exception:
        return float('inf')


def fetch_query(qids: list[int]) -> list[dict]:
    """Try each query ID; return rows from first successful one."""
    for qid in qids:
        # 1. Try cached results first (cheap)
        data = _dune_get(f'/query/{qid}/results')
        if data and data.get('result', {}).get('rows'):
            age = _results_age(data)
            if age < MAX_CACHE_AGE:
                log.info('Query %d: cached results (age %.0fs), %d rows', qid, age, len(data['result']['rows']))
                return data['result']['rows']
            # Stale cache — trigger re-execution
            log.info('Query %d: stale cache (%.0fs), executing fresh', qid, age)
            exec_resp = _dune_post(f'/query/{qid}/execute')
            if exec_resp:
                exec_id = exec_resp.get('execution_id', '')
                # Wait up to 120s for execution
                for _ in range(24):
                    time.sleep(5)
                    status = _dune_get(f'/execution/{exec_id}/status')
                    if not status:
                        break
                    state = status.get('state', '')
                    if state == 'QUERY_STATE_COMPLETED':
                        res = _dune_get(f'/execution/{exec_id}/results')
                        if res and res.get('result', {}).get('rows'):
                            return res['result']['rows']
                        break
                    if state in ('QUERY_STATE_FAILED', 'QUERY_STATE_CANCELLED', 'QUERY_STATE_EXPIRED'):
                        log.warning('Query %d exec %s → %s', qid, exec_id, state)
                        break
        elif data and data.get('result', {}).get('rows') is not None:
            # Query returned but 0 rows — try next candidate
            log.info('Query %d: 0 rows, trying next', qid)
        else:
            log.info('Query %d: no usable response, trying next', qid)
    return []


# ---------------------------------------------------------------------------
# Signal extraction
# ---------------------------------------------------------------------------

def _safe_float(row: dict, *keys: str) -> float:
    """Try multiple column name variants, return first parseable float."""
    for k in keys:
        v = row.get(k)
        if v is not None:
            try:
                return float(v)
            except (ValueError, TypeError):
                pass
    return 0.0


def extract_exchange_netflow(rows: list[dict]) -> dict:
    """Parse exchange net-flow rows into a signal dict."""
    if not rows:
        return {'signal': 'NEUTRAL', 'zscore': 0.0, 'total_netflow_usd_24h': 0.0}

    # Aggregate across rows (may be per-token or per-exchange)
    btc_nf = 0.0
    eth_nf = 0.0
    total_usd = 0.0
    daily_totals: list[float] = []

    for r in rows:
        nf = _safe_float(r, 'net_flow', 'netflow', 'net_flow_usd', 'amount', 'value')
        token = str(r.get('token', r.get('symbol', r.get('asset', '')))).upper()
        if token in ('BTC', 'WBTC'):
            btc_nf += nf
        elif token in ('ETH', 'WETH', 'STETH'):
            eth_nf += nf
        total_usd += nf
        daily_totals.append(nf)

    # Z-score vs rows (rough 7d baseline proxy)
    zscore = 0.0
    if len(daily_totals) >= 3:
        mu = statistics.mean(daily_totals)
        sd = statistics.stdev(daily_totals) if len(daily_totals) >= 3 else 1.0
        if sd > 0:
            zscore = round((daily_totals[-1] - mu) / sd, 2) if daily_totals else 0.0

    if total_usd < 0:
        signal = 'OUTFLOW'    # net outflow from exchanges → bullish
    elif total_usd > 0:
        signal = 'INFLOW'     # net inflow to exchanges → bearish
    else:
        signal = 'NEUTRAL'

    return {
        'btc_netflow_24h': round(btc_nf, 2),
        'eth_netflow_24h': round(eth_nf, 2),
        'total_netflow_usd_24h': round(total_usd, 2),
        'signal': signal,
        'zscore': zscore,
    }


def extract_stablecoin_inflow(rows: list[dict]) -> dict:
    """Parse stablecoin inflow rows into a signal dict."""
    if not rows:
        return {'signal': 'NEUTRAL', 'zscore': 0.0, 'total_inflow_usd_24h': 0.0, 'net_flow_usd_24h': 0.0}

    usdt_in = 0.0
    usdc_in = 0.0
    total_in = 0.0
    net_flow = 0.0
    daily_nets: list[float] = []

    for r in rows:
        inflow = _safe_float(r, 'inflow', 'inflow_usd', 'amount_in', 'value')
        outflow = _safe_float(r, 'outflow', 'outflow_usd', 'amount_out')
        nf = _safe_float(r, 'net_flow', 'net_flow_usd', 'netflow')
        if nf == 0.0 and (inflow != 0.0 or outflow != 0.0):
            nf = inflow - outflow
        token = str(r.get('token', r.get('symbol', r.get('asset', '')))).upper()
        if 'USDT' in token:
            usdt_in += inflow
        elif 'USDC' in token:
            usdc_in += inflow
        total_in += inflow
        net_flow += nf
        daily_nets.append(nf)

    zscore = 0.0
    if len(daily_nets) >= 3:
        mu = statistics.mean(daily_nets)
        sd = statistics.stdev(daily_nets) if len(daily_nets) >= 3 else 1.0
        if sd > 0:
            zscore = round((daily_nets[-1] - mu) / sd, 2) if daily_nets else 0.0

    if net_flow > 0:
        signal = 'BULLISH'    # stablecoin inflow → buying power → bullish
    elif net_flow < 0:
        signal = 'BEARISH'    # stablecoin outflow → bearish
    else:
        signal = 'NEUTRAL'

    return {
        'usdt_inflow_24h': round(usdt_in, 2),
        'usdc_inflow_24h': round(usdc_in, 2),
        'total_inflow_usd_24h': round(total_in, 2),
        'net_flow_usd_24h': round(net_flow, 2),
        'signal': signal,
        'zscore': zscore,
    }


# ---------------------------------------------------------------------------
# Composite bias
# ---------------------------------------------------------------------------

def compute_macro_bias(netflow: dict, stable: dict) -> dict:
    """
    Combine exchange netflow and stablecoin signals into a single bias.
    Output: direction (BULLISH/BEARISH/NEUTRAL), strength 0-1, long_adj, short_adj.
    Adjustments are capped at ±0.15 so macro never dominates TA.
    """
    score = 0.0

    # Exchange netflow: outflow = bullish, inflow = bearish
    nf_sig = netflow.get('signal', 'NEUTRAL')
    nf_z = float(netflow.get('zscore', 0.0) or 0.0)
    if nf_sig == 'OUTFLOW':
        score += min(abs(nf_z) * 0.15, 0.30)    # outflow → bullish
    elif nf_sig == 'INFLOW':
        score -= min(abs(nf_z) * 0.15, 0.30)    # inflow → bearish

    # Stablecoin inflow: inflow = bullish
    st_sig = stable.get('signal', 'NEUTRAL')
    st_z = float(stable.get('zscore', 0.0) or 0.0)
    if st_sig == 'BULLISH':
        score += min(abs(st_z) * 0.15, 0.30)
    elif st_sig == 'BEARISH':
        score -= min(abs(st_z) * 0.15, 0.30)

    # Normalize to direction + strength
    strength = min(abs(score), 1.0)

    if score > 0.05:
        direction = 'BULLISH'
    elif score < -0.05:
        direction = 'BEARISH'
    else:
        direction = 'NEUTRAL'

    # Capped adjustments for rule_engine
    MAX_ADJ = 0.15
    if direction == 'BULLISH':
        long_adj = round(min(strength * 0.20, MAX_ADJ), 3)
        short_adj = round(-min(strength * 0.12, MAX_ADJ), 3)
    elif direction == 'BEARISH':
        long_adj = round(-min(strength * 0.12, MAX_ADJ), 3)
        short_adj = round(min(strength * 0.20, MAX_ADJ), 3)
    else:
        long_adj = 0.0
        short_adj = 0.0

    return {
        'direction': direction,
        'strength': round(strength, 3),
        'long_adj': long_adj,
        'short_adj': short_adj,
    }


# ---------------------------------------------------------------------------
# Write snapshot
# ---------------------------------------------------------------------------

def write_neutral_snapshot(reason: str) -> None:
    """Write a neutral (no-signal) snapshot so rule_engine never crashes."""
    snap = {
        'ts': time.time(),
        'age_s': 0,
        'exchange_netflow': {'signal': 'NEUTRAL', 'zscore': 0.0, 'total_netflow_usd_24h': 0.0},
        'stablecoin_inflow': {'signal': 'NEUTRAL', 'zscore': 0.0, 'total_inflow_usd_24h': 0.0, 'net_flow_usd_24h': 0.0},
        'macro_bias': {'direction': 'NEUTRAL', 'strength': 0.0, 'long_adj': 0.0, 'short_adj': 0.0},
        'dune_status': reason,
        'query_ids_used': [],
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(snap, indent=2), encoding='utf-8')
    log.info('Wrote neutral snapshot: %s', reason)


def write_snapshot(netflow: dict, stable: dict, qids: list[int]) -> None:
    bias = compute_macro_bias(netflow, stable)
    snap = {
        'ts': time.time(),
        'age_s': 0,
        'exchange_netflow': netflow,
        'stablecoin_inflow': stable,
        'macro_bias': bias,
        'dune_status': 'ok',
        'query_ids_used': qids,
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(snap, indent=2), encoding='utf-8')
    # Append to history for z-score improvements over time
    try:
        with HISTORY.open('a', encoding='utf-8') as f:
            f.write(json.dumps(snap, separators=(',', ':')) + '\n')
    except Exception:
        pass
    log.info('Wrote macro snapshot: bias=%s strength=%.3f long_adj=%.3f short_adj=%.3f',
             bias['direction'], bias['strength'], bias['long_adj'], bias['short_adj'])


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def poll_once() -> None:
    """Single poll cycle: fetch both signals, write snapshot."""
    if not DUNE_API_KEY:
        write_neutral_snapshot('no_api_key')
        return

    qids_used: list[int] = []

    # 1. Exchange net flows
    nf_rows = fetch_query(EXCHANGE_NETFLOW_QIDS)
    netflow = extract_exchange_netflow(nf_rows)
    if nf_rows:
        qids_used.append(EXCHANGE_NETFLOW_QIDS[0])

    # 2. Stablecoin inflows
    st_rows = fetch_query(STABLECOIN_INFLOW_QIDS)
    stable = extract_stablecoin_inflow(st_rows)
    if st_rows:
        qids_used.append(STABLECOIN_INFLOW_QIDS[0])

    if not nf_rows and not st_rows:
        write_neutral_snapshot('no_data')
        return

    write_snapshot(netflow, stable, qids_used)


def main() -> None:
    log.info('macro_feed started (poll=%ds)', POLL_SECONDS)
    if not DUNE_API_KEY:
        log.warning('DUNE_API_KEY not set — will write neutral snapshots')

    while True:
        try:
            poll_once()
        except Exception as e:
            log.error('poll error: %s: %s', type(e).__name__, e)
            try:
                write_neutral_snapshot(f'error: {type(e).__name__}')
            except Exception:
                pass
        time.sleep(POLL_SECONDS)


if __name__ == '__main__':
    main()
