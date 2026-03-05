#!/usr/bin/env python3
"""
DeFiLlama macro feed — free, no API key required.

Polls DeFiLlama for:
  1. Stablecoin supply changes on Ethereum (mint/burn = capital inflow/outflow)
  2. DEX volumes (rising = risk-on, falling = risk-off)
  3. Total DeFi TVL delta (capital entering/leaving DeFi)

Writes composite macro bias to context/macro_snapshot.json (same format as Dune feed).
Falls back gracefully if any endpoint fails.

Runs standalone: python app/scripts/defillama_feed.py
"""
from __future__ import annotations

import json
import logging
import time
import urllib.request
import urllib.error
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('defillama_feed')

POLL_SECONDS = 600  # 10 min (DeFiLlama updates hourly, no point polling faster)
OUTPUT = Path('/mnt/storage/asterdex/context/macro_snapshot.json')
HISTORY = Path('/mnt/storage/asterdex/context/macro_history.jsonl')

# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def _get_json(url: str, timeout: int = 30) -> dict | list | None:
    req = urllib.request.Request(url, headers={'Accept': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except Exception as e:
        log.warning('GET %s failed: %s: %s', url, type(e).__name__, e)
        return None


# ---------------------------------------------------------------------------
# Signal 1: Stablecoin supply delta (Ethereum, all stablecoins)
# ---------------------------------------------------------------------------

def fetch_stablecoin_delta() -> dict:
    """
    Daily change in total stablecoin circulating supply on Ethereum.
    Positive delta = minting = new capital = bullish.
    Negative delta = burning = capital leaving = bearish.
    """
    data = _get_json('https://stablecoins.llama.fi/stablecoincharts/Ethereum')
    if not data or len(data) < 7:
        return {'signal': 'NEUTRAL', 'delta_1d': 0.0, 'delta_7d_avg': 0.0, 'current': 0.0}

    def circ(d):
        return float(d.get('totalCirculating', {}).get('peggedUSD', 0) or 0)

    curr = circ(data[-1])
    prev_1d = circ(data[-2])
    delta_1d = curr - prev_1d

    # 7-day average daily change for smoothing
    deltas_7d = [circ(data[i]) - circ(data[i - 1]) for i in range(-7, 0)]
    delta_7d_avg = sum(deltas_7d) / len(deltas_7d) if deltas_7d else 0.0

    # Thresholds: >$50M/day mint = bullish, <-$50M/day burn = bearish
    if delta_7d_avg > 50_000_000:
        signal = 'BULLISH'
    elif delta_7d_avg < -50_000_000:
        signal = 'BEARISH'
    else:
        signal = 'NEUTRAL'

    return {
        'signal': signal,
        'delta_1d': round(delta_1d, 0),
        'delta_7d_avg': round(delta_7d_avg, 0),
        'current': round(curr, 0),
    }


# ---------------------------------------------------------------------------
# Signal 2: DEX volume trend
# ---------------------------------------------------------------------------

def fetch_dex_volume_trend() -> dict:
    """
    Compare recent DEX volume to 7-day average.
    Rising volume = risk-on = bullish. Falling = risk-off = bearish.
    """
    data = _get_json('https://api.llama.fi/overview/dexs?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true')
    if not data:
        return {'signal': 'NEUTRAL', 'vol_today': 0.0, 'vol_7d_avg': 0.0, 'ratio': 1.0}

    chart = data.get('totalDataChart', [])
    if len(chart) < 8:
        return {'signal': 'NEUTRAL', 'vol_today': 0.0, 'vol_7d_avg': 0.0, 'ratio': 1.0}

    vol_today = float(chart[-1][1])
    vol_7d = [float(d[1]) for d in chart[-8:-1]]
    vol_7d_avg = sum(vol_7d) / len(vol_7d) if vol_7d else 1.0

    ratio = vol_today / vol_7d_avg if vol_7d_avg > 0 else 1.0

    # >1.3x average = risk-on, <0.7x = risk-off
    if ratio > 1.3:
        signal = 'BULLISH'
    elif ratio < 0.7:
        signal = 'BEARISH'
    else:
        signal = 'NEUTRAL'

    return {
        'signal': signal,
        'vol_today': round(vol_today, 0),
        'vol_7d_avg': round(vol_7d_avg, 0),
        'ratio': round(ratio, 3),
    }


# ---------------------------------------------------------------------------
# Signal 3: TVL delta
# ---------------------------------------------------------------------------

def fetch_tvl_delta() -> dict:
    """
    Daily change in total DeFi TVL.
    Rising TVL = capital entering DeFi = bullish.
    """
    data = _get_json('https://api.llama.fi/v2/historicalChainTvl')
    if not data or len(data) < 8:
        return {'signal': 'NEUTRAL', 'delta_1d_pct': 0.0, 'delta_7d_pct': 0.0, 'current': 0.0}

    curr = float(data[-1].get('tvl', 0) or 0)
    prev_1d = float(data[-2].get('tvl', 0) or 0)
    prev_7d = float(data[-8].get('tvl', 0) or 0)

    delta_1d_pct = ((curr - prev_1d) / prev_1d * 100) if prev_1d > 0 else 0.0
    delta_7d_pct = ((curr - prev_7d) / prev_7d * 100) if prev_7d > 0 else 0.0

    # >2% weekly growth = bullish, <-2% = bearish
    if delta_7d_pct > 2.0:
        signal = 'BULLISH'
    elif delta_7d_pct < -2.0:
        signal = 'BEARISH'
    else:
        signal = 'NEUTRAL'

    return {
        'signal': signal,
        'delta_1d_pct': round(delta_1d_pct, 3),
        'delta_7d_pct': round(delta_7d_pct, 3),
        'current': round(curr, 0),
    }


# ---------------------------------------------------------------------------
# Composite bias (same output format as Dune feed)
# ---------------------------------------------------------------------------

def compute_macro_bias(stable: dict, dex_vol: dict, tvl: dict) -> dict:
    score = 0.0

    # Stablecoin supply: strongest signal (direct capital flow)
    sig = stable.get('signal', 'NEUTRAL')
    if sig == 'BULLISH':
        score += 0.25
    elif sig == 'BEARISH':
        score -= 0.25

    # DEX volume: moderate signal (activity/risk appetite)
    sig = dex_vol.get('signal', 'NEUTRAL')
    if sig == 'BULLISH':
        score += 0.15
    elif sig == 'BEARISH':
        score -= 0.15

    # TVL delta: weak signal (slower moving)
    sig = tvl.get('signal', 'NEUTRAL')
    if sig == 'BULLISH':
        score += 0.10
    elif sig == 'BEARISH':
        score -= 0.10

    strength = min(abs(score), 1.0)

    if score > 0.05:
        direction = 'BULLISH'
    elif score < -0.05:
        direction = 'BEARISH'
    else:
        direction = 'NEUTRAL'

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
# Write snapshot (compatible with existing rule_engine consumer)
# ---------------------------------------------------------------------------

def write_snapshot(stable: dict, dex_vol: dict, tvl: dict) -> None:
    bias = compute_macro_bias(stable, dex_vol, tvl)
    snap = {
        'ts': time.time(),
        'age_s': 0,
        'source': 'defillama',
        'stablecoin_supply': stable,
        'dex_volume': dex_vol,
        'tvl': tvl,
        'macro_bias': bias,
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(snap, indent=2), encoding='utf-8')
    try:
        with HISTORY.open('a', encoding='utf-8') as f:
            f.write(json.dumps(snap, separators=(',', ':')) + '\n')
    except Exception:
        pass
    log.info('Wrote macro snapshot: bias=%s strength=%.3f long=%.3f short=%.3f | stable=%s dex_vol=%s tvl=%s',
             bias['direction'], bias['strength'], bias['long_adj'], bias['short_adj'],
             stable['signal'], dex_vol['signal'], tvl['signal'])


def write_neutral(reason: str) -> None:
    snap = {
        'ts': time.time(),
        'age_s': 0,
        'source': 'defillama',
        'stablecoin_supply': {'signal': 'NEUTRAL'},
        'dex_volume': {'signal': 'NEUTRAL'},
        'tvl': {'signal': 'NEUTRAL'},
        'macro_bias': {'direction': 'NEUTRAL', 'strength': 0.0, 'long_adj': 0.0, 'short_adj': 0.0},
        'status': reason,
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(snap, indent=2), encoding='utf-8')
    log.info('Wrote neutral snapshot: %s', reason)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def poll_once() -> None:
    stable = fetch_stablecoin_delta()
    dex_vol = fetch_dex_volume_trend()
    tvl = fetch_tvl_delta()

    if all(s.get('signal') == 'NEUTRAL' and s.get('current', 0) == 0
           for s in [stable, dex_vol, tvl]):
        write_neutral('all_endpoints_failed')
        return

    write_snapshot(stable, dex_vol, tvl)


def main() -> None:
    log.info('defillama_feed started (poll=%ds)', POLL_SECONDS)
    while True:
        try:
            poll_once()
        except Exception as e:
            log.error('poll error: %s: %s', type(e).__name__, e)
            try:
                write_neutral(f'error: {type(e).__name__}')
            except Exception:
                pass
        time.sleep(POLL_SECONDS)


if __name__ == '__main__':
    main()
