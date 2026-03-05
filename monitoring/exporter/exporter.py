import json, time
from pathlib import Path
from prometheus_client import start_http_server, Gauge

LAT = Path('/data/state/latency_pipeline.jsonl')
STATUS = Path('/data/app/status.json')
TRADES_HISTORY = Path('/data/trades/history.jsonl')
OVERALL_PNL_JSON = Path('/data/state/overall_pnl.json')
ROOT = Path('/data')

g_dec_p50 = Gauge('asterdex_decision_latency_p50_ms', 'P50 decision latency ms')
g_dec_p95 = Gauge('asterdex_decision_latency_p95_ms', 'P95 decision latency ms')
g_exec_p50 = Gauge('asterdex_exec_latency_p50_ms', 'P50 exec latency ms')
g_exec_p95 = Gauge('asterdex_exec_latency_p95_ms', 'P95 exec latency ms')
g_e2e_p50 = Gauge('asterdex_end_to_end_p50_ms', 'P50 end to end latency ms')
g_e2e_p95 = Gauge('asterdex_end_to_end_p95_ms', 'P95 end to end latency ms')
g_rows = Gauge('asterdex_latency_rows_total', 'Latency rows parsed')

g_balance = Gauge('asterdex_balance_usd', 'Balance USD')
g_day_pnl = Gauge('asterdex_daily_pnl_usd', 'Daily PnL USD')
g_unrealized = Gauge('asterdex_unrealized_pnl_usd', 'Unrealized PnL USD')
g_margin_used = Gauge('asterdex_margin_used_usd', 'Margin used USD')
g_fees_today = Gauge('asterdex_fees_paid_today_usd', 'Fees paid today USD')
g_win_rate = Gauge('asterdex_win_rate_pct', 'Win rate percent')
g_profit_factor = Gauge('asterdex_profit_factor', 'Profit factor')
g_open_pos = Gauge('asterdex_open_positions', 'Open positions count')

# Overall (all-time from trades/history.jsonl)
g_overall_realized = Gauge('asterdex_overall_realized_pnl_usd', 'Overall realized PnL USD from trade history')
g_overall_fees = Gauge('asterdex_overall_fees_usd', 'Overall fees USD from trade history')
g_overall_net = Gauge('asterdex_overall_net_pnl_usd', 'Overall net PnL USD (realized - fees)')
g_overall_trades = Gauge('asterdex_overall_closed_trades_total', 'Overall closed trades count')
g_symbol_net = Gauge('asterdex_symbol_net_pnl_usd', 'Per-symbol net PnL USD', ['symbol'])

g_storage_total_bytes = Gauge('asterdex_storage_total_bytes', 'Total /mnt/storage/asterdex bytes')
g_storage_feeds_bytes = Gauge('asterdex_storage_feeds_bytes', 'Feeds directory bytes')
g_storage_orderbook_bytes = Gauge('asterdex_storage_orderbook_bytes', 'Orderbook directory bytes')
g_storage_decisions_bytes = Gauge('asterdex_storage_decisions_bytes', 'Decisions directory bytes')
g_storage_trades_bytes = Gauge('asterdex_storage_trades_bytes', 'Trades directory bytes')
g_storage_context_bytes = Gauge('asterdex_storage_context_bytes', 'Context directory bytes')
g_storage_candles_bytes = Gauge('asterdex_storage_candles_bytes', 'Candles directory bytes')

g_rotations = Gauge('asterdex_file_rotations_total', 'File rotation count', ['type', 'file'])
ROTATION_COUNTS = Path('/data/state/rotation_counts.json')

# DeFiLlama macro metrics
MACRO_SNAPSHOT = Path('/data/context/macro_snapshot.json')
g_macro_direction = Gauge('asterdex_macro_direction', 'Macro bias direction (1=bullish, 0=neutral, -1=bearish)')
g_macro_strength = Gauge('asterdex_macro_strength', 'Macro bias strength 0-1')
g_stable_delta_1d = Gauge('asterdex_stablecoin_delta_1d_usd', 'Stablecoin supply change 1 day USD')
g_stable_delta_7d = Gauge('asterdex_stablecoin_delta_7d_avg_usd', 'Stablecoin supply change 7d avg USD')
g_stable_circulating = Gauge('asterdex_stablecoin_circulating_usd', 'Total stablecoin circulating USD')
g_dex_vol_today = Gauge('asterdex_dex_volume_today_usd', 'DEX volume today USD')
g_dex_vol_7d_avg = Gauge('asterdex_dex_volume_7d_avg_usd', 'DEX volume 7d average USD')
g_dex_vol_ratio = Gauge('asterdex_dex_volume_ratio', 'DEX volume today / 7d avg')
g_tvl_current = Gauge('asterdex_defi_tvl_usd', 'Total DeFi TVL USD')
g_tvl_delta_1d = Gauge('asterdex_defi_tvl_delta_1d_pct', 'TVL 1d change percent')
g_tvl_delta_7d = Gauge('asterdex_defi_tvl_delta_7d_pct', 'TVL 7d change percent')


def pct(arr, p):
    if not arr:
        return 0.0
    arr = sorted(arr)
    i = int((len(arr)-1) * p)
    return float(arr[i])


def parse_tail(path: Path, max_lines=2000):
    if not path.exists():
        return []
    lines = path.read_text(errors='ignore').splitlines()[-max_lines:]
    out = []
    for ln in lines:
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def parse_all_jsonl(path: Path):
    if not path.exists():
        return []
    out = []
    for ln in path.read_text(errors='ignore').splitlines():
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for p in path.rglob('*'):
        try:
            if p.is_file():
                total += p.stat().st_size
        except Exception:
            pass
    return total


def update_overall_trade_metrics():
    # Preferred source: exchange-derived snapshot written by updater
    if OVERALL_PNL_JSON.exists():
        try:
            d = json.loads(OVERALL_PNL_JSON.read_text())
            overall = d.get('overall', {}) or {}
            g_overall_realized.set(float(overall.get('realized_pnl_usd', 0.0) or 0.0))
            g_overall_fees.set(float(overall.get('fees_usd', 0.0) or 0.0))
            g_overall_net.set(float(overall.get('net_pnl_usd', 0.0) or 0.0))
            g_overall_trades.set(float(overall.get('fills', 0.0) or 0.0))
            by = d.get('by_symbol', {}) or {}
            for sym, rec in by.items():
                g_symbol_net.labels(symbol=str(sym).upper()).set(float(rec.get('net_pnl_usd', 0.0) or 0.0))
            return
        except Exception:
            pass

    # Fallback source: local trade history
    rows = parse_all_jsonl(TRADES_HISTORY)
    realized = 0.0
    fees = 0.0
    by_symbol = {}
    for r in rows:
        sym = str(r.get('pair', 'UNKNOWN') or 'UNKNOWN').upper()
        pnl = float(r.get('pnl_usd', 0.0) or 0.0)
        fee = float(r.get('fee_usd', 0.0) or 0.0)
        realized += pnl
        fees += abs(fee)
        rec = by_symbol.setdefault(sym, {'pnl': 0.0, 'fees': 0.0})
        rec['pnl'] += pnl
        rec['fees'] += abs(fee)

    g_overall_realized.set(realized)
    g_overall_fees.set(fees)
    g_overall_net.set(realized - fees)
    g_overall_trades.set(len(rows))

    for sym, rec in by_symbol.items():
        g_symbol_net.labels(symbol=sym).set(rec['pnl'] - rec['fees'])


def tick():
    rows = parse_tail(LAT)
    dec = [float(r.get('decision_latency_ms', 0.0) or 0.0) for r in rows]
    exe = [float(r.get('exec_latency_ms', 0.0) or 0.0) for r in rows]
    e2e = [float(r.get('end_to_end_ms', 0.0) or 0.0) for r in rows if r.get('end_to_end_ms') is not None]

    g_rows.set(len(rows))
    g_dec_p50.set(pct(dec, 0.50)); g_dec_p95.set(pct(dec, 0.95))
    g_exec_p50.set(pct(exe, 0.50)); g_exec_p95.set(pct(exe, 0.95))
    g_e2e_p50.set(pct(e2e, 0.50)); g_e2e_p95.set(pct(e2e, 0.95))

    if STATUS.exists():
        try:
            s = json.loads(STATUS.read_text())
            g_balance.set(float(s.get('balance_true_usd', 0.0) or 0.0))
            g_day_pnl.set(float(s.get('daily_pnl_usd', 0.0) or 0.0))
            g_unrealized.set(float(s.get('unrealized_pnl_usd', 0.0) or 0.0))
            g_margin_used.set(float(s.get('margin_used_usd', 0.0) or 0.0))
            g_fees_today.set(float(s.get('fees_paid_today_usd', 0.0) or 0.0))
            m = s.get('metrics', {}) or {}
            g_win_rate.set(float(m.get('win_rate', 0.0) or 0.0))
            g_profit_factor.set(float(m.get('profit_factor', 0.0) or 0.0))
            g_open_pos.set(len(s.get('open_positions', []) or []))
        except Exception:
            pass

    # overall realized/net stats
    try:
        update_overall_trade_metrics()
    except Exception:
        pass

    # storage metrics
    g_storage_total_bytes.set(dir_size_bytes(ROOT))
    g_storage_feeds_bytes.set(dir_size_bytes(ROOT / 'feeds'))
    g_storage_orderbook_bytes.set(dir_size_bytes(ROOT / 'orderbook'))
    g_storage_decisions_bytes.set(dir_size_bytes(ROOT / 'decisions'))
    g_storage_trades_bytes.set(dir_size_bytes(ROOT / 'trades'))
    g_storage_context_bytes.set(dir_size_bytes(ROOT / 'context'))
    g_storage_candles_bytes.set(dir_size_bytes(ROOT / 'candles'))

    # DeFiLlama macro
    if MACRO_SNAPSHOT.exists():
        try:
            md = json.loads(MACRO_SNAPSHOT.read_text())
            bias = md.get('macro_bias', {})
            d_map = {'BULLISH': 1, 'NEUTRAL': 0, 'BEARISH': -1}
            g_macro_direction.set(d_map.get(bias.get('direction', 'NEUTRAL'), 0))
            g_macro_strength.set(float(bias.get('strength', 0.0) or 0.0))

            st = md.get('stablecoin_supply', {})
            g_stable_delta_1d.set(float(st.get('delta_1d', 0.0) or 0.0))
            g_stable_delta_7d.set(float(st.get('delta_7d_avg', 0.0) or 0.0))
            g_stable_circulating.set(float(st.get('current', 0.0) or 0.0))

            dv = md.get('dex_volume', {})
            g_dex_vol_today.set(float(dv.get('vol_today', 0.0) or 0.0))
            g_dex_vol_7d_avg.set(float(dv.get('vol_7d_avg', 0.0) or 0.0))
            g_dex_vol_ratio.set(float(dv.get('ratio', 1.0) or 1.0))

            tv = md.get('tvl', {})
            g_tvl_current.set(float(tv.get('current', 0.0) or 0.0))
            g_tvl_delta_1d.set(float(tv.get('delta_1d_pct', 0.0) or 0.0))
            g_tvl_delta_7d.set(float(tv.get('delta_7d_pct', 0.0) or 0.0))
        except Exception:
            pass

    # rotation counters
    if ROTATION_COUNTS.exists():
        try:
            counts = json.loads(ROTATION_COUNTS.read_text())
            for key, val in counts.items():
                parts = key.split('/', 1)
                rtype = parts[0] if len(parts) > 1 else 'unknown'
                rfile = parts[1] if len(parts) > 1 else key
                g_rotations.labels(type=rtype, file=rfile).set(int(val))
        except Exception:
            pass


if __name__ == '__main__':
    start_http_server(9108)
    while True:
        tick()
        time.sleep(5)
