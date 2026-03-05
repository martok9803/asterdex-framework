#!/usr/bin/env python3
import os, time, hmac, hashlib, urllib.parse, requests, json
from pathlib import Path
from datetime import datetime

ENV_PATH = Path('/mnt/storage/asterdex/app/.env')
OUT_PATH = Path('/mnt/storage/asterdex/state/overall_pnl.json')
SYMBOLS = ['BTCUSDT','ETHUSDT','SOLUSDT','XRPUSDT','BNBUSDT','HYPEUSDT']

for ln in ENV_PATH.read_text().splitlines():
    if '=' in ln and not ln.strip().startswith('#'):
        k,v=ln.split('=',1)
        os.environ.setdefault(k.strip(), v.strip())

BASE = os.getenv('ASTERDEX_BASE_URL','').rstrip('/')
KEY = os.getenv('ASTERDEX_API_KEY','')
SEC = os.getenv('ASTERDEX_API_SECRET','')
START_DATE = os.getenv('CHALLENGE_START_DATE_SOFIA','2026-02-27')

if not BASE or not KEY or not SEC:
    raise SystemExit('Missing API credentials/base URL in .env')

sess = requests.Session()
sess.headers.update({'X-MBX-APIKEY': KEY})

def sget(path, params):
    params = dict(params)
    params['timestamp'] = int(time.time()*1000)
    params.setdefault('recvWindow', 5000)
    q = urllib.parse.urlencode(params, doseq=True)
    sig = hmac.new(SEC.encode(), q.encode(), hashlib.sha256).hexdigest()
    url = f"{BASE}{path}?{q}&signature={sig}"
    r = sess.get(url, timeout=20)
    r.raise_for_status()
    return r.json()


def collect_once():
    start_ms = int(datetime.fromisoformat(START_DATE + 'T00:00:00').timestamp()*1000)
    by = {}
    total_trades = 0
    for sym in SYMBOLS:
        try:
            arr = sget('/fapi/v1/userTrades', {'symbol': sym, 'startTime': start_ms, 'limit': 1000})
        except Exception:
            arr = []
        rec = by.setdefault(sym.replace('USDT',''), {'realized':0.0,'fees':0.0,'trades':0})
        for t in arr:
            rec['realized'] += float(t.get('realizedPnl',0) or 0)
            rec['fees'] += abs(float(t.get('commission',0) or 0))
            rec['trades'] += 1
            total_trades += 1
    total_realized = sum(v['realized'] for v in by.values())
    total_fees = sum(v['fees'] for v in by.values())
    out = {
        'updated_at': time.time(),
        'source': 'exchange_userTrades',
        'start_date': START_DATE,
        'overall': {
            'realized_pnl_usd': total_realized,
            'fees_usd': total_fees,
            'net_pnl_usd': total_realized - total_fees,
            'fills': total_trades,
        },
        'by_symbol': {
            k: {
                'realized_pnl_usd': v['realized'],
                'fees_usd': v['fees'],
                'net_pnl_usd': v['realized'] - v['fees'],
                'fills': v['trades'],
            } for k,v in by.items()
        }
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(out, indent=2), encoding='utf-8')

if __name__ == '__main__':
    while True:
        try:
            collect_once()
        except Exception:
            pass
        time.sleep(60)
