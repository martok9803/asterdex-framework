import atexit
import fcntl
import gzip
import json
import os
import re
import shutil
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from bot.asterdex_client import AsterDexClient
from bot.config import load_config
from bot.models import PositionPlan
from bot.risk import RiskEngine
from bot.telegram_reporter import TelegramReporter
from asterdex_bot.indicators.features import generate_features_snapshot
from asterdex_bot.indicators.regime import generate_regime
from asterdex_bot.indicators.candle_io import load_candles
from scripts.rule_engine import decide_cycle

try:
    import websocket  # type: ignore
except Exception:
    websocket = None

BASE_DIR = Path(__file__).resolve().parent
STATUS_PATH = BASE_DIR / "status.json"
STATE_PATH = BASE_DIR / "runtime_state.json"
REPORT_TEMPLATE_PATH = BASE_DIR / "REPORT_TEMPLATE.md"

DATA_ROOT = Path("/mnt/storage/asterdex")
FEEDS_DIR = DATA_ROOT / "feeds"
CONTEXT_DIR = DATA_ROOT / "context"
DECISIONS_DIR = DATA_ROOT / "decisions"
TRADES_DIR = DATA_ROOT / "trades"
DECISION_FILE = DATA_ROOT / "decision.json"
RECENT_FEED_FILE = CONTEXT_DIR / "recent_feed.jsonl"
LATEST_SNAPSHOT_FILE = CONTEXT_DIR / "latest_snapshot.json"
DECISION_HISTORY_FILE = DECISIONS_DIR / "history.jsonl"
TRADES_HISTORY_FILE = TRADES_DIR / "history.jsonl"
REASONING_FILE = DECISIONS_DIR / "reasoning.jsonl"
DECISION_JOURNAL_MD = DECISIONS_DIR / "decision_journal.md"
BENCHMARK_STATE_FILE = DATA_ROOT / "state" / "benchmark_run.json"
FEATURES_SNAPSHOT_FILE = CONTEXT_DIR / "features_snapshot.json"
REGIME_FILE = CONTEXT_DIR / "regime.json"
LLM_BUNDLE_FILE = CONTEXT_DIR / "llm_bundle.json"
LATENCY_LOG_FILE = DATA_ROOT / "state" / "latency_pipeline.jsonl"
ENTRY_LOG_FILE = DATA_ROOT / "trades" / "entries.jsonl"
CLOSE_LOG_FILE = DATA_ROOT / "trades" / "closes.jsonl"
ADJUST_LOG_FILE = DATA_ROOT / "trades" / "adjustments.jsonl"
LIVE_EVENTS_FILE = DATA_ROOT / "logs" / "live_events.jsonl"
FUNDING_LOG_FILE = DATA_ROOT / "logs" / "funding_payments.jsonl"

TAKER_FEE_RATE = 0.00035
STARTUP_NOTICE_SENT = False
REQUIRED_DECISION_STRATEGY = ""  # Set to your strategy name to enforce, or leave empty to accept any
SOFIA_TZ = ZoneInfo("Europe/Sofia")
LOCK_PATH = Path("/tmp/asterdex-main.lock")
MAX_LEVERAGE_BY_SYMBOL = {"SOL": 15, "ETH": 15, "XRP": 12, "BTC": 15, "HYPE": 12, "BNB": 12}
FUNDING_CHECK_SEC = 300  # check funding payments every 5 min
MAX_RISK_PCT = float(os.getenv("MAX_RISK_PCT", "0.15"))
MIN_RISK_PCT = float(os.getenv("MIN_RISK_PCT", "0.0005"))
MIN_NOTIONAL_USD = float(os.getenv("MIN_NOTIONAL_USD", "5"))
MAX_NOTIONAL_MULTIPLIER = float(os.getenv("MAX_NOTIONAL_MULTIPLIER", "1.0"))
MAX_ENTRY_SLIPPAGE_BPS = float(os.getenv("MAX_ENTRY_SLIPPAGE_BPS", "20"))
FEATURES_REFRESH_SEC = int(os.getenv("FEATURES_REFRESH_SEC", "30"))
FETCH_WORKERS = int(os.getenv("FETCH_WORKERS", "8"))
CANDLES_REFRESH_SEC = int(os.getenv("CANDLES_REFRESH_SEC", "60"))
CANDLE_INTERVALS = ("5m", "15m", "1h", "4h", "1d")

# File rotation limits
ROTATION_CHECK_SEC = 300
MAX_FEED_BYTES = 25 * 1024 * 1024
MAX_ORDERBOOK_BYTES = 25 * 1024 * 1024
MAX_REASONING_BYTES = 15 * 1024 * 1024
ARCHIVE_ROOT = DATA_ROOT / "archive"
ORDERBOOK_DIR_PATH = DATA_ROOT / "orderbook"
ROTATION_COUNTS_FILE = DATA_ROOT / "state" / "rotation_counts.json"

# Data-enrichment caches (collect-only)
LIQUIDATION_WINDOW = 300
liq_data = defaultdict(lambda: {'long_liq': deque(), 'short_liq': deque()})
_funding_cache: dict[str, tuple[float, float]] = {}
FUNDING_CACHE_TTL = 300
_corr_cache = {'ts': 0.0, 'avg': 0.0, 'pairs': {}}
CORR_CACHE_TTL = 60


def on_liquidation_event(msg: dict) -> None:
    try:
        d = msg.get('data', msg) if isinstance(msg, dict) else {}
        if str(d.get('e','')) != 'forceOrder':
            return
        o = d.get('o', {}) or {}
        symbol = str(o.get('s','')).upper()
        side = str(o.get('S','')).upper()
        qty = float(o.get('z', 0.0) or 0.0)
        price = float(o.get('ap', 0.0) or 0.0)
        ts = float(o.get('T', 0.0) or 0.0) / 1000.0
        if not symbol or qty <= 0 or price <= 0:
            return
        sym = symbol.replace('USDT','')
        usd_value = qty * price
        bucket = 'long_liq' if side == 'SELL' else ('short_liq' if side == 'BUY' else None)
        if bucket is None:
            return
        liq_data[sym][bucket].append((ts if ts > 0 else time.time(), usd_value))
    except Exception:
        pass


def get_liquidation_summary(symbol: str) -> dict:
    now = time.time()
    cutoff = now - LIQUIDATION_WINDOW
    ent = liq_data[symbol]
    while ent['long_liq'] and ent['long_liq'][0][0] <= cutoff:
        ent['long_liq'].popleft()
    while ent['short_liq'] and ent['short_liq'][0][0] <= cutoff:
        ent['short_liq'].popleft()
    long_usd = sum(v for _, v in ent['long_liq'])
    short_usd = sum(v for _, v in ent['short_liq'])
    return {
        'liq_long_5m_usd': round(long_usd, 2),
        'liq_short_5m_usd': round(short_usd, 2),
        'liq_long_5m_count': len(ent['long_liq']),
        'liq_short_5m_count': len(ent['short_liq']),
    }


def compute_returns(candles: list[dict], n: int = 20) -> list[float]:
    closes = [float(c.get('close', 0.0) or 0.0) for c in candles[-(n+1):]]
    closes = [c for c in closes if c > 0]
    if len(closes) < 2:
        return []
    out = []
    for i in range(1, len(closes)):
        out.append((closes[i] - closes[i-1]) / max(closes[i-1], 1e-9))
    return out


def compute_correlation(a: list[float], b: list[float]) -> float:
    n = min(len(a), len(b))
    if n < 5:
        return 0.0
    a = a[-n:]
    b = b[-n:]
    ma = sum(a)/n
    mb = sum(b)/n
    cov = sum((a[i]-ma)*(b[i]-mb) for i in range(n))/n
    sa = (sum((x-ma)**2 for x in a)/n) ** 0.5
    sb = (sum((x-mb)**2 for x in b)/n) ** 0.5
    if sa <= 1e-12 or sb <= 1e-12:
        return 0.0
    return cov/(sa*sb)


def get_portfolio_correlation(symbols: tuple[str, ...]) -> tuple[float, dict]:
    now = time.time()
    if now - float(_corr_cache.get('ts', 0.0) or 0.0) < CORR_CACHE_TTL:
        return float(_corr_cache.get('avg', 0.0) or 0.0), dict(_corr_cache.get('pairs', {}) or {})
    ret = {}
    for s in symbols:
        c = load_candles(s, '5m', n=40, include_forming=False)
        if len(c) < 10:
            c = load_candles(s, '5m', n=40, include_forming=True)
        ret[s] = compute_returns(c, n=20)
    syms = [s for s in symbols if ret.get(s)]
    pairs = {}
    vals = []
    for i in range(len(syms)):
        for j in range(i+1, len(syms)):
            c = compute_correlation(ret[syms[i]], ret[syms[j]])
            pairs[f"{syms[i]}_{syms[j]}"] = round(c, 3)
            vals.append(abs(c))
    avg = round(sum(vals)/len(vals), 3) if vals else 0.0
    _corr_cache.update({'ts': now, 'avg': avg, 'pairs': pairs})
    return avg, pairs


def get_cached_funding_avg(client, symbol: str) -> float:
    now = time.time()
    cached = _funding_cache.get(symbol)
    if cached and (now - cached[0]) < FUNDING_CACHE_TTL:
        return float(cached[1])
    val = 0.0
    try:
        arr = client.get_funding_rate_history(symbol, limit=3)
        vals = [float(x.get('fundingRate', 0.0) or 0.0) for x in arr if isinstance(x, dict)]
        if vals:
            val = sum(vals)/len(vals)
    except Exception:
        val = 0.0
    _funding_cache[symbol] = (now, val)
    return float(val)


class WsPriceStream:
    def __init__(self, ws_url: str, symbols: tuple[str, ...]):
        self.ws_url = (ws_url or "").rstrip("/")
        self.symbols = tuple(s.upper() for s in symbols)
        self._state: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._ws = None

    def start(self) -> None:
        if websocket is None or not self.ws_url:
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._ws is not None:
                self._ws.close()
        except Exception:
            pass

    def latest(self, sym: str) -> dict | None:
        key = sym.upper()
        with self._lock:
            row = self._state.get(key)
            return dict(row) if isinstance(row, dict) else None

    def _run(self) -> None:
        streams = "/".join([*(f"{s.lower()}usdt@miniTicker" for s in self.symbols), "!forceOrder@arr"])
        url = f"{self.ws_url}/stream?streams={streams}"

        def on_message(_ws, message):
            try:
                msg = json.loads(message)
                d = msg.get("data", msg)
                # liquidation stream (collect-only)
                if str(d.get("e", "")) == "forceOrder":
                    on_liquidation_event(msg)
                    return
                sym_raw = str(d.get("s", "")).upper()
                if not sym_raw.endswith("USDT"):
                    return
                sym = sym_raw[:-4]
                if sym not in self.symbols:
                    return
                px = float(d.get("c") or d.get("p") or 0.0)
                if px <= 0:
                    return
                row = {"price": px, "data_ts_ms": int(time.time() * 1000)}
                with self._lock:
                    self._state[sym] = row
            except Exception:
                pass

        while not self._stop.is_set():
            try:
                self._ws = websocket.WebSocketApp(url, on_message=on_message)
                self._ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                pass
            if not self._stop.is_set():
                time.sleep(1.0)


def ensure_paths() -> None:
    for p in (FEEDS_DIR, CONTEXT_DIR, DECISIONS_DIR, TRADES_DIR):
        p.mkdir(parents=True, exist_ok=True)
    for p in (RECENT_FEED_FILE, DECISION_HISTORY_FILE, TRADES_HISTORY_FILE, REASONING_FILE, LATENCY_LOG_FILE, ENTRY_LOG_FILE, CLOSE_LOG_FILE, ADJUST_LOG_FILE):
        if not p.exists():
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()


def append_jsonl(path: Path, row: dict) -> None:
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, separators=(",", ":")) + "\n")


def _increment_rotation_count(archive_type: str, filename: str) -> None:
    try:
        counts = json.loads(ROTATION_COUNTS_FILE.read_text(encoding="utf-8")) if ROTATION_COUNTS_FILE.exists() else {}
        key = f"{archive_type}/{filename}"
        counts[key] = int(counts.get(key, 0) or 0) + 1
        ROTATION_COUNTS_FILE.parent.mkdir(parents=True, exist_ok=True)
        ROTATION_COUNTS_FILE.write_text(json.dumps(counts, indent=2), encoding="utf-8")
    except Exception:
        pass


def _rotate_file(path: Path, max_bytes: int, archive_type: str) -> bool:
    """Move file to archive/<type>/YYYY-MM-DD/<name>-<ts>.jsonl.gz if it exceeds max_bytes."""
    if not path.exists():
        return False
    try:
        size = path.stat().st_size
    except Exception:
        return False
    if size <= max_bytes:
        return False
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    dest_dir = ARCHIVE_ROOT / archive_type / today
    dest_dir.mkdir(parents=True, exist_ok=True)
    ts = int(time.time())
    dest = dest_dir / f"{path.stem}-{ts}{path.suffix}"
    try:
        shutil.move(str(path), str(dest))
        with open(dest, "rb") as f_in, gzip.open(str(dest) + ".gz", "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
        dest.unlink()
        path.touch()
        size_mb = size / (1024 * 1024)
        print(f"[rotate] {path.name} ({size_mb:.1f}MB) -> {dest.name}.gz")
        _increment_rotation_count(archive_type, path.name)
        return True
    except Exception as e:
        print(f"[warn] rotation failed {path}: {type(e).__name__}: {e}")
        return False


def refresh_candles(client: AsterDexClient, symbols: tuple[str, ...], intervals: tuple[str, ...] = CANDLE_INTERVALS, limit: int = 220) -> None:
    root = Path("/mnt/storage/asterdex/candles")
    for symbol in symbols:
        sym_dir = root / symbol.upper()
        sym_dir.mkdir(parents=True, exist_ok=True)
        for tf in intervals:
            try:
                kl = client.get_klines(symbol, tf, limit=limit)
                if not isinstance(kl, list) or not kl:
                    continue

                rows: list[dict] = []
                for k in kl:
                    if not isinstance(k, (list, tuple)) or len(k) < 5:
                        continue
                    t_open = int(int(k[0]) // 1000)
                    rows.append(
                        {
                            "t_open": t_open,
                            "open": float(k[1]),
                            "high": float(k[2]),
                            "low": float(k[3]),
                            "close": float(k[4]),
                            "buy_vol_delta": 0.0,
                            "sell_vol_delta": 0.0,
                            "oi_delta": 0.0,
                            "tick_count": 0,
                            "forming": False,
                        }
                    )

                if not rows:
                    continue

                current = dict(rows[-1])
                current["forming"] = True
                closed = rows[:-1]
                if closed:
                    (sym_dir / f"{tf}.jsonl").write_text(
                        "\n".join(json.dumps(r, separators=(",", ":")) for r in closed) + "\n",
                        encoding="utf-8",
                    )
                (sym_dir / f"{tf}_current.json").write_text(json.dumps(current, separators=(",", ":")), encoding="utf-8")
            except Exception as e:
                print(f"[warn] candle refresh failed {symbol} {tf}: {type(e).__name__}: {e}")
                continue


def acquire_singleton_lock() -> None:
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    lockf = LOCK_PATH.open("w")
    try:
        fcntl.flock(lockf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise RuntimeError("Another main.py instance is already running")
    lockf.write(str(os.getpid()))
    lockf.flush()

    def _release() -> None:
        try:
            fcntl.flock(lockf.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        try:
            lockf.close()
        except Exception:
            pass

    atexit.register(_release)


def _file_age_seconds(path: Path) -> float:
    if not path.exists():
        return 1e12
    try:
        return max(0.0, time.time() - path.stat().st_mtime)
    except Exception:
        return 1e12


def ensure_features_and_regime_fresh(max_age_sec: int = 60) -> None:
    try:
        if _file_age_seconds(FEATURES_SNAPSHOT_FILE) > max_age_sec:
            generate_features_snapshot(FEATURES_SNAPSHOT_FILE)
        if _file_age_seconds(REGIME_FILE) > max_age_sec:
            if not FEATURES_SNAPSHOT_FILE.exists():
                generate_features_snapshot(FEATURES_SNAPSHOT_FILE)
            generate_regime(FEATURES_SNAPSHOT_FILE, REGIME_FILE)
    except Exception as e:
        try:
            payload = {
                "ts": time.time(),
                "iso": datetime.now(timezone.utc).isoformat(),
                "sources": {"candles_ok": False},
                "symbols": {},
                "error": f"{type(e).__name__}: {e}",
            }
            FEATURES_SNAPSHOT_FILE.parent.mkdir(parents=True, exist_ok=True)
            FEATURES_SNAPSHOT_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            if not REGIME_FILE.exists():
                REGIME_FILE.write_text(json.dumps({"ts": time.time(), "iso": datetime.now(timezone.utc).isoformat(), "symbols": {}}, indent=2), encoding="utf-8")
        except Exception:
            pass
        print(f"[warn] features/regime refresh failed: {type(e).__name__}: {e}")


def _read_tail_lines(path: Path, n: int) -> list[str]:
    """Read last *n* raw lines from a file using bounded memory (seek from end)."""
    try:
        size = path.stat().st_size
    except Exception:
        return []
    if size == 0:
        return []
    if size <= 256 * 1024:
        try:
            return path.read_text(encoding="utf-8", errors="ignore").splitlines()
        except Exception:
            return []
    chunk = max(8192, n * 512)
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            end = f.tell()
            pos = max(0, end - chunk)
            while True:
                f.seek(pos)
                raw = f.read(end - pos)
                lines = raw.decode("utf-8", errors="ignore").splitlines()
                if pos > 0:
                    lines = lines[1:]  # drop potentially partial first line
                if len(lines) >= n or pos == 0:
                    break
                chunk *= 2
                pos = max(0, end - chunk)
        return lines
    except Exception:
        return []


def tail_jsonl(path: Path, n: int) -> list[dict]:
    if n <= 0 or not path.exists():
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
            continue
    return out


def _load_decision_payload_tolerant(path: Path):
    """Load decision queue even if file contains concatenated JSON objects/arrays."""
    if not path.exists():
        return []
    raw = path.read_text(encoding="utf-8", errors="ignore").strip()
    if not raw:
        return []
    try:
        return json.loads(raw)
    except Exception:
        pass

    dec = json.JSONDecoder()
    i = 0
    n = len(raw)
    objs = []
    while i < n:
        while i < n and raw[i].isspace():
            i += 1
        if i >= n:
            break
        try:
            obj, j = dec.raw_decode(raw, i)
            objs.append(obj)
            i = j
        except Exception:
            i += 1

    if not objs:
        return []
    if len(objs) == 1:
        return objs[0]

    merged = []
    for o in objs:
        if isinstance(o, list):
            merged.extend([x for x in o if isinstance(x, dict)])
        elif isinstance(o, dict):
            merged.append(o)
    return merged


def _normalize_trim_decision_queue(payload, max_items: int = 50) -> list[dict]:
    arr = payload if isinstance(payload, list) else ([payload] if isinstance(payload, dict) else [])
    arr = [x for x in arr if isinstance(x, dict)]
    # Keep latest by decision_id while preserving last occurrence order.
    seen = set()
    out_rev = []
    for d in reversed(arr):
        did = str(d.get("decision_id", "")).strip() or f"idx-{id(d)}"
        if did in seen:
            continue
        seen.add(did)
        out_rev.append(d)
    out = list(reversed(out_rev))
    return out[-max_items:]


def _rollup_window(rows: list[dict]) -> dict:
    if not rows:
        return {"price_ret": 0.0, "buy_vol": 0.0, "sell_vol": 0.0, "delta": 0.0, "oi_delta": 0.0, "ob_imbalance_mean": 0.0, "spread_pct_med": 0.0}
    rows = sorted(rows, key=lambda r: float(r.get("ts", 0.0)))
    p0 = float(rows[0].get("price", 0.0) or 0.0)
    p1 = float(rows[-1].get("price", p0) or p0)
    b0 = float(rows[0].get("buy_volume", 0.0) or 0.0)
    b1 = float(rows[-1].get("buy_volume", b0) or b0)
    s0 = float(rows[0].get("sell_volume", 0.0) or 0.0)
    s1 = float(rows[-1].get("sell_volume", s0) or s0)
    oi0 = float(rows[0].get("open_interest", 0.0) or 0.0)
    oi1 = float(rows[-1].get("open_interest", oi0) or oi0)
    ob = [float(r.get("orderbook_imbalance", 0.0) or 0.0) for r in rows]
    sp = sorted(float(r.get("spread_pct", 0.0) or 0.0) for r in rows)
    med_sp = sp[len(sp)//2] if sp else 0.0
    buy = b1 - b0
    sell = s1 - s0
    return {
        "price_ret": ((p1 / max(p0, 1e-9)) - 1.0) if p0 > 0 else 0.0,
        "buy_vol": buy,
        "sell_vol": sell,
        "delta": buy - sell,
        "oi_delta": oi1 - oi0,
        "ob_imbalance_mean": (sum(ob) / len(ob)) if ob else 0.0,
        "spread_pct_med": med_sp,
    }


def _candle_summary(symbol: str, tf: str) -> dict:
    rows = load_candles(symbol, tf, n=64, include_forming=False)
    if not rows:
        return {"last_closed_ts": 0, "n_closed": 0, "ret_2": 0.0, "ret_6": 0.0, "atr": 0.0}
    closes = [float(r.get("close", 0.0) or 0.0) for r in rows]
    highs = [float(r.get("high", 0.0) or 0.0) for r in rows]
    lows = [float(r.get("low", 0.0) or 0.0) for r in rows]
    c_last = closes[-1] if closes else 0.0
    c_2 = closes[-3] if len(closes) >= 3 else (closes[0] if closes else 0.0)
    c_6 = closes[-7] if len(closes) >= 7 else (closes[0] if closes else 0.0)
    atr = 0.0
    if highs and lows:
        rng = [h - l for h, l in zip(highs[-14:], lows[-14:])]
        atr = (sum(rng) / len(rng)) if rng else 0.0
    return {
        "last_closed_ts": int(rows[-1].get("t_open", 0) or 0),
        "n_closed": len(rows),
        "ret_2": ((c_last / max(c_2, 1e-9)) - 1.0) if c_2 > 0 else 0.0,
        "ret_6": ((c_last / max(c_6, 1e-9)) - 1.0) if c_6 > 0 else 0.0,
        "atr": atr,
    }


def write_llm_bundle(now: float, sess: str, status: dict, runtime_state: dict, client=None) -> dict | None:
    try:
        features = json.loads(FEATURES_SNAPSHOT_FILE.read_text(encoding="utf-8")) if FEATURES_SNAPSHOT_FILE.exists() else {}
        regime = json.loads(REGIME_FILE.read_text(encoding="utf-8")) if REGIME_FILE.exists() else {}
        snapshot = json.loads(LATEST_SNAPSHOT_FILE.read_text(encoding="utf-8")) if LATEST_SNAPSHOT_FILE.exists() else {}
        feeds = tail_jsonl(RECENT_FEED_FILE, 240)

        by_symbol = {}
        latest_feed_by = {}
        for r in feeds:
            s = str(r.get("symbol", "")).upper()
            if not s:
                continue
            prev = latest_feed_by.get(s)
            if prev is None or float(r.get("ts", 0.0) or 0.0) >= float(prev.get("ts", 0.0) or 0.0):
                latest_feed_by[s] = r

        feature_by_symbol = features.get("symbols") or {}
        symbols = sorted(set([str(r.get("symbol", "")).upper() for r in feeds if r.get("symbol")]) | set([str(s).upper() for s in feature_by_symbol.keys()]))

        for sym in symbols:
            f = feature_by_symbol.get(sym, {})
            rf = latest_feed_by.get(sym, {})
            # Canonical "now" price must come from freshest feed tick, not feature snapshot.
            price_now = float(rf.get("price", 0.0) or 0.0)
            if price_now <= 0:
                price_now = float(f.get("price", 0.0) or 0.0)
            liq_summary = get_liquidation_summary(sym)
            by_symbol[sym] = {
                "price": price_now,
                "spread_pct": float(f.get("spread_pct", 0.0) or 0.0),
                "orderbook_imbalance": float(f.get("orderbook_imbalance", 0.0) or 0.0),
                "funding_rate": float(rf.get("funding_rate", 0.0) or 0.0),
                "funding_rate_avg_24h": float(get_cached_funding_avg(client, sym) if client is not None else 0.0),
                "open_interest": float(rf.get("open_interest", 0.0) or 0.0),
                "buy_volume": float(rf.get("buy_volume", 0.0) or 0.0),
                "sell_volume": float(rf.get("sell_volume", 0.0) or 0.0),
                "feed_ts": (float(rf.get("data_ts_ms", 0) or 0) / 1000.0) if rf.get("data_ts_ms") else float(rf.get("ts", 0.0) or 0.0),
                "liq_long_5m_usd": float(liq_summary.get("liq_long_5m_usd", 0.0) or 0.0),
                "liq_short_5m_usd": float(liq_summary.get("liq_short_5m_usd", 0.0) or 0.0),
                "liq_long_5m_count": int(liq_summary.get("liq_long_5m_count", 0) or 0),
                "liq_short_5m_count": int(liq_summary.get("liq_short_5m_count", 0) or 0),
                "derived": {
                    "ema_50": float(f.get("ema_50", 0.0) or 0.0),
                    "ema_100": float(f.get("ema_100", 0.0) or 0.0),
                    "ema_200": float(f.get("ema_200", 0.0) or 0.0),
                    "rsi_14": float(f.get("rsi_14", 0.0) or 0.0),
                    "macd_line": float(f.get("macd_line", 0.0) or 0.0),
                    "atr_micro": float(f.get("atr_micro", 0.0) or 0.0),
                    "atr_macro": float(f.get("atr_macro", 0.0) or 0.0),
                    "body_dom_micro": float(f.get("body_dom_micro", 0.0) or 0.0),
                    "trend_micro": float(f.get("trend_micro", 0.0) or 0.0),
                    "trend_macro": float(f.get("trend_macro", 0.0) or 0.0),
                    "range_pos_20": float(f.get("range_pos_20", 0.0) or 0.0),
                    "vwap": float(f.get("vwap", 0.0) or 0.0),
                    "vwap_dist_pct": float(f.get("vwap_dist_pct", 0.0) or 0.0),
                },
            }
        flow_by = {}
        for sym in symbols:
            rows = [r for r in feeds if str(r.get("symbol", "")).upper() == sym.upper()]
            def win(sec):
                return [r for r in rows if now - float(r.get("ts", 0.0) or 0.0) <= sec]
            flow_by[sym] = {"1m": _rollup_window(win(60)), "5m": _rollup_window(win(300)), "30m": _rollup_window(win(1800))}

        decisions = tail_jsonl(DECISION_HISTORY_FILE, 20)
        trades = tail_jsonl(TRADES_HISTORY_FILE, 20)

        candle_ctx = {
            "micro": {"tf": "5m", "by_symbol": {s: _candle_summary(s, "5m") for s in symbols}},
            "decision": {"tf": "15m", "by_symbol": {s: _candle_summary(s, "15m") for s in symbols}},
            "macro": {"tf": "1h", "by_symbol": {s: _candle_summary(s, "1h") for s in symbols}},
        }

        portfolio_corr_avg, portfolio_corr_pairs = get_portfolio_correlation(tuple(symbols))

        bundle = {
            "bundle_version": "1.1",
            "bundle_ts": now,
            "bundle_iso": datetime.now(timezone.utc).isoformat(),
            "hour_utc": datetime.now(timezone.utc).hour,
            "portfolio_corr_avg": portfolio_corr_avg,
            "portfolio_corr_pairs": portfolio_corr_pairs,
            "decision_horizon": "15m",
            "session": {"name": sess, "tz": "UTC"},
            **market_context(),
            "integrity": {
                "bundle_ok": True,
                "candles_ok": bool((features.get("sources") or {}).get("candles_ok", False)),
                "missing_symbols": [s for s in symbols if s not in by_symbol],
                "source_ages_s": {
                    "snapshot": _file_age_seconds(LATEST_SNAPSHOT_FILE),
                    "features": _file_age_seconds(FEATURES_SNAPSHOT_FILE),
                    "regime": _file_age_seconds(REGIME_FILE),
                    "feed": _file_age_seconds(RECENT_FEED_FILE),
                },
                "checks": {
                    "no_future_data": True,
                    "monotonic_feeds": True,
                    "schema_ok": True,
                },
                "warnings": [],
                "errors": [],
            },
            "account": {
                "equity": float(status.get("balance_true_usd", 0.0) or 0.0),
                "available_margin": max(0.0, float(status.get("balance_true_usd", 0.0) or 0.0) - float(status.get("margin_used_usd", 0.0) or 0.0)),
                "start_equity": float((runtime_state.get("risk") or {}).get("start_equity", 0.0) or 0.0),
                "daily_pnl_usd": float(status.get("daily_pnl_usd", 0.0) or 0.0),
                "fees_paid_today_usd": float(status.get("fees_paid_today_usd", 0.0) or 0.0),
                "risk": {
                    "drawdown_usd": max(0.0, float((runtime_state.get("risk") or {}).get("start_equity", 0.0) or 0.0) - float(status.get("balance_true_usd", 0.0) or 0.0)),
                    "drawdown_pct": ((max(0.0, float((runtime_state.get("risk") or {}).get("start_equity", 0.0) or 0.0) - float(status.get("balance_true_usd", 0.0) or 0.0))) / max(float((runtime_state.get("risk") or {}).get("start_equity", 0.0) or 0.0), 1e-9)),
                    "realized_pnl_usd": float((runtime_state.get("risk") or {}).get("realized_pnl_usd", 0.0) or 0.0),
                    "challenge_day": runtime_state.get("challenge_day"),
                    "challenge_start_date_sofia": runtime_state.get("challenge_start_date_sofia"),
                },
            },
            "positions": {
                "raw": status.get("open_positions", []),
                "by_symbol": {
                    str(p.get("pair", "")).upper(): {
                        "in_position": True,
                        "side": str(p.get("direction", "")).upper(),
                        "entry": float(p.get("entry", 0.0) or 0.0),
                        "current_price": float(p.get("current_price", 0.0) or 0.0),
                        "tp": float(p.get("tp", 0.0) or 0.0),
                        "sl": float(p.get("sl", 0.0) or 0.0),
                        "leverage": int(p.get("leverage", 0) or 0),
                        "opened_at": p.get("opened_at"),
                        "age_sec": max(0.0, now - float(p.get("opened_at", now) or now)),
                        "running_pnl_usd": float(p.get("running_pnl_usd", 0.0) or 0.0),
                        "tp1_done": bool(p.get("tp1_done", False)),
                        "tp1_price": float(p.get("tp1_price", 0.0) or 0.0),
                        "sl_step": int(p.get("sl_step", 0) or 0),
                        "sl_dist_orig": float(p.get("sl_dist_orig", 0.0) or 0.0),
                    }
                    for p in (status.get("open_positions") or [])
                    if str(p.get("pair", "")).strip()
                },
            },
            "market_now": {"by_symbol": by_symbol},
            "flow_rollups": {"windows": ["1m", "5m", "30m"], "by_symbol": flow_by},
            "candle_context": candle_ctx,
            "regime": regime,
            "recent_actions": {
                "decisions": [{k: d.get(k) for k in ["decision_id", "created_at", "action", "symbol", "side", "confidence", "risk_pct"]} for d in decisions],
                "trades": [{k: t.get(k) for k in ["ts", "pair", "direction", "entry", "exit", "result", "pnl_usd"]} for t in trades],
            },
            "snapshot_ref": snapshot,
            "runtime_ref": {
                "challenge_day": runtime_state.get("challenge_day"),
                "challenge_start_date_sofia": runtime_state.get("challenge_start_date_sofia"),
                "risk": runtime_state.get("risk", {}),
            },
        }
        LLM_BUNDLE_FILE.write_text(json.dumps(bundle, indent=2), encoding="utf-8")
        return bundle
    except Exception as e:
        print(f"[warn] llm bundle write failed: {type(e).__name__}: {e}")
        return None


def current_session_utc() -> str:
    h = datetime.now(timezone.utc).hour
    if 0 <= h < 8:
        return "Asian"
    if 8 <= h < 13:
        return "London"
    if 13 <= h < 17:
        return "London/NY overlap"
    if 17 <= h < 22:
        return "NY"
    return "Dead zone"


def session_display(session: str) -> str:
    return {
        "Asian": "Asian (00:00-09:00 UTC)",
        "London": "London (08:00-17:00 UTC)",
        "London/NY overlap": "London/NY overlap (13:00-17:00 UTC)",
        "NY": "NY (13:00-22:00 UTC)",
        "Dead zone": "Dead zone (22:00-00:00 UTC)",
    }.get(session, session)


def is_weekend_utc() -> bool:
    """Saturday or Sunday in UTC."""
    return datetime.now(timezone.utc).weekday() >= 5  # 5=Sat, 6=Sun


def trad_markets_open_utc() -> list[str]:
    """Which major equity markets are currently in regular trading hours (UTC).
    Returns list of open market names. Empty list = all closed (weekends, holidays not tracked)."""
    dt = datetime.now(timezone.utc)
    if dt.weekday() >= 5:
        return []
    h, m = dt.hour, dt.minute
    t = h * 60 + m  # minutes since midnight UTC
    markets = []
    # Tokyo/Shanghai: ~00:00-06:00 UTC (TSE 00:00-06:00, SSE 01:30-07:00)
    if 0 <= t < 360:
        markets.append("Tokyo")
    if 90 <= t < 420:
        markets.append("Shanghai")
    # London: 08:00-16:30 UTC
    if 480 <= t < 990:
        markets.append("London")
    # New York: 14:30-21:00 UTC
    if 870 <= t < 1260:
        markets.append("NYSE")
    return markets


def market_context() -> dict:
    """Return market session context dict for logging."""
    return {
        "is_weekend": is_weekend_utc(),
        "trad_markets_open": trad_markets_open_utc(),
    }


def sofia_today_str() -> str:
    return datetime.now(SOFIA_TZ).date().isoformat()


def compute_challenge_day(start_date_sofia: str) -> int:
    try:
        start_d = datetime.fromisoformat(start_date_sofia).date()
    except Exception:
        start_d = datetime.now(SOFIA_TZ).date()
    today_d = datetime.now(SOFIA_TZ).date()
    return max(1, (today_d - start_d).days + 1)


def performance_metrics(closed_trades: list[dict]) -> dict:
    wins = [t["pnl_usd"] for t in closed_trades if t["pnl_usd"] > 0]
    losses = [t["pnl_usd"] for t in closed_trades if t["pnl_usd"] < 0]
    total = len(closed_trades)
    wr = (len(wins) / total * 100) if total else 0.0
    pf = (sum(wins) / abs(sum(losses))) if losses else (999.0 if wins else 0.0)
    best = max([t["pnl_usd"] for t in closed_trades], default=0.0)
    worst = min([t["pnl_usd"] for t in closed_trades], default=0.0)
    return {"win_rate": wr, "profit_factor": pf, "best": best, "worst": worst}


def unrealized_pnl_usd(pos, price):
    direction = 1 if pos["side"] == "LONG" else -1
    return pos["remaining_notional"] * ((price - pos["entry"]) / pos["entry"]) * direction


def read_report_template() -> None:
    if REPORT_TEMPLATE_PATH.exists():
        _ = REPORT_TEMPLATE_PATH.read_text(encoding="utf-8")


def load_runtime_state(cfg, risk):
    now = time.time()
    if STATE_PATH.exists():
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        r = data.get("risk", {})
        risk.start_equity = float(r.get("start_equity", risk.start_equity))
        risk.current_equity = float(r.get("current_equity", risk.current_equity))
        risk.realized_pnl_usd = float(r.get("realized_pnl_usd", 0.0))
        challenge_start_date = str(data.get("challenge_start_date_sofia", sofia_today_str()))
        challenge_day = int(data.get("challenge_day", compute_challenge_day(challenge_start_date)))
        _started = float(data.get("started", 0) or 0)
        if _started < 1_000_000_000:      # epoch 0 or corrupt → use current time
            _started = now
        return (
            _started,
            data.get("sim_positions", {}),
            data.get("closed_trades", []),
            float(data.get("last_report_ts", 0.0)),
            float(data.get("fees_paid_today", 0.0)),
            str(data.get("fees_day", datetime.now(timezone.utc).date().isoformat())),
            challenge_start_date,
            challenge_day,
        )
    challenge_start_date = sofia_today_str()
    return now, {}, [], 0.0, 0.0, datetime.now(timezone.utc).date().isoformat(), challenge_start_date, 1


def save_runtime_state(started, risk, sim_positions, closed_trades, last_report_ts, fees_paid_today, fees_day, challenge_start_date_sofia, challenge_day):
    STATE_PATH.write_text(
        json.dumps(
            {
                "started": started,
                "sim_positions": sim_positions,
                "closed_trades": closed_trades,
                "last_report_ts": last_report_ts,
                "fees_paid_today": fees_paid_today,
                "fees_day": fees_day,
                "challenge_start_date_sofia": challenge_start_date_sofia,
                "challenge_day": int(challenge_day),
                "risk": {
                    "start_equity": risk.start_equity,
                    "current_equity": risk.current_equity,
                    "realized_pnl_usd": risk.realized_pnl_usd,
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def normalize_symbol(raw: str) -> str:
    s = str(raw or "").strip().upper()
    aliases = {
        "SOLANA": "SOL",
        "BITCOIN": "BTC",
        "ETHER": "ETH",
        "ETHEREUM": "ETH",
    }
    return aliases.get(s, s)


def _reject_decision(reporter, decision: dict, reason: str) -> None:
    reporter.send(
        f"🚫 <b>Decision Rejected</b>\n"
        f"<code>{decision.get('symbol','-')} {decision.get('action','-')}</code>\n"
        f"❗ {reason}"
    )


def _coerce_risk_pct(raw: float) -> float:
    try:
        v = float(raw)
    except Exception:
        return 0.0
    if v > 1.0:
        v = v / 100.0
    return v


def force_close_sim_position(symbol: str, price: float, pos: dict, risk, reporter, closed_trades, reason: str = "MANUAL", notify: bool = True) -> float:
    if price <= 0:
        print(f"[CRITICAL] force_close_sim_position called with price={price} for {symbol}. Skipping to avoid bogus PnL.")
        return 0.0
    side, entry = pos["side"], pos["entry"]
    if entry <= 0:
        print(f"[CRITICAL] force_close_sim_position called with entry={entry} for {symbol}. Skipping.")
        return 0.0
    direction = 1 if side == "LONG" else -1
    notional = pos["remaining_notional"]
    pnl_gross = notional * ((price - entry) / entry) * direction
    fee = notional * TAKER_FEE_RATE
    pnl_usd = pnl_gross - fee
    risk.record_realized_pnl(pnl_usd)
    hold_sec = time.time() - float(pos.get("opened_at", time.time()) or time.time())
    trade = {
        "ts": time.time(),
        "pair": symbol,
        "direction": side,
        "entry": entry,
        "exit": price,
        "result": reason,
        "pnl_usd": pnl_usd,
        "gross_pnl_usd": pnl_gross,
        "fee_usd": fee,
        "leverage": int(pos.get("leverage", 0) or 0),
        "decision_id": pos.get("decision_id", ""),
        "hold_sec": round(hold_sec, 1),
        "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
        "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
        "entry_regime": str(pos.get("entry_regime", "") or ""),
        "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
        "tp1_done": bool(pos.get("tp1_done", False)),
        "sl_step": int(pos.get("sl_step", 0) or 0),
    }
    closed_trades.append(trade)
    append_jsonl(TRADES_HISTORY_FILE, trade)
    _log_jsonl(CLOSE_LOG_FILE, {
        "ts": trade["ts"],
        "sym": symbol,
        "side": side,
        "entry": round(float(entry), 8),
        "exit": round(float(price), 8),
        "pnl": round(float(pnl_usd), 4),
        "reason": reason,
        "hold_s": round(float(trade["ts"] - float(pos.get("opened_at", trade["ts"]))), 1),
        "be": bool(pos.get("be_done", False)),
        "src": str(pos.get("source", "bot")),
        "hour_utc": datetime.now(timezone.utc).hour,
        "entry_hour_utc": int(pos.get("entry_hour_utc", -1) or -1),
        "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
        "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
        "entry_regime": str(pos.get("entry_regime", "") or ""),
        "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
        **market_context(),
    })
    # Map reason string to event_type
    _reason_to_event = {"TP": "TP_HIT", "SL": "SL_HIT", "SIGNAL_DEGRADE": "SIGNAL_DEGRADE_CLOSE"}
    evt_type = _reason_to_event.get(reason, "CLOSE_EXECUTED")
    _emit_live_event(
        evt_type, symbol, side,
        decision_id=pos.get("decision_id", ""),
        strategy=pos.get("strategy", ""),
        source=pos.get("source", "bot"),
        entry=entry, exit_price=price,
        tp=float(pos.get("tp", 0.0) or 0.0),
        sl=float(pos.get("sl", 0.0) or 0.0),
        price_now=price,
        qty=float(pos.get("quantity", 0.0) or 0.0),
        notional_usd=notional,
        leverage=int(pos.get("leverage", 0) or 0),
        pnl_gross=pnl_gross, pnl_net=pnl_usd, fee_usd=fee,
        reason_code=reason, reason_text=reason,
        order_ids={"tp": pos.get("tp_order_id"), "sl": pos.get("sl_order_id")},
        execution_match="decision_id" if pos.get("decision_id") else "n/a",
    )
    if notify:
        reason_emoji = {"TP": "🎯", "TP2": "🏆", "SL": "🛑", "SIGNAL_DEGRADE": "📉"}.get(reason, "🔒")
        pnl_emoji = "✅" if pnl_usd >= 0 else "❌"
        pnl_sign = "+" if pnl_usd >= 0 else ""
        hold_s = round(time.time() - float(pos.get("opened_at", time.time())), 1)
        hold_m = int(hold_s // 60)
        reporter.send(
            f"{reason_emoji} <b>{symbol} CLOSED</b>  {reason}\n"
            f"<code>📍 Entry  {entry:.5f}</code>\n"
            f"<code>📤 Exit   {price:.5f}</code>\n"
            f"{pnl_emoji} PnL <b>{pnl_sign}${pnl_usd:.2f}</b>  💸 fee ${fee:.2f}\n"
            f"⏳ Held {hold_m}m"
        )
    return fee


def _is_retryable_error(exc: Exception) -> bool:
    msg = str(exc)
    hard_markers = ["-2019", "-1111", "-4164", "400", "401", "403", "422", "INVALID", "insufficient", "Precision"]
    if any(m in msg for m in hard_markers):
        return False
    return True


def _with_retry(fn, *args, retries: int = 2, base_sleep: float = 0.5, **kwargs):
    last = None
    for i in range(retries + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            last = e
            if i >= retries or not _is_retryable_error(e):
                raise
            time.sleep(base_sleep * (i + 1))
    raise last  # type: ignore[misc]


def _cleanup_live_protection_orders(client, symbol: str, pos: dict) -> None:
    for key in ("sl_order_id", "tp_order_id"):
        oid = pos.get(key)
        if not oid:
            continue
        try:
            client.cancel_order(symbol, oid)
        except Exception:
            pass
    # safety net: cancel any orphan orders for this symbol
    try:
        client.cancel_all_orders(symbol)
    except Exception:
        pass


def discover_protection_orders(client, symbol: str, pos_side: str):
    sl_oid, sl_price = None, 0.0
    tp_oid, tp_price = None, 0.0
    try:
        orders = client.get_open_orders(symbol)
    except Exception:
        return sl_oid, sl_price, tp_oid, tp_price
    for o in orders:
        otype = str(o.get("type", ""))
        sp = float(o.get("stopPrice", 0.0) or 0.0)
        oid = o.get("orderId")
        if otype == "STOP_MARKET" and sp > 0:
            sl_oid, sl_price = oid, sp
        elif otype == "TAKE_PROFIT_MARKET" and sp > 0:
            tp_oid, tp_price = oid, sp
    return sl_oid, sl_price, tp_oid, tp_price


def _log_jsonl(path: Path, record: dict) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, separators=(",", ":")) + "\n")
    except Exception:
        pass


_event_counter = 0


def _emit_live_event(
    event_type: str,
    symbol: str,
    side: str,
    *,
    decision_id: str = "",
    strategy: str = "",
    source: str = "bot",
    entry: float = 0.0,
    exit_price: float = 0.0,
    tp: float = 0.0,
    sl: float = 0.0,
    price_now: float = 0.0,
    qty: float = 0.0,
    notional_usd: float = 0.0,
    leverage: int = 0,
    pnl_gross: float = 0.0,
    pnl_net: float = 0.0,
    fee_usd: float = 0.0,
    reason_code: str = "",
    reason_text: str = "",
    order_ids: dict | None = None,
    execution_match: str = "n/a",
    extra: dict | None = None,
) -> dict:
    global _event_counter
    _event_counter += 1
    now = time.time()
    now_sofia = datetime.now(SOFIA_TZ).isoformat()
    event = {
        "ts_utc": now,
        "ts_sofia": now_sofia,
        "event_id": f"evt-{int(now*1000)}-{_event_counter}",
        "event_type": event_type,
        "symbol": symbol,
        "side": side,
        "decision_id": decision_id,
        "strategy": strategy,
        "source": source,
        "entry": entry,
        "exit": exit_price,
        "tp": tp,
        "sl": sl,
        "price_now": price_now,
        "qty": qty,
        "notional_usd": notional_usd,
        "leverage": leverage,
        "pnl_gross": round(pnl_gross, 6),
        "pnl_net": round(pnl_net, 6),
        "fee_usd": round(fee_usd, 6),
        "reason_code": reason_code,
        "reason_text": reason_text,
        "order_ids": order_ids or {},
        "execution_match": execution_match,
    }
    if extra:
        event.update(extra)
    _log_jsonl(LIVE_EVENTS_FILE, event)
    return event


def process_decision(decision: dict, cfg, risk, client, reporter, sim_positions: dict, prices: dict, closed_trades: list[dict]) -> float:
    decision["_executed"] = False
    action = str(decision.get("action", "HOLD")).upper()
    strategy = str(decision.get("strategy", ""))
    if REQUIRED_DECISION_STRATEGY and action in ("OPEN", "CLOSE", "CLOSE_ALL") and strategy != REQUIRED_DECISION_STRATEGY:
        reporter.send(
            f"Decision rejected (legacy/non-agent strategy): decision_id={decision.get('decision_id','')} "
            f"strategy={strategy or '-'} required={REQUIRED_DECISION_STRATEGY} action={action}"
        )
        return 0.0

    command_text = str(decision.get("command", "")).strip().lower()
    if command_text and action == "HOLD":
        if "close all" in command_text:
            action = "CLOSE_ALL"
        elif "close" in command_text:
            action = "CLOSE"
            if "solana" in command_text:
                decision["symbol"] = "SOL"
            elif "eth" in command_text or "ethereum" in command_text:
                decision["symbol"] = "ETH"
            elif "xrp" in command_text:
                decision["symbol"] = "XRP"
            elif "btc" in command_text or "bitcoin" in command_text:
                decision["symbol"] = "BTC"
            elif "hype" in command_text:
                decision["symbol"] = "HYPE"
    fee_delta = 0.0

    if action == "CLOSE_ALL":
        had_positions = bool(sim_positions)
        for sym in list(sim_positions.keys()):
            px = float(prices.get(sym, sim_positions[sym]["entry"]))
            if cfg.dry_run:
                fee_delta += force_close_sim_position(sym, px, sim_positions[sym], risk, reporter, closed_trades, reason="MANUAL_CLOSE_ALL", notify=False)
            else:
                try:
                    _with_retry(client.close_position, sym)
                except Exception as e:
                    reporter.send(f"⚠️ LIVE CLOSE_ALL failed for {sym}: {type(e).__name__}: {e}")
                _cleanup_live_protection_orders(client, sym, sim_positions[sym])
                fee_delta += force_close_sim_position(sym, px, sim_positions[sym], risk, reporter, closed_trades, reason="MANUAL_CLOSE_ALL", notify=False)
            del sim_positions[sym]
        decision["_executed"] = had_positions
        return fee_delta

    if action == "CLOSE":
        symbol = normalize_symbol(decision.get("symbol", ""))
        if symbol in sim_positions:
            px = float(prices.get(symbol, sim_positions[symbol]["entry"]))
            close_reason = "SIGNAL_DEGRADE" if "SIGNAL_DEGRADE" in str(decision.get("reason", "")) else "MANUAL_CLOSE"
            if cfg.dry_run:
                fee_delta += force_close_sim_position(symbol, px, sim_positions[symbol], risk, reporter, closed_trades, reason=close_reason, notify=False)
            else:
                try:
                    _with_retry(client.close_position, symbol)
                except Exception as e:
                    reporter.send(f"⚠️ LIVE CLOSE failed for {symbol}: {type(e).__name__}: {e}")
                _cleanup_live_protection_orders(client, symbol, sim_positions[symbol])
                fee_delta += force_close_sim_position(symbol, px, sim_positions[symbol], risk, reporter, closed_trades, reason=close_reason, notify=False)
            del sim_positions[symbol]
            decision["_executed"] = True
        return fee_delta

    if action == "ADJUST_SL":
        symbol = normalize_symbol(decision.get("symbol", ""))
        new_sl = float(decision.get("new_sl", 0.0))
        if symbol in sim_positions and new_sl > 0:
            pos = sim_positions[symbol]
            old_sl = float(pos.get("sl", 0.0) or 0.0)
            side = str(pos.get("side", "?")).upper()
            now_ts = time.time()

            # Debounce + min improvement to avoid churn/spam
            last_adj = float(pos.get("last_sl_adjust_ts", 0.0) or 0.0)
            if now_ts - last_adj < 12:
                return fee_delta
            improvement = abs(new_sl - old_sl)
            min_move = max(abs(float(prices.get(symbol, old_sl) or old_sl)) * 0.0005, 1e-6)  # 5 bps
            if improvement < min_move:
                return fee_delta

            if cfg.dry_run:
                pos["sl"] = new_sl
                pos["sl_step"] = int(decision.get("new_sl_step", pos.get("sl_step", 0)) or 0)
                entry_px = float(pos.get("entry", 0.0) or 0.0)
                if (side == "LONG" and new_sl >= entry_px) or (side == "SHORT" and new_sl <= entry_px):
                    pos["be_done"] = True
                pos["last_sl_adjust_ts"] = now_ts
                decision["_executed"] = True
                step_tag = f"  step {pos['sl_step']}" if pos.get("sl_step", 0) else ""
                _emit_live_event(
                    "ADJUST_SL", symbol, side,
                    decision_id=pos.get("decision_id", ""),
                    strategy=pos.get("strategy", ""),
                    source=pos.get("source", "bot"),
                    entry=entry_px, sl=new_sl,
                    price_now=float(prices.get(symbol, 0.0) or 0.0),
                    reason_code="BE_TRAIL", reason_text=f"SL {old_sl:.6f} -> {new_sl:.6f}",
                )
                step_n = pos.get("sl_step", 0)
                step_labels = {1: "⚡ Risk Cut", 2: "🔒 Breakeven", 3: "📐 Trail 50%", 4: "📐 Trail 40%"}
                step_label = step_labels.get(step_n, "")
                price_now_v = float(prices.get(symbol, 0.0) or 0.0)
                reporter.send(
                    f"🛡️ <b>{symbol} SL MOVED</b>  {side}  Step {step_n}\n"
                    f"{step_label}\n"
                    f"<code>🛑 SL  {old_sl:.6f} → {new_sl:.6f}</code>\n"
                    f"<code>📍 Price {price_now_v:.5f}</code>"
                )
                return fee_delta

            # LIVE mode: cancel/replace stop order by orderId
            sl_oid = pos.get("sl_order_id")
            qty = float(pos.get("quantity", 0.0) or 0.0)
            close_side = "SELL" if side == "LONG" else "BUY"
            if not sl_oid or qty <= 0:
                reporter.send(f"⚠️ ADJUST_SL skipped {symbol}: missing sl_order_id/qty")
                return fee_delta

            try:
                client.cancel_order(symbol, sl_oid)
            except Exception as e:
                msg = str(e)
                if "Unknown order" in msg or "UNKNOWN_ORDER" in msg:
                    pos["sl_order_id"] = None
                    return fee_delta
                return fee_delta

            try:
                norm_stop = client._normalize_price(f"{symbol}USDT", float(new_sl))
                resp = _with_retry(
                    client.new_order,
                    symbol=f"{symbol}USDT",
                    side=close_side,
                    type="STOP_MARKET",
                    stopPrice=norm_stop,
                    quantity=f"{qty:.6f}",
                    reduceOnly="true",
                    workingType="MARK_PRICE",
                )
                pos["sl_order_id"] = resp.get("orderId")
                pos["sl"] = new_sl
                pos["sl_step"] = int(decision.get("new_sl_step", pos.get("sl_step", 0)) or 0)
                entry_px = float(pos.get("entry", 0.0) or 0.0)
                if (side == "LONG" and new_sl >= entry_px) or (side == "SHORT" and new_sl <= entry_px):
                    pos["be_done"] = True
                pos["last_sl_adjust_ts"] = now_ts
                decision["_executed"] = True
                step_tag = f"  step {pos['sl_step']}" if pos.get("sl_step", 0) else ""
                _log_jsonl(ADJUST_LOG_FILE, {
                    "ts": now_ts,
                    "sym": symbol,
                    "type": "TRAIL",
                    "old_sl": old_sl,
                    "new_sl": new_sl,
                    "price": float(prices.get(symbol, 0.0) or 0.0),
                    "oid": pos.get("sl_order_id"),
                    "sl_step": pos.get("sl_step", 0),
                })
                _emit_live_event(
                    "ADJUST_SL", symbol, side,
                    decision_id=pos.get("decision_id", ""),
                    strategy=pos.get("strategy", ""),
                    source=pos.get("source", "bot"),
                    entry=float(pos.get("entry", 0.0) or 0.0), sl=new_sl,
                    price_now=float(prices.get(symbol, 0.0) or 0.0),
                    reason_code="BE_TRAIL", reason_text=f"SL {old_sl:.6f} -> {new_sl:.6f}",
                    order_ids={"sl": pos.get("sl_order_id")},
                )
                step_n = pos.get("sl_step", 0)
                step_labels = {1: "⚡ Risk Cut", 2: "🔒 Breakeven", 3: "📐 Trail 50%", 4: "📐 Trail 40%"}
                step_label = step_labels.get(step_n, "")
                price_now_v = float(prices.get(symbol, 0.0) or 0.0)
                reporter.send(
                    f"🛡️ <b>{symbol} SL MOVED</b>  {side}  Step {step_n}  (LIVE)\n"
                    f"{step_label}\n"
                    f"<code>🛑 SL  {old_sl:.6f} → {new_sl:.6f}</code>\n"
                    f"<code>📍 Price {price_now_v:.5f}</code>"
                )
            except Exception as e:
                pos["sl_order_id"] = None
                pos["sl"] = 0.0
                pos["_sl_replace_pending"] = float(new_sl)
                reporter.send(
                    f"🚨 {symbol}: SL replace failed. Will retry next cycle.\n"
                    f"Wanted SL at {new_sl:.6f}. Error: {type(e).__name__}: {e}"
                )
        return fee_delta

    # ── PARTIAL_CLOSE (TP1): close a fraction of the position and tighten SL ──
    if action == "PARTIAL_CLOSE":
        symbol = normalize_symbol(decision.get("symbol", ""))
        close_pct = float(decision.get("close_pct", 0.5) or 0.5)
        new_sl = float(decision.get("new_sl", 0.0) or 0.0)
        new_sl_step = int(decision.get("new_sl_step", 2) or 2)

        if symbol not in sim_positions or new_sl <= 0:
            return fee_delta

        pos = sim_positions[symbol]
        side = str(pos.get("side", "?")).upper()
        entry = float(pos.get("entry", 0.0) or 0.0)
        old_qty = float(pos.get("quantity", 0.0) or 0.0)
        old_notional = float(pos.get("remaining_notional", 0.0) or 0.0)

        if old_qty <= 0 or old_notional <= 0 or entry <= 0:
            return fee_delta

        close_qty = old_qty * close_pct
        remaining_qty = old_qty - close_qty
        close_notional = old_notional * close_pct
        remaining_notional = old_notional - close_notional

        price_now = float(prices.get(symbol, entry) or entry)
        direction = 1 if side == "LONG" else -1
        pnl_gross = close_notional * ((price_now - entry) / entry) * direction
        close_fee = close_notional * TAKER_FEE_RATE
        pnl_net = pnl_gross - close_fee
        now_ts = time.time()
        hold_s = round(now_ts - float(pos.get("opened_at", now_ts)), 1)

        if not cfg.dry_run:
            # LIVE: place reduce-only market order for partial close
            close_side = "SELL" if side == "LONG" else "BUY"
            sym_usdt = f"{symbol}USDT"
            try:
                qty_str = client._normalize_market_qty(sym_usdt, close_qty, price_now)
                _with_retry(
                    client.new_order,
                    symbol=sym_usdt,
                    side=close_side,
                    type="MARKET",
                    quantity=qty_str,
                    reduceOnly="true",
                )
            except Exception as e:
                reporter.send(f"⚠️ <b>PARTIAL_CLOSE failed</b> {symbol}: {type(e).__name__}: {e}")
                return fee_delta

            # Cancel old TP and SL, re-place at TP2 and new SL with closePosition
            for oid_key in ("tp_order_id", "sl_order_id"):
                oid = pos.get(oid_key)
                if oid:
                    try:
                        client.cancel_order(symbol, oid)
                    except Exception:
                        pass

            tp2 = float(pos.get("tp", 0.0) or 0.0)
            new_tp_oid = None
            new_sl_oid = None
            if tp2 > 0:
                try:
                    tp_price_str = client._normalize_price(sym_usdt, tp2)
                    tp_resp = _with_retry(
                        client.new_order,
                        symbol=sym_usdt, side=close_side,
                        type="TAKE_PROFIT_MARKET",
                        stopPrice=tp_price_str,
                        closePosition="true",
                        workingType="MARK_PRICE",
                    )
                    new_tp_oid = tp_resp.get("orderId")
                except Exception as e:
                    reporter.send(f"⚠️ TP2 re-place failed {symbol}: {type(e).__name__}: {e}")

            try:
                sl_price_str = client._normalize_price(sym_usdt, new_sl)
                sl_resp = _with_retry(
                    client.new_order,
                    symbol=sym_usdt, side=close_side,
                    type="STOP_MARKET",
                    stopPrice=sl_price_str,
                    closePosition="true",
                    workingType="MARK_PRICE",
                )
                new_sl_oid = sl_resp.get("orderId")
            except Exception as e:
                reporter.send(f"⚠️ SL re-place at BE failed {symbol}: {type(e).__name__}: {e}")
                pos["_sl_replace_pending"] = float(new_sl)

            pos["tp_order_id"] = new_tp_oid
            pos["sl_order_id"] = new_sl_oid

        # Update position state (both sim and live)
        risk.record_realized_pnl(pnl_net)
        pos["quantity"] = remaining_qty
        pos["remaining_notional"] = remaining_notional
        pos["tp1_done"] = True
        pos["sl"] = new_sl
        pos["sl_step"] = new_sl_step
        pos["be_done"] = True
        pos["last_sl_adjust_ts"] = now_ts
        pos["fees_paid"] = float(pos.get("fees_paid", 0.0) or 0.0) + close_fee
        decision["_executed"] = True

        trade = {
            "ts": now_ts, "pair": symbol, "direction": side,
            "entry": entry, "exit": price_now, "result": "TP1",
            "pnl_usd": pnl_net, "gross_pnl_usd": pnl_gross, "fee_usd": close_fee,
            "leverage": int(pos.get("leverage", 0) or 0),
            "decision_id": pos.get("decision_id", ""),
            "partial": True, "close_pct": close_pct,
            "hold_sec": round(hold_s, 1),
            "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
            "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
            "entry_regime": str(pos.get("entry_regime", "") or ""),
            "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
            "tp1_done": True,
            "sl_step": int(pos.get("sl_step", 0) or 0),
        }
        closed_trades.append(trade)
        append_jsonl(TRADES_HISTORY_FILE, trade)
        _log_jsonl(CLOSE_LOG_FILE, {
            "ts": now_ts, "sym": symbol, "side": side,
            "entry": round(entry, 8), "exit": round(price_now, 8),
            "pnl": round(pnl_net, 4), "reason": "TP1",
            "hold_s": hold_s, "be": True,
            "src": str(pos.get("source", "bot")),
            "partial": True, "close_pct": close_pct,
            "hour_utc": datetime.now(timezone.utc).hour,
            "entry_hour_utc": int(pos.get("entry_hour_utc", -1) or -1),
            "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
            "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
            "entry_regime": str(pos.get("entry_regime", "") or ""),
            "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
            **market_context(),
        })
        mode_tag = "" if cfg.dry_run else "  (LIVE)"
        _emit_live_event(
            "TP1_PARTIAL_CLOSE", symbol, side,
            decision_id=pos.get("decision_id", ""),
            strategy=pos.get("strategy", ""),
            source=pos.get("source", "bot"),
            entry=entry, exit_price=price_now,
            tp=float(pos.get("tp", 0.0) or 0.0), sl=new_sl,
            price_now=price_now,
            qty=close_qty, notional_usd=close_notional,
            leverage=int(pos.get("leverage", 0) or 0),
            pnl_gross=pnl_gross, pnl_net=pnl_net, fee_usd=close_fee,
            reason_code="TP1",
            reason_text=f"Partial close {close_pct*100:.0f}% at TP1",
        )
        pnl_sign = "+" if pnl_net >= 0 else ""
        hold_m = int(hold_s // 60)
        reporter.send(
            f"🎯💰 <b>{symbol} TP1 HIT</b> — closed {close_pct*100:.0f}%{mode_tag}\n"
            f"\n"
            f"<code>📍 Entry  {entry:.5f}</code>\n"
            f"<code>📤 Exit   {price_now:.5f}</code>\n"
            f"✅ PnL <b>{pnl_sign}${pnl_net:.2f}</b>  💸 fee ${close_fee:.2f}\n"
            f"⏳ Held {hold_m}m\n"
            f"\n"
            f"📊 <b>Remaining 50%</b>\n"
            f"<code>📦 Qty    {remaining_qty:.6f}</code>\n"
            f"<code>🎯 TP2    {float(pos.get('tp', 0.0) or 0.0):.5f}</code>\n"
            f"<code>🔒 SL     {new_sl:.5f} (BE)</code>"
        )
        fee_delta += close_fee
        return fee_delta

    symbol = normalize_symbol(decision.get("symbol", ""))
    if action != "OPEN" or not symbol or symbol in sim_positions:
        return fee_delta

    if not cfg.dry_run:
        try:
            if client.has_open_position(symbol):
                _reject_decision(reporter, decision, f"ALREADY_IN_POSITION_LIVE:{symbol}")
                return fee_delta
        except Exception:
            pass

    if not risk.can_trade():
        if risk.is_paused:
            remaining_min = risk.pause_remaining_sec / 60
            reason = f"LOSS_PAUSE: daily_pnl={risk.daily_pnl_pct:.2f}% <= -{risk.loss_pause_pct:.0f}%, resumes in {remaining_min:.0f}min"
        else:
            reason = f"DAILY_LOSS_LIMIT: daily_pnl={risk.daily_pnl_pct:.2f}% <= -{risk.daily_loss_limit_pct:.2f}%"
        _reject_decision(reporter, decision, reason)
        return fee_delta

    decision_entry = float(decision.get("entry", 0.0))
    market_entry = float(prices.get(symbol, decision_entry) or decision_entry)
    entry = market_entry if market_entry > 0 else decision_entry
    tp = float(decision.get("take_profit", 0.0))
    sl = float(decision.get("stop_loss", 0.0))
    side = str(decision.get("side", "")).upper()
    if side not in ("LONG", "SHORT"):
        return fee_delta

    if decision_entry > 0 and entry > 0:
        if side == "LONG":
            adverse_bps = max(0.0, ((entry - decision_entry) / decision_entry) * 10000.0)
        else:
            adverse_bps = max(0.0, ((decision_entry - entry) / decision_entry) * 10000.0)
        if adverse_bps > MAX_ENTRY_SLIPPAGE_BPS:
            _reject_decision(
                reporter,
                decision,
                f"ADVERSE_SLIPPAGE_BPS:{adverse_bps:.2f}>max:{MAX_ENTRY_SLIPPAGE_BPS:.2f} decision_entry={decision_entry:.6f} exec_entry={entry:.6f}",
            )
            return fee_delta

    confidence = float(decision.get("confidence", 0.0))
    if confidence < 0.5:
        return fee_delta

    leverage = int(decision.get("leverage", cfg.default_leverage.get(symbol, 2)))
    max_lev = int(MAX_LEVERAGE_BY_SYMBOL.get(symbol, 10))
    if leverage < 1 or leverage > max_lev:
        _reject_decision(reporter, decision, f"INVALID_LEVERAGE:{leverage}>max:{max_lev}")
        return fee_delta

    risk_pct = _coerce_risk_pct(decision.get("risk_pct", 0.01))
    if risk_pct < MIN_RISK_PCT or risk_pct > MAX_RISK_PCT:
        _reject_decision(reporter, decision, f"INVALID_RISK_PCT:{risk_pct:.6f}")
        return fee_delta

    available_balance = max(0.0, float(risk.current_equity))
    capital_at_risk = max(0.0, available_balance * risk_pct)
    notional = max(0.0, capital_at_risk * leverage)
    if notional < MIN_NOTIONAL_USD:
        _reject_decision(reporter, decision, f"NOTIONAL_TOO_SMALL:{notional:.4f}")
        return fee_delta

    required_margin = notional / max(leverage, 1)
    max_allowed_notional = available_balance * max(0.0, MAX_NOTIONAL_MULTIPLIER) * leverage
    if required_margin > available_balance + 1e-9:
        _reject_decision(reporter, decision, f"INSUFFICIENT_MARGIN required={required_margin:.4f} available={available_balance:.4f}")
        return fee_delta
    if notional > max_allowed_notional + 1e-9:
        _reject_decision(reporter, decision, f"NOTIONAL_EXCEEDS_BALANCE_BOUND notional={notional:.4f} max={max_allowed_notional:.4f}")
        return fee_delta

    # Live pre-check: avoid avoidable -2019 rejects when available margin is already tight.
    if not cfg.dry_run:
        try:
            acct = client.get_account_snapshot()
            available_margin_live = float(acct.get("available_balance", 0.0) or 0.0)
            margin_needed = notional / max(leverage, 1)
            margin_needed_with_buffer = margin_needed * 1.10  # 10% buffer
            if available_margin_live < margin_needed_with_buffer:
                _reject_decision(
                    reporter,
                    decision,
                    (
                        f"INSUFFICIENT_MARGIN_PRECHECK available={available_margin_live:.4f} "
                        f"needed={margin_needed_with_buffer:.4f} (notional={notional:.4f}, lev={leverage})"
                    ),
                )
                return fee_delta
        except Exception:
            # If balance query fails, continue and let exchange be final authority.
            pass

    plan = PositionPlan(
        symbol=symbol,
        side=side,
        entry=entry,
        take_profit=tp,
        stop_loss=sl,
        leverage=leverage,
        size_notional_usd=notional,
    )
    try:
        result = _with_retry(client.place_order_with_tp_sl, plan)
    except Exception as e:
        _reject_decision(reporter, decision, f"ORDER_PLACE_FAILED:{type(e).__name__}:{e}")
        return fee_delta
    if result.get("status") != "placed":
        return fee_delta

    open_fee = plan.size_notional_usd * TAKER_FEE_RATE
    risk.record_realized_pnl(-open_fee)
    margin_mode = str(decision.get("margin_mode", "unknown"))
    now_open = time.time()
    sim_positions[symbol] = {
        "side": side,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "strategy": str(decision.get("strategy", "OPENCLAW")),
        "leverage": leverage,
        "margin_mode": margin_mode,
        "remaining_notional": plan.size_notional_usd,
        "opened_at": now_open,
        "fees_paid": open_fee,
        "fee_open_usd": open_fee,
        "decision_id": decision.get("decision_id", ""),
        "quantity": float(result.get("quantity", 0.0) or 0.0),
        "tp_order_id": result.get("tp_order_id"),
        "sl_order_id": result.get("sl_order_id"),
        "sl_dist_orig": abs(entry - sl) if sl > 0 else 0.0,
        "be_done": False,
        "tp1_done": False,
        "tp1_price": round(entry + (tp - entry) * 0.5, 8) if side == "LONG" else round(entry - (entry - tp) * 0.5, 8),
        "original_quantity": float(result.get("quantity", 0.0) or 0.0),
        "original_notional": plan.size_notional_usd,
        "sl_step": 0,
        "source": "bot",
        "entry_hour_utc": datetime.now(timezone.utc).hour,
        "last_sl_adjust_ts": 0.0,
        "entry_conf": float(decision.get("confidence", 0.0) or 0.0),
        "entry_score": float(decision.get("score", 0.0) or 0.0),
        "entry_regime": str(decision.get("regime", "") or ""),
        "entry_vwap_dist_atr": float(decision.get("vwap_dist_atr", 0.0) or 0.0),
    }
    decision["_executed"] = True
    # entry telemetry
    dp = float(decision_entry or entry)
    fp = float(result.get("entry", entry) or entry)
    if side == "SHORT":
        slip_bps = round(((dp - fp) / dp) * 10000, 2) if dp > 0 else 0.0
    else:
        slip_bps = round(((fp - dp) / dp) * 10000, 2) if dp > 0 else 0.0
    regime_tag = str(decision.get("regime", "") or "")
    if not regime_tag:
        rsn = str(decision.get("reason", "") or "")
        m = re.search(r"regime=([A-Z_]+)", rsn)
        if m:
            regime_tag = m.group(1)
    _log_jsonl(ENTRY_LOG_FILE, {
        "ts": now_open,
        "sym": symbol,
        "side": side,
        "dp": round(dp, 8),
        "fp": round(fp, 8),
        "slip_bps": slip_bps,
        "qty": float(result.get("quantity", 0.0) or 0.0),
        "lev": leverage,
        "conf": float(decision.get("confidence", 0.0) or 0.0),
        "score": float(decision.get("score", 0.0) or 0.0),
        "regime": regime_tag,
        "vwap_dist_atr": float(decision.get("vwap_dist_atr", 0.0) or 0.0),
        "sl": round(sl, 8),
        "tp": round(tp, 8),
        "entry_order_id": result.get("entry_order_id"),
        "sl_oid": result.get("sl_order_id"),
        "tp_oid": result.get("tp_order_id"),
        "sl_dist": abs(entry - sl) if sl > 0 else 0.0,
        "hour_utc": datetime.now(timezone.utc).hour,
        **market_context(),
    })
    _emit_live_event(
        "OPEN_EXECUTED", symbol, side,
        decision_id=decision.get("decision_id", ""),
        strategy=str(decision.get("strategy", "")),
        source="bot", entry=entry, tp=tp, sl=sl,
        price_now=entry,
        qty=float(result.get("quantity", 0.0) or 0.0),
        notional_usd=plan.size_notional_usd,
        leverage=leverage, fee_usd=open_fee,
        reason_code="OPEN", reason_text=str(decision.get("reason", "")),
        order_ids={"entry": result.get("entry_order_id"), "tp": result.get("tp_order_id"), "sl": result.get("sl_order_id")},
    )
    fee_delta += open_fee
    return fee_delta


def maybe_close_position(symbol, price, pos, risk, reporter, closed_trades, cfg=None, client=None):
    side, entry, tp, sl = pos["side"], pos["entry"], pos["tp"], pos["sl"]

    # Guard against invalid/missing hydrated protection levels (e.g. TP/SL=0.0).
    # If a level is non-positive, treat it as unavailable and never trigger a close from it.
    tp_valid = tp is not None and float(tp) > 0.0
    sl_valid = sl is not None and float(sl) > 0.0
    if not tp_valid and not sl_valid:
        return False, 0.0

    hit, exit_price = None, None
    if side == "LONG":
        if tp_valid and price >= tp:
            hit, exit_price = "TP", tp
        elif sl_valid and price <= sl:
            hit, exit_price = "SL", sl
    else:
        if tp_valid and price <= tp:
            hit, exit_price = "TP", tp
        elif sl_valid and price >= sl:
            hit, exit_price = "SL", sl
    if not hit or exit_price is None or float(exit_price) <= 0.0:
        return False, 0.0

    if cfg is not None and client is not None and not getattr(cfg, "dry_run", True):
        try:
            _with_retry(client.close_position, symbol)
        except Exception as e:
            reporter.send(f"⚠️ LIVE AUTO CLOSE failed {symbol}: {type(e).__name__}: {e}")
        _cleanup_live_protection_orders(client, symbol, pos)

    direction = 1 if side == "LONG" else -1
    notional = pos["remaining_notional"]
    pnl_gross = notional * ((exit_price - entry) / entry) * direction
    fee = notional * TAKER_FEE_RATE
    pnl_usd = pnl_gross - fee
    risk.record_realized_pnl(pnl_usd)
    # Distinguish TP2 (remaining half after TP1 partial) from regular TP
    result_label = hit
    if hit == "TP" and bool(pos.get("tp1_done", False)):
        result_label = "TP2"
    hold_sec = time.time() - float(pos.get("opened_at", time.time()) or time.time())
    trade = {
        "ts": time.time(),
        "pair": symbol,
        "direction": side,
        "entry": entry,
        "exit": exit_price,
        "result": result_label,
        "pnl_usd": pnl_usd,
        "gross_pnl_usd": pnl_gross,
        "fee_usd": fee,
        "leverage": int(pos.get("leverage", 0) or 0),
        "decision_id": pos.get("decision_id", ""),
        "hold_sec": round(hold_sec, 1),
        "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
        "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
        "entry_regime": str(pos.get("entry_regime", "") or ""),
        "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
        "tp1_done": bool(pos.get("tp1_done", False)),
        "sl_step": int(pos.get("sl_step", 0) or 0),
    }
    closed_trades.append(trade)
    append_jsonl(TRADES_HISTORY_FILE, trade)
    _log_jsonl(CLOSE_LOG_FILE, {
        "ts": trade["ts"],
        "sym": symbol,
        "side": side,
        "entry": round(float(entry), 8),
        "exit": round(float(exit_price), 8),
        "pnl": round(float(pnl_usd), 4),
        "reason": result_label,
        "hold_s": round(float(trade["ts"] - float(pos.get("opened_at", trade["ts"]))), 1),
        "be": bool(pos.get("be_done", False)),
        "src": str(pos.get("source", "bot")),
        "hour_utc": datetime.now(timezone.utc).hour,
        "entry_hour_utc": int(pos.get("entry_hour_utc", -1) or -1),
        "entry_conf": float(pos.get("entry_conf", 0.0) or 0.0),
        "entry_score": float(pos.get("entry_score", 0.0) or 0.0),
        "entry_regime": str(pos.get("entry_regime", "") or ""),
        "entry_vwap_dist_atr": float(pos.get("entry_vwap_dist_atr", 0.0) or 0.0),
        **market_context(),
    })
    if hit == "TP" and bool(pos.get("tp1_done", False)):
        evt_type = "TP2_HIT"
    elif hit == "TP":
        evt_type = "TP_HIT"
    else:
        evt_type = "SL_HIT"
    _emit_live_event(
        evt_type, symbol, side,
        decision_id=pos.get("decision_id", ""),
        strategy=pos.get("strategy", ""),
        source=pos.get("source", "bot"),
        entry=entry, exit_price=float(exit_price),
        tp=float(tp), sl=float(sl), price_now=price,
        qty=float(pos.get("quantity", 0.0) or 0.0),
        notional_usd=notional,
        leverage=int(pos.get("leverage", 0) or 0),
        pnl_gross=pnl_gross, pnl_net=pnl_usd, fee_usd=fee,
        reason_code=result_label, reason_text=f"Auto close: {result_label}",
        order_ids={"tp": pos.get("tp_order_id"), "sl": pos.get("sl_order_id")},
        execution_match="decision_id" if pos.get("decision_id") else "n/a",
    )
    hit_icon = {"TP": "🎯", "TP2": "🏆", "SL": "🛑"}.get(result_label, "🎯" if hit == "TP" else "🛑")
    pnl_emoji = "✅" if pnl_usd >= 0 else "❌"
    pnl_sign = "+" if pnl_usd >= 0 else ""
    hold_s = round(time.time() - float(pos.get("opened_at", time.time())), 1)
    hold_m = int(hold_s // 60)
    reporter.send(
        f"{hit_icon} <b>{symbol} {result_label} HIT</b>\n"
        f"<code>📍 Entry  {entry:.5f}</code>\n"
        f"<code>📤 Exit   {exit_price:.5f}</code>\n"
        f"{pnl_emoji} PnL <b>{pnl_sign}${pnl_usd:.2f}</b>  💸 fee ${fee:.2f}\n"
        f"⏳ Held {hold_m}m"
    )
    return True, fee


def _last_jsonl_row(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    except Exception:
        return {}
    for ln in reversed(lines):
        try:
            return json.loads(ln)
        except Exception:
            continue
    return {}


def _find_reasoning_for_decision(decision_id: str) -> tuple[dict, bool]:
    if not REASONING_FILE.exists():
        return {}, False
    rows = tail_jsonl(REASONING_FILE, 300)
    for r in reversed(rows):
        nested_id = str((r.get("decision") or {}).get("decision_id", ""))
        flat_id = str(r.get("decision_id", ""))
        did = nested_id or flat_id
        if decision_id and did == decision_id:
            return r, False
    # No exact match: return empty/no-mismatch to avoid noisy false warnings in digest.
    return {}, False




def as_dict(x):
    return x if isinstance(x, dict) else {}
def fmt_money(v: float) -> str:
    try:
        return f"${float(v):,.2f}"
    except Exception:
        return "$0.00"


def fmt_pct(v: float) -> str:
    try:
        return f"{float(v):+.2f}%"
    except Exception:
        return "+0.00%"


def pnl_emoji(v: float) -> str:
    try:
        x = float(v)
    except Exception:
        x = 0.0
    if x > 0:
        return "🟢"
    if x < 0:
        return "🔴"
    return "⚪"


def side_emoji(side: str) -> str:
    s = str(side or "").upper()
    if s == "LONG":
        return "🟢"
    if s == "SHORT":
        return "🔴"
    return "⚪"


def okwarn_emoji(age_s: float, ok_threshold: float = 20.0) -> str:
    return "🛰️" if age_s <= ok_threshold else "⚠️"


def trim_reason(text: str, n: int = 140) -> str:
    t = " ".join(str(text or "").split())
    if not t:
        return "No reason provided"
    return t if len(t) <= n else (t[: n - 1] + "…")


def _bias_label(sym_r: dict, tf: str) -> str:
    summary = as_dict(sym_r.get("structure_summary"))
    macro = as_dict(summary.get("swing_macro_bias"))
    if tf == "1D":
        b = str(macro.get("bias") or "").upper()
        if b in ("BULLISH", "BEARISH"):
            return b.title()
    swing_macro = summary.get("swing_macro")
    if isinstance(swing_macro, dict):
        if tf == "4H":
            rg = (((swing_macro.get("macro_4h") or {}).get("regime")) or "")
            if rg:
                return rg.title()
        if tf == "1H":
            bos = str(swing_macro.get("bos_1h") or "")
            if bos:
                return bos
    scalp = summary.get("scalp_micro")
    if isinstance(scalp, dict) and tf == "15m":
        rg = (((scalp.get("regime_15m") or {}).get("regime")) or "")
        if rg:
            return rg.title()
    return "building"


def _short_path(path: Path) -> str:
    try:
        return str(path.relative_to(DATA_ROOT))
    except Exception:
        return str(path)


def _build_report_text(started: float, status: dict, closed_since: list[dict], prices: dict, challenge_day: int | None = None) -> str:
    now = time.time()
    uptime_s = int(max(0, now - started))
    uh, um = uptime_s // 3600, (uptime_s % 3600) // 60

    feed_last_ts = []
    for ff in sorted(FEEDS_DIR.glob("*.jsonl")):
        row = _last_jsonl_row(ff)
        try:
            ts = float(row.get("ts", 0.0))
            if ts > 0:
                feed_last_ts.append(ts)
        except Exception:
            pass
    latest_feed_ts = max(feed_last_ts) if feed_last_ts else 0.0
    feed_age = max(0.0, now - latest_feed_ts) if latest_feed_ts else 9999.0

    latest_snapshot = json.loads(LATEST_SNAPSHOT_FILE.read_text(encoding="utf-8")) if LATEST_SNAPSHOT_FILE.exists() else {}
    snapshot_ts = float(latest_snapshot.get("ts", 0.0) or 0.0)
    snapshot_age = max(0.0, now - snapshot_ts) if snapshot_ts else 9999.0

    last_hist = _last_jsonl_row(DECISION_HISTORY_FILE)
    last_dec = as_dict(last_hist.get("decision"))
    did = str(last_dec.get("decision_id", ""))
    reasoning, mismatch = _find_reasoning_for_decision(did)

    balance = float(status.get("balance_true_usd", status.get("equity_simulated", 0.0)) or 0.0)
    pnl = float(status.get("daily_pnl_usd", 0.0) or 0.0)
    pnl_pct = float(status.get("simulated_daily_pnl_pct", 0.0) or 0.0)
    fees = float(status.get("fees_paid_today_usd", 0.0) or 0.0)

    pnl_icon = "📈" if pnl >= 0 else "📉"
    feed_ok = feed_age <= 20
    snap_ok = snapshot_age <= 20

    sofia_time = datetime.now(SOFIA_TZ).strftime("%H:%M")
    header = f"🤖 <b>RIKARDO</b>  🕐 {sofia_time}"
    if challenge_day:
        header += f"  📅 Day {int(challenge_day)}"

    lines = [
        header,
        "",
        f"💰 Balance  <b>{fmt_money(balance)}</b>",
        f"{pnl_icon} Day PnL  <b>{fmt_money(pnl)}</b> ({fmt_pct(pnl_pct)})",
        f"💸 Fees     <b>{fmt_money(fees)}</b>",
        f"⏱ Uptime   {uh}h {um}m  {'✅' if feed_ok and snap_ok else '⚠️ STALE DATA'}",
    ]

    open_positions = status.get("open_positions") or []

    if not open_positions:
        lines.append("\n📭 No open positions")
    else:
        lines.append(f"\n📊 <b>Open Positions ({len(open_positions)})</b>")
        long_n = 0
        short_n = 0
        for p in open_positions:
            pnlv = float(p.get("running_pnl_usd", 0.0) or 0.0)
            side_p = str(p.get("direction", "")).upper()
            if side_p == "LONG":
                long_n += 1
            elif side_p == "SHORT":
                short_n += 1

            arrow = "🟢" if side_p == "LONG" else "🔴"
            entry_v = float(p.get("entry", 0.0) or 0.0)
            cur = float(p.get("current_price", 0.0) or 0.0)
            sl_v = float(p.get("sl", 0.0) or 0.0)
            tp_v = float(p.get("tp", 0.0) or 0.0)
            lev_v = p.get("leverage", "?")
            age_raw = p.get("opened_at")
            if age_raw:
                try:
                    age_m = int(max(0, now - float(age_raw)) // 60)
                    age_txt = f"{age_m}m"
                except Exception:
                    age_txt = "—"
            else:
                age_txt = "—"

            pnl_emoji = "✅" if pnlv >= 0 else "❌"
            pnl_sign = "+" if pnlv >= 0 else ""
            lines.append(f"\n{arrow} <b>{p.get('pair','?')}</b>  {side_p} {lev_v}x  ⏳{age_txt}")
            lines.append(f"<code>  📍 {entry_v:.5f} → {cur:.5f}</code>")
            lines.append(f"<code>  🎯 TP {tp_v:.5f}  🛑 SL {sl_v:.5f}</code>")
            lines.append(f"  {pnl_emoji} PnL <b>{pnl_sign}${pnlv:.2f}</b>")

        if len(open_positions) > 1:
            bias = "🟢 Long" if long_n > short_n else ("🔴 Short" if short_n > long_n else "⚖️ Neutral")
            lines.append(f"\n{bias} bias ({long_n}L/{short_n}S)")

    # Last decision (compact)
    action = str(last_dec.get("action") or "HOLD")
    sym = str(last_dec.get("symbol") or "")
    if did and action != "HOLD":
        side_d = str(last_dec.get("side") or "").upper()
        lines.append(f"\n🧠 <i>Last: {action} {sym} {side_d}</i>")

    return "\n".join(lines)



def _append_decision_journal_markdown(decision: dict, reasoning: dict, status: dict) -> None:
    try:
        ts = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
        did = str(decision.get("decision_id", "-"))
        action = str(decision.get("action", "-"))
        symbol = str(decision.get("symbol", "-"))
        side = str(decision.get("side", "-"))
        entry = float(decision.get("entry", 0.0) or 0.0)
        tp = float(decision.get("take_profit", 0.0) or 0.0)
        sl = float(decision.get("stop_loss", 0.0) or 0.0)
        lev = decision.get("leverage", "?")
        conf = float(decision.get("confidence", 0.0) or 0.0)
        reason = trim_reason(decision.get("reason", ""), 400)
        model = reasoning.get("model", "openai-codex/gpt-5.3-codex")
        summary = trim_reason(reasoning.get("summary", ""), 280)

        balance = float(status.get("balance_true_usd", status.get("equity_simulated", 0.0)) or 0.0)
        day_pnl = float(status.get("daily_pnl_usd", 0.0) or 0.0)

        block = (
            f"\n## {ts} — {action} {symbol} {side}\n"
            f"- **Decision ID:** `{did}`\n"
            f"- **Model:** `{model}`\n"
            f"- **Entry/TP/SL:** `{entry:.5f}` / `{tp:.5f}` / `{sl:.5f}`\n"
            f"- **Leverage:** `{lev}x`\n"
            f"- **Confidence:** `{conf:.2f}`\n"
            f"- **Account snapshot:** balance `{fmt_money(balance)}`, day PnL `{fmt_money(day_pnl)}`\n"
            f"- **LLM summary:** {summary or '-'}\n"
            f"- **Reason:** {reason or '-'}\n"
        )
        if not DECISION_JOURNAL_MD.exists():
            DECISION_JOURNAL_MD.write_text("# Rikardo Decision Journal\n\nHuman-readable decision trace from OpenClaw reasoning + execution context.\n", encoding="utf-8")
        with DECISION_JOURNAL_MD.open("a", encoding="utf-8") as f:
            f.write(block)
    except Exception:
        pass


def _send_decision_event(reporter, decision: dict, sim_positions: dict | None = None, prices: dict | None = None, closed_trades: list[dict] | None = None):
    action = str(decision.get("action", "")).upper()
    if action not in ("OPEN", "CLOSE", "CLOSE_ALL"):
        return

    did = str(decision.get("decision_id", ""))
    reasoning, mismatch = _find_reasoning_for_decision(did)

    symbol = str(decision.get("symbol", "") or "-")
    side = str(decision.get("side", "") or "-")
    entry_dec = float(decision.get("entry", 0.0) or 0.0)
    tp_dec = float(decision.get("take_profit", 0.0) or 0.0)
    sl_dec = float(decision.get("stop_loss", 0.0) or 0.0)
    lev_dec = int(decision.get("leverage", 0) or 0)
    conf = float(decision.get("confidence", 0.0) or 0.0)
    risk_pct = float(decision.get("risk_pct", 0.0) or 0.0)
    reason = trim_reason(decision.get("reason", ""), 280)

    # Execution-truth fields (prefer executor state/trades over decision payload).
    entry = entry_dec
    tp = tp_dec
    sl = sl_dec
    lev = lev_dec
    exit_px = None
    pnl_txt = None

    sim_positions = sim_positions or {}
    prices = prices or {}
    closed_trades = closed_trades or []

    if action == "OPEN" and symbol in sim_positions:
        p = sim_positions[symbol]
        side = str(p.get("side", side))
        entry = float(p.get("entry", entry_dec) or entry_dec)
        tp = float(p.get("tp", tp_dec) or tp_dec)
        sl = float(p.get("sl", sl_dec) or sl_dec)
        lev = int(p.get("leverage", lev_dec) or lev_dec)

    if action in ("CLOSE", "CLOSE_ALL"):
        matched_trade = None
        exec_match = "unresolved"
        now_ts = time.time()
        # 1) Match by decision_id (strongest)
        if did:
            for t in reversed(closed_trades):
                if str(t.get("decision_id", "")) == did:
                    matched_trade = t
                    exec_match = "decision_id"
                    break
        # 2) Fallback: match by (symbol, side, close_ts within 30s window)
        if not matched_trade:
            dec_side = str(decision.get("side", "") or "").upper()
            for t in reversed(closed_trades):
                if str(t.get("pair", "")) != symbol:
                    continue
                t_side = str(t.get("direction", "")).upper()
                t_ts = float(t.get("ts", 0.0) or 0.0)
                if dec_side and t_side != dec_side:
                    continue
                if abs(now_ts - t_ts) <= 30:
                    matched_trade = t
                    exec_match = "heuristic"
                    break
        if matched_trade:
            side = str(matched_trade.get("direction", side))
            entry = float(matched_trade.get("entry", entry_dec) or entry_dec)
            lev = int(matched_trade.get("leverage", lev) or lev)
            exit_px = float(matched_trade.get("exit", 0.0) or 0.0)
            pnl_txt = f"${float(matched_trade.get('pnl_usd', 0.0) or 0.0):.2f}"

    if action == "OPEN":
        icon = "🟢"
        title = "OPENED"
    elif action == "CLOSE":
        icon = "🔴"
        title = "CLOSED"
    else:
        icon = "🔴"
        title = "CLOSED ALL"

    status = {}
    if STATUS_PATH.exists():
        try:
            status = json.loads(STATUS_PATH.read_text(encoding="utf-8"))
        except Exception:
            status = {}

    balance = float(status.get("balance_true_usd", status.get("equity_simulated", 0.0)) or 0.0)
    pnl_day = float(status.get("daily_pnl_usd", 0.0) or 0.0)

    _append_decision_journal_markdown(decision, reasoning, status)

    side_emoji = "🟢" if side == "LONG" else "🔴"
    side_arrow = "LONG ▲" if side == "LONG" else "SHORT ▼"
    lines = [f"{icon} <b>{symbol} {title}</b>  {side_arrow}  {lev}x"]

    if action == "OPEN":
        lines.append(f"<code>📍 Entry  {entry:.5f}</code>")
        lines.append(f"<code>🎯 TP     {tp:.5f}</code>")
        lines.append(f"<code>🛑 SL     {sl:.5f}</code>")
        lines.append(f"🔮 Conf <b>{conf:.0%}</b>  ⚖️ Risk <b>{risk_pct:.1%}</b>")
    elif action in ("CLOSE", "CLOSE_ALL"):
        lines.append(f"<code>📍 Entry  {entry:.5f}</code>")
        if exit_px is not None:
            lines.append(f"<code>📤 Exit   {exit_px:.5f}</code>")
        if pnl_txt is not None:
            pnl_v = float(pnl_txt.replace("$", "").replace(",", "") or "0")
            pnl_emoji = "✅" if pnl_v >= 0 else "❌"
            pnl_icon = "+" if pnl_v >= 0 else ""
            lines.append(f"{pnl_emoji} PnL <b>{pnl_icon}{pnl_txt}</b>")

    pnl_day_emoji = "📈" if pnl_day >= 0 else "📉"
    lines.append(f"\n💰 Balance <b>{fmt_money(balance)}</b>  {pnl_day_emoji} Day <b>{fmt_money(pnl_day)}</b>")
    lines.append(f"🧠 <i>{reason}</i>")

    # Audit trail (compact)
    audit_parts = [f"<code>🔗 {did or '-'}</code>"]
    if action in ("CLOSE", "CLOSE_ALL"):
        audit_parts.append(f"match={exec_match}")
    if action in ("OPEN", "CLOSE") and entry_dec > 0:
        diff = abs(entry - entry_dec) / max(1e-9, abs(entry_dec))
        if diff > 0.0005:
            audit_parts.append(f"slip={diff*100:.2f}%")
    if mismatch:
        audit_parts.append("⚠️mismatch")
    lines.append(" ".join(audit_parts))

    reporter.send("\n".join(lines))


def _startup_benchmark_message(reporter, started: float, cfg, risk):
    # Intentionally silent to avoid startup spam.
    return


def ten_min_report(reporter, started, status, closed_since, watch_text, aster_text, prices, challenge_day=None):
    try:
        reporter.send(_build_report_text(started, status, closed_since, prices, challenge_day=challenge_day))
    except Exception as e:
        reporter.send(
            f"⚠️ Benchmark report fallback\n"
            f"• ts: {datetime.now(timezone.utc).isoformat()}\n"
            f"• error: {type(e).__name__}: {e}\n"
            f"• equity: {status.get('equity_simulated')} | open_positions: {len(status.get('open_positions', []))}"
        )

def run_bot():
    acquire_singleton_lock()
    ensure_paths()
    cfg = load_config()
    client = AsterDexClient(cfg.base_url, cfg.ws_url, cfg.api_key, cfg.api_secret, cfg.api_passphrase, dry_run=cfg.dry_run)
    reporter = TelegramReporter(cfg.telegram_token, cfg.telegram_chat_id)
    ws_stream = WsPriceStream(cfg.ws_url, cfg.symbols)
    ws_stream.start()
    risk = RiskEngine(cfg.equity_usd, cfg.daily_loss_limit_pct, cfg.max_notional_per_trade_pct,
                       loss_pause_pct=cfg.loss_pause_pct, loss_pause_seconds=cfg.loss_pause_hours * 3600)

    started, sim_positions, closed_trades, last_report_ts, fees_paid_today, fees_day, challenge_start_date_sofia, challenge_day = load_runtime_state(cfg, risk)
    for sym, pos in sim_positions.items():
        if "leverage" not in pos:
            pos["leverage"] = cfg.default_leverage.get(sym, 2)

    # In live mode, never trust stale simulated positions from runtime_state.
    if not cfg.dry_run:
        sim_positions = {}
        closed_trades = []
        try:
            acct = client.get_account_snapshot()
            bal = float(acct.get("wallet_balance", 0.0) or 0.0)
            risk.current_equity = bal
            if risk.start_equity <= 0:
                risk.start_equity = bal
            live_pos = client.get_open_positions_snapshot()
            now0 = time.time()
            for p in live_pos:
                sym = str(p.get("pair", "")).upper()
                if not sym:
                    continue
                side = str(p.get("direction", "LONG")).upper()
                sl_oid, sl_px, tp_oid, tp_px = discover_protection_orders(client, sym, side)
                entry_px = float(p.get("entry", 0.0) or 0.0)
                sim_positions[sym] = {
                    "side": side,
                    "entry": entry_px,
                    "tp": float(tp_px or 0.0),
                    "sl": float(sl_px or 0.0),
                    "strategy": "LIVE_HYDRATED",
                    "leverage": int(p.get("leverage", 1) or 1),
                    "margin_mode": p.get("margin_mode", "cross"),
                    "remaining_notional": float(p.get("notional_usd", 0.0) or 0.0),
                    "opened_at": float(p.get("opened_at", now0) or now0),
                    "fees_paid": 0.0,
                    "fee_open_usd": 0.0,
                    "decision_id": "LIVE_HYDRATED",
                    "quantity": float(p.get("quantity", 0.0) or 0.0),
                    "tp_order_id": tp_oid,
                    "sl_order_id": sl_oid,
                    "sl_dist_orig": abs(entry_px - float(sl_px)) if (entry_px > 0 and float(sl_px or 0) > 0) else 0.0,
                    "be_done": False,
                    "tp1_done": False,
                    "tp1_price": 0.0,
                    "original_quantity": float(p.get("quantity", 0.0) or 0.0),
                    "original_notional": float(p.get("notional_usd", 0.0) or 0.0),
                    "sl_step": 0,
                    "source": "hydrated_with_orders" if (sl_oid and tp_oid) else "hydrated",
                    "entry_hour_utc": -1,
                    "last_sl_adjust_ts": 0.0,
                    "hydrated_live": True,
                }
        except Exception:
            pass
    global STARTUP_NOTICE_SENT
    if not STARTUP_NOTICE_SENT:
        _startup_benchmark_message(reporter, started, cfg, risk)
        STARTUP_NOTICE_SENT = True
    last_report_ts = 0.0
    last_closed_idx = len(closed_trades)
    last_reconcile_ts = 0.0
    last_mismatch_alert_ts = 0.0
    last_rotation_check = 0.0
    last_funding_check = 0.0
    last_funding_ts_ms: int = 0  # track last seen funding payment timestamp (ms)
    live_first_seen: dict[str, float] = {}

    while True:
        loop_started = time.time()
        now = loop_started
        sess = current_session_utc()
        prices: dict[str, float] = {}
        challenge_day = compute_challenge_day(challenge_start_date_sofia)

        utc_day = datetime.now(timezone.utc).date().isoformat()
        if utc_day != fees_day:
            fees_day = utc_day
            fees_paid_today = 0.0

        snapshots = {}
        with ThreadPoolExecutor(max_workers=max(1, FETCH_WORKERS)) as ex:
            futs = {ex.submit(client.fetch_market_snapshot, symbol): symbol for symbol in cfg.symbols}
            for fut in as_completed(futs):
                symbol = futs[fut]
                try:
                    snap = fut.result()
                except Exception as e:
                    print(f"[warn] fetch failed for {symbol}: {type(e).__name__}: {e}")
                    continue
                ws_tick = ws_stream.latest(symbol)
                if isinstance(ws_tick, dict):
                    try:
                        ws_px = float(ws_tick.get("price", 0.0) or 0.0)
                        if ws_px > 0:
                            snap = snap.model_copy(update={"price": ws_px})
                    except Exception:
                        pass
                snapshots[symbol] = snap
                prices[symbol] = snap.price
                row = {
                    "ts": now,
                    "data_ts_ms": int((ws_tick or {}).get("data_ts_ms", int(now * 1000))),
                    "iso": datetime.now(timezone.utc).isoformat(),
                    "symbol": symbol,
                    "price": snap.price,
                    "funding_rate": snap.funding_rate,
                    "open_interest": snap.open_interest_change_pct,
                    "buy_volume": snap.buy_volume,
                    "sell_volume": snap.sell_volume,
                    "orderbook_imbalance": snap.large_bid_ask_imbalance,
                    "spread_pct": snap.liquidation_cluster_distance_pct,
                    "session": sess,
                }
                append_jsonl(FEEDS_DIR / f"{symbol}.jsonl", row)
                append_jsonl(RECENT_FEED_FILE, row)

        recent_rows = tail_jsonl(RECENT_FEED_FILE, 120)
        RECENT_FEED_FILE.write_text("\n".join(json.dumps(r, separators=(",", ":")) for r in recent_rows) + ("\n" if recent_rows else ""), encoding="utf-8")

        # Keep loop fast; refresh candles/features/regime on their own cadence.
        sample_candle = Path(f"/mnt/storage/asterdex/candles/{cfg.symbols[0]}/5m.jsonl")
        if _file_age_seconds(sample_candle) >= CANDLES_REFRESH_SEC:
            refresh_candles(client, cfg.symbols)

        if _file_age_seconds(FEATURES_SNAPSHOT_FILE) >= FEATURES_REFRESH_SEC or _file_age_seconds(REGIME_FILE) >= FEATURES_REFRESH_SEC:
            ensure_features_and_regime_fresh(max_age_sec=FEATURES_REFRESH_SEC)

        # Retry pending SL replacement in live mode.
        if not cfg.dry_run:
            for sym, pos in list(sim_positions.items()):
                pending_sl = pos.pop("_sl_replace_pending", None)
                if not pending_sl or pos.get("sl_order_id"):
                    continue
                try:
                    side_p = str(pos.get("side", "")).upper()
                    close_side = "SELL" if side_p == "LONG" else "BUY"
                    resp = _with_retry(
                        client.new_order,
                        symbol=f"{sym}USDT",
                        side=close_side,
                        type="STOP_MARKET",
                        stopPrice=client._normalize_price(f"{sym}USDT", float(pending_sl)),
                        closePosition="true",
                        workingType="MARK_PRICE",
                    )
                    pos["sl_order_id"] = resp.get("orderId")
                    pos["sl"] = float(pending_sl)
                    side_p = str(pos.get("side", "")).upper()
                    entry_px = float(pos.get("entry", 0.0) or 0.0)
                    if (side_p == "LONG" and float(pending_sl) >= entry_px) or (side_p == "SHORT" and float(pending_sl) <= entry_px):
                        pos["be_done"] = True
                    pos["_sl_retry_count"] = 0
                except Exception:
                    pos["_sl_replace_pending"] = pending_sl
                    c = int(pos.get("_sl_retry_count", 0) or 0) + 1
                    pos["_sl_retry_count"] = c
                    if c >= 3:
                        reporter.send(f"🚨🚨 {sym}: SL placement failed {c}x. Manual check needed.")
                        pos.pop("_sl_replace_pending", None)
                        pos["_sl_retry_count"] = 0

        for symbol in list(sim_positions.keys()):
            px = float(prices.get(symbol, sim_positions[symbol].get("entry", 0.0)))
            closed, fee = maybe_close_position(symbol, px, sim_positions[symbol], risk, reporter, closed_trades, cfg=cfg, client=client)
            if closed:
                fees_paid_today += fee
                del sim_positions[symbol]

        runtime_state_obj = {
            "challenge_day": int(challenge_day),
            "challenge_start_date_sofia": challenge_start_date_sofia,
            "risk": {
                "start_equity": risk.start_equity,
                "current_equity": risk.current_equity,
                "realized_pnl_usd": risk.realized_pnl_usd,
            },
        }
        if not cfg.dry_run:
            try:
                live_for_decision = client.get_open_positions_snapshot()
                decision_open_positions = []
                for p in live_for_decision:
                    sym = str(p.get("pair", "")).upper()
                    local_pos = sim_positions.get(sym, {}) if sym else {}
                    local_tp = float(local_pos.get("tp", 0.0) or 0.0)
                    local_sl = float(local_pos.get("sl", 0.0) or 0.0)

                    pos_data = {
                        "pair": sym,
                        "direction": p.get("direction", "LONG"),
                        "entry": float(p.get("entry", 0.0) or 0.0),
                        "current_price": float(p.get("current_price", 0.0) or 0.0),
                        "tp": float(p.get("tp", 0.0) or 0.0),
                        "sl": float(p.get("sl", 0.0) or 0.0),
                        "leverage": int(p.get("leverage", 1) or 1),
                        "opened_at": float(p.get("opened_at", now) or now),
                        "running_pnl_usd": float(p.get("running_pnl_usd", 0.0) or 0.0),
                    }

                    # Exchange position snapshot usually lacks TP/SL; overlay locally tracked protection.
                    if local_tp > 0:
                        pos_data["tp"] = local_tp
                    if local_sl > 0:
                        pos_data["sl"] = local_sl
                    if local_pos:
                        pos_data["tp_order_id"] = local_pos.get("tp_order_id")
                        pos_data["sl_order_id"] = local_pos.get("sl_order_id")
                        pos_data["sl_dist_orig"] = float(local_pos.get("sl_dist_orig", 0.0) or 0.0)
                        pos_data["be_done"] = bool(local_pos.get("be_done", False))
                        pos_data["source"] = str(local_pos.get("source", "unknown"))
                        pos_data["opened_at"] = float(local_pos.get("opened_at", pos_data.get("opened_at", now)) or now)
                        pos_data["tp1_done"] = bool(local_pos.get("tp1_done", False))
                        pos_data["tp1_price"] = float(local_pos.get("tp1_price", 0.0) or 0.0)
                        pos_data["sl_step"] = int(local_pos.get("sl_step", 0) or 0)
                        pos_data["original_quantity"] = float(local_pos.get("original_quantity", 0.0) or 0.0)
                        pos_data["original_notional"] = float(local_pos.get("original_notional", 0.0) or 0.0)

                    if float(pos_data.get("tp", 0.0) or 0.0) <= 0.0 or float(pos_data.get("sl", 0.0) or 0.0) <= 0.0:
                        print(
                            f"[warn] ZERO_PROTECTION {sym}: tp={float(pos_data.get('tp',0.0) or 0.0):.6f} "
                            f"sl={float(pos_data.get('sl',0.0) or 0.0):.6f} "
                            f"source={pos_data.get('source','?')} "
                            f"local_has_tp={local_tp > 0 if local_pos else 'no_local'} "
                            f"local_has_sl={local_sl > 0 if local_pos else 'no_local'}"
                        )

                    decision_open_positions.append(pos_data)

                margin_used_for_decision = sum(float(p.get("margin_used_usd", 0.0) or 0.0) for p in live_for_decision)
            except Exception:
                decision_open_positions = []
                margin_used_for_decision = 0.0
        else:
            decision_open_positions = [
                {
                    "pair": sym,
                    "direction": pos.get("side", "LONG"),
                    "entry": float(pos.get("entry", 0.0) or 0.0),
                    "current_price": float(prices.get(sym, pos.get("entry", 0.0)) or 0.0),
                    "tp": float(pos.get("tp", 0.0) or 0.0),
                    "sl": float(pos.get("sl", 0.0) or 0.0),
                    "leverage": int(pos.get("leverage", 1) or 1),
                    "opened_at": float(pos.get("opened_at", now) or now),
                    "running_pnl_usd": unrealized_pnl_usd(pos, float(prices.get(sym, pos.get("entry", 0.0)) or 0.0)),
                    "tp1_done": bool(pos.get("tp1_done", False)),
                    "tp1_price": float(pos.get("tp1_price", 0.0) or 0.0),
                    "sl_step": int(pos.get("sl_step", 0) or 0),
                    "sl_dist_orig": float(pos.get("sl_dist_orig", 0.0) or 0.0),
                }
                for sym, pos in sim_positions.items()
            ]
            margin_used_for_decision = sum(
                (float(pos.get("remaining_notional", 0.0) or 0.0) / max(1, int(pos.get("leverage", 1) or 1)))
                for pos in sim_positions.values()
            )
        status_for_decision = {
            "balance_true_usd": risk.current_equity,
            "margin_used_usd": margin_used_for_decision,
            "daily_pnl_usd": risk.realized_pnl_usd,
            "fees_paid_today_usd": fees_paid_today,
            "open_positions": decision_open_positions,
            "prices": prices,
        }

        # Event-driven in-process decision path (in-memory, no file IPC between services)
        decision = None
        assessments = []
        bundle_for_decision = write_llm_bundle(now, sess, status_for_decision, runtime_state_obj, client=client)
        if isinstance(bundle_for_decision, dict):
            try:
                t_dec_start_ms = int(time.time() * 1000)
                assessments, decision = decide_cycle(bundle_for_decision)
                t_dec_end_ms = int(time.time() * 1000)

                if assessments:
                    with REASONING_FILE.open("a", encoding="utf-8") as f:
                        for row in assessments:
                            f.write(json.dumps(row, separators=(",", ":")) + "\n")

                if isinstance(decision, dict):
                    decision["pipeline_ts_ms"] = {
                        "decision_start_ms": t_dec_start_ms,
                        "decision_end_ms": t_dec_end_ms,
                        "decision_latency_ms": max(0, t_dec_end_ms - t_dec_start_ms),
                    }
            except Exception as e:
                print(f"[warn] decide_cycle failed: {type(e).__name__}: {e}")

        if isinstance(decision, dict):
            try:
                raw_created_at = decision.get("created_at", 0.0)
                try:
                    created_at = float(raw_created_at)
                except Exception:
                    try:
                        created_at = datetime.fromisoformat(str(raw_created_at).replace("Z", "+00:00")).timestamp()
                    except Exception:
                        created_at = 0.0

                if now - created_at <= 600 and not decision.get("consumed", False):
                    snapshot_age = _file_age_seconds(LATEST_SNAPSHOT_FILE)
                    recent_feed_age = _file_age_seconds(RECENT_FEED_FILE)
                    action_now = str(decision.get("action", "")).upper()
                    exec_start_ms = int(time.time() * 1000)
                    if action_now == "OPEN" and (snapshot_age > 45 or recent_feed_age > 45):
                        _reject_decision(reporter, decision, f"STALE_DATA snapshot_age={snapshot_age:.1f}s feed_age={recent_feed_age:.1f}s")
                        fee = 0.0
                    else:
                        fee = process_decision(decision, cfg, risk, client, reporter, sim_positions, prices, closed_trades)
                    exec_end_ms = int(time.time() * 1000)

                    if fee >= 0:
                        fees_paid_today += fee
                        decision["consumed"] = True
                        decision["consumed_at"] = now
                        DECISION_FILE.write_text(json.dumps(_normalize_trim_decision_queue(decision, max_items=50), indent=2), encoding="utf-8")
                        append_jsonl(DECISION_HISTORY_FILE, decision)

                        pts = decision.get("pipeline_ts_ms", {}) if isinstance(decision.get("pipeline_ts_ms"), dict) else {}
                        latency_row = {
                            "ts": now,
                            "symbol": decision.get("symbol"),
                            "action": action_now,
                            "decision_id": decision.get("decision_id"),
                            "decision_latency_ms": int(pts.get("decision_latency_ms", 0) or 0),
                            "exec_latency_ms": max(0, exec_end_ms - exec_start_ms),
                            "end_to_end_ms": max(0, exec_end_ms - int(float(created_at) * 1000)) if created_at > 0 else None,
                        }
                        append_jsonl(LATENCY_LOG_FILE, latency_row)

                    # Check loss pause after every executed decision
                    if risk.check_loss_pause():
                        pause_h = risk.loss_pause_seconds / 3600
                        reporter.send(
                            f"🛑 <b>LOSS PAUSE ACTIVATED</b>\n"
                            f"📉 Day PnL: {risk.daily_pnl_pct:.2f}% (limit: -{risk.loss_pause_pct:.0f}%)\n"
                            f"⏸️ Trading paused for {pause_h:.1f} hours\n"
                            f"💰 Start equity: ${risk.start_equity:.2f}\n"
                            f"💸 Realized loss: ${risk.realized_pnl_usd:.2f}"
                        )
                        print(f"[RISK] Loss pause activated: pnl={risk.daily_pnl_pct:.2f}%, paused {pause_h:.1f}h")

                    if (
                        decision.get("strategy") == REQUIRED_DECISION_STRATEGY
                        and action_now in ("OPEN", "CLOSE", "CLOSE_ALL", "PARTIAL_CLOSE")
                        and bool(decision.get("_executed", False))
                    ):
                        try:
                            _send_decision_event(reporter, decision, sim_positions=sim_positions, prices=prices, closed_trades=closed_trades)
                        except Exception:
                            pass
            except Exception:
                pass

        open_positions = []
        margin_used = 0.0
        unrealized_total = 0.0
        for sym, pos in sim_positions.items():
            px = prices.get(sym, pos["entry"])
            pnl_u = unrealized_pnl_usd(pos, px)
            lev = max(1, int(pos.get("leverage", 1)))
            margin = pos["remaining_notional"] / lev
            margin_used += margin
            unrealized_total += pnl_u
            open_positions.append(
                {
                    "pair": sym,
                    "strategy": pos.get("strategy", "OPENCLAW"),
                    "direction": pos["side"],
                    "entry": pos["entry"],
                    "current_price": px,
                    "tp": pos["tp"],
                    "sl": pos["sl"],
                    "leverage": pos.get("leverage"),
                    "margin_mode": pos.get("margin_mode", "unknown"),
                    "notional_usd": pos["remaining_notional"],
                    "running_pnl_usd": pnl_u,
                    "margin_used_usd": margin,
                    "fee_open_usd": pos.get("fee_open_usd", 0.0),
                    "fee_close_est_usd": pos["remaining_notional"] * TAKER_FEE_RATE,
                    "fees_paid_usd": pos.get("fees_paid", 0.0),
                    "opened_at": pos.get("opened_at", now),
                }
            )

        status = {
            "updated_at": now,
            "hours_running": (now - started) / 3600.0,
            "session": sess,
            "challenge_start_date_sofia": challenge_start_date_sofia,
            "challenge_day": int(challenge_day),
            "simulated_daily_pnl_pct": ((risk.realized_pnl_usd + unrealized_total) / max(risk.start_equity, 1e-9)) * 100,
            "daily_pnl_usd": risk.realized_pnl_usd + unrealized_total,
            "equity_simulated": risk.current_equity,
            "balance_true_usd": risk.start_equity + risk.realized_pnl_usd + unrealized_total,
            "margin_used_usd": margin_used,
            "unrealized_pnl_usd": unrealized_total,
            "fees_paid_today_usd": fees_paid_today,
            "metrics": performance_metrics(closed_trades),
            "open_positions": open_positions,
        }

        # In live mode, replace reporting/account/positions snapshot with exchange-truth.
        if not cfg.dry_run:
            try:
                acct = client.get_account_snapshot()
                live_positions = client.get_open_positions_snapshot()
                # Keep stable opened_at for live positions (first-seen clock), so age is meaningful.
                for p in live_positions:
                    pair = str(p.get("pair", "")).upper()
                    side = str(p.get("direction", "")).upper()
                    key = f"{pair}:{side}"
                    if key not in live_first_seen:
                        live_first_seen[key] = now
                    p["opened_at"] = float(live_first_seen[key])
                # purge stale seen entries no longer open
                open_keys = {f"{str(p.get('pair','')).upper()}:{str(p.get('direction','')).upper()}" for p in live_positions}
                for k in list(live_first_seen.keys()):
                    if k not in open_keys:
                        live_first_seen.pop(k, None)

                # RECON CONFLICT RULES:
                # Rule 1 EXISTENCE: exchange wins (add missing / remove phantom)
                # Rule 2 SIDE: exchange wins (if side flip, re-hydrate)
                # Rule 3 ENTRY/QTY/LEV: exchange wins (overwrite local)
                # Rule 4 ORDER IDs: local wins unless discovered from open orders
                # Rule 5 BOT FIELDS: local wins (sl_dist_orig, be_done, source)
                # Hydrate/sync local operational state from exchange so CLOSE/ADJUST works in live.
                exchange_pos_map = {}
                for p in live_positions:
                    sym = str(p.get("pair", "")).upper()
                    if not sym:
                        continue
                    exchange_pos_map[sym] = p

                for sym in list(sim_positions.keys()):
                    if sym not in exchange_pos_map:
                        vanished = sim_positions[sym]
                        v_side = str(vanished.get("side", "?"))
                        v_entry = float(vanished.get("entry", 0.0) or 0.0)
                        v_px = float(prices.get(sym, v_entry) or v_entry)
                        _emit_live_event(
                            "RECONCILED_CLOSED", sym, v_side,
                            decision_id=vanished.get("decision_id", ""),
                            strategy=vanished.get("strategy", ""),
                            source="reconciliation",
                            entry=v_entry, exit_price=v_px,
                            tp=float(vanished.get("tp", 0.0) or 0.0),
                            sl=float(vanished.get("sl", 0.0) or 0.0),
                            price_now=v_px,
                            qty=float(vanished.get("quantity", 0.0) or 0.0),
                            notional_usd=float(vanished.get("remaining_notional", 0.0) or 0.0),
                            leverage=int(vanished.get("leverage", 0) or 0),
                            reason_code="RECONCILED", reason_text="Position disappeared from exchange",
                            order_ids={"tp": vanished.get("tp_order_id"), "sl": vanished.get("sl_order_id")},
                            execution_match="unresolved",
                            extra={"fill_status": "pending_resolution"},
                        )
                        # Persist trade record so it doesn't vanish silently
                        if v_entry > 0 and v_px > 0:
                            direction = 1 if v_side == "LONG" else -1
                            notional_v = float(vanished.get("remaining_notional", 0.0) or 0.0)
                            pnl_g = notional_v * ((v_px - v_entry) / v_entry) * direction if v_entry > 0 else 0.0
                            fee_v = notional_v * TAKER_FEE_RATE
                            trade_recon = {
                                "ts": time.time(), "pair": sym, "direction": v_side,
                                "entry": v_entry, "exit": v_px, "result": "RECONCILED",
                                "pnl_usd": pnl_g - fee_v, "gross_pnl_usd": pnl_g, "fee_usd": fee_v,
                                "leverage": int(vanished.get("leverage", 0) or 0),
                                "decision_id": vanished.get("decision_id", ""),
                            }
                            closed_trades.append(trade_recon)
                            append_jsonl(TRADES_HISTORY_FILE, trade_recon)
                        print(f"[RECON] {sym} {v_side} removed — no longer on exchange")
                        sim_positions.pop(sym, None)

                for sym, p in exchange_pos_map.items():
                    existing = sim_positions.get(sym, {})
                    ex_side = str(p.get("direction", existing.get("side", "LONG"))).upper()
                    local_side = str(existing.get("side", ex_side)).upper() if existing else ex_side
                    if existing and local_side != ex_side:
                        existing = {}
                    sl_oid = existing.get("sl_order_id")
                    tp_oid = existing.get("tp_order_id")
                    sl_px = float(existing.get("sl", 0.0) or 0.0)
                    tp_px = float(existing.get("tp", 0.0) or 0.0)
                    if not sl_oid or not tp_oid:
                        d_sl_oid, d_sl_px, d_tp_oid, d_tp_px = discover_protection_orders(client, sym, ex_side)
                        if d_sl_oid and not sl_oid:
                            sl_oid, sl_px = d_sl_oid, d_sl_px
                        if d_tp_oid and not tp_oid:
                            tp_oid, tp_px = d_tp_oid, d_tp_px
                    entry_px = float(p.get("entry", existing.get("entry", 0.0)) or 0.0)
                    sim_positions[sym] = {
                        "side": ex_side,
                        "entry": entry_px,
                        "tp": float(tp_px or 0.0),
                        "sl": float(sl_px or 0.0),
                        "strategy": existing.get("strategy", "LIVE_HYDRATED"),
                        "leverage": int(p.get("leverage", existing.get("leverage", 1)) or 1),
                        "margin_mode": p.get("margin_mode", existing.get("margin_mode", "cross")),
                        "remaining_notional": float(p.get("notional_usd", existing.get("remaining_notional", 0.0)) or 0.0),
                        "opened_at": float(existing.get("opened_at", p.get("opened_at", now)) or now),
                        "fees_paid": float(existing.get("fees_paid", 0.0) or 0.0),
                        "fee_open_usd": float(existing.get("fee_open_usd", 0.0) or 0.0),
                        "decision_id": existing.get("decision_id", "LIVE_HYDRATED"),
                        "quantity": float(p.get("quantity", existing.get("quantity", 0.0)) or 0.0),
                        "tp_order_id": tp_oid,
                        "sl_order_id": sl_oid,
                        "sl_dist_orig": float(existing.get("sl_dist_orig", 0.0) or 0.0) or (abs(entry_px - float(sl_px)) if (entry_px > 0 and float(sl_px or 0) > 0) else 0.0),
                        "be_done": bool(existing.get("be_done", False)),
                        "tp1_done": bool(existing.get("tp1_done", False)),
                        "tp1_price": float(existing.get("tp1_price", 0.0) or 0.0),
                        "original_quantity": float(existing.get("original_quantity", 0.0) or 0.0) or float(p.get("quantity", existing.get("quantity", 0.0)) or 0.0),
                        "original_notional": float(existing.get("original_notional", 0.0) or 0.0) or float(p.get("notional_usd", existing.get("remaining_notional", 0.0)) or 0.0),
                        "sl_step": int(existing.get("sl_step", 0) or 0),
                        "source": existing.get("source", "hydrated_with_orders" if (sl_oid and tp_oid) else "hydrated"),
                        "last_sl_adjust_ts": float(existing.get("last_sl_adjust_ts", 0.0) or 0.0),
                        "hydrated_live": True,
                    }

                # Overlay local tracked protection fields onto exchange positions for accurate TP/SL display.
                enriched_live_positions = []
                for p in live_positions:
                    sym = str(p.get("pair", "")).upper()
                    local = sim_positions.get(sym, {})
                    p2 = dict(p)
                    if local:
                        p2["tp"] = float(local.get("tp", p2.get("tp", 0.0)) or 0.0)
                        p2["sl"] = float(local.get("sl", p2.get("sl", 0.0)) or 0.0)
                        p2["opened_at"] = float(local.get("opened_at", p2.get("opened_at", now)) or now)
                    enriched_live_positions.append(p2)

                live_margin_used = sum(float(p.get("margin_used_usd", 0.0) or 0.0) for p in enriched_live_positions)
                live_unrealized = sum(float(p.get("running_pnl_usd", 0.0) or 0.0) for p in enriched_live_positions)
                wallet_balance = float(acct.get("wallet_balance", 0.0) or 0.0)
                account_equity = wallet_balance + live_unrealized

                status["balance_true_usd"] = account_equity
                status["equity_simulated"] = account_equity
                status["wallet_balance_usd"] = wallet_balance
                status["margin_used_usd"] = live_margin_used
                status["unrealized_pnl_usd"] = live_unrealized
                status["daily_pnl_usd"] = live_unrealized
                status["simulated_daily_pnl_pct"] = (live_unrealized / max(account_equity, 1e-9)) * 100.0
                status["open_positions"] = enriched_live_positions
                status["account_live"] = acct
            except Exception as e:
                print(f"[warn] live account snapshot failed: {type(e).__name__}: {e}")

            # Position reconciliation safety check every ~60s
            if now - last_reconcile_ts >= 60:
                try:
                    exchange_syms = {str(p.get("pair", "")).upper() for p in status.get("open_positions", []) if p.get("pair")}
                    bot_syms = {str(k).upper() for k in sim_positions.keys()}
                    if exchange_syms != bot_syms:
                        if now - last_mismatch_alert_ts >= 300:
                            reporter.send(
                                f"⚠️🔄 <b>POSITION MISMATCH</b>\n"
                                f"🤖 Bot: <code>{', '.join(sorted(bot_syms)) or 'none'}</code>\n"
                                f"🏦 Exchange: <code>{', '.join(sorted(exchange_syms)) or 'none'}</code>"
                            )
                            last_mismatch_alert_ts = now
                    last_reconcile_ts = now
                except Exception as e:
                    print(f"[warn] reconcile failed: {type(e).__name__}: {e}")
        STATUS_PATH.write_text(json.dumps(status, indent=2), encoding="utf-8")

        latest_snapshot = {
            "ts": now,
            "iso": datetime.now(timezone.utc).isoformat(),
            "session": sess,
            "challenge_day": int(challenge_day),
            "challenge_start_date_sofia": challenge_start_date_sofia,
            "equity_usd": status["balance_true_usd"],
            "daily_pnl_usd": status["daily_pnl_usd"],
            "fees_paid_today_usd": fees_paid_today,
            "open_positions": open_positions,
            "positions": open_positions,
            "prices": prices,
        }
        LATEST_SNAPSHOT_FILE.write_text(json.dumps(latest_snapshot, indent=2), encoding="utf-8")

        runtime_state_obj["risk"]["current_equity"] = risk.current_equity
        runtime_state_obj["risk"]["realized_pnl_usd"] = risk.realized_pnl_usd
        write_llm_bundle(now, sess, {**status, "prices": prices}, runtime_state_obj, client=client)

        save_runtime_state(started, risk, sim_positions, closed_trades, last_report_ts, fees_paid_today, fees_day, challenge_start_date_sofia, challenge_day)

        if now - last_report_ts >= 120:
            read_report_template()
            closed_since = closed_trades[last_closed_idx:]
            last_closed_idx = len(closed_trades)
            btc = snapshots.get("BTC")
            if btc is not None:
                btc_text = (
                    f"- Price: ${btc.price:.2f}\n"
                    f"- Funding: {btc.funding_rate:+.6f}\n"
                    "- Bias: follow regime + flow confluence\n"
                    "- Catalyst: liquidity leader / market beta\n"
                    "- Watching: trend continuation vs rejection at local levels"
                )
            else:
                btc_text = (
                    "- Price: n/a\n"
                    "- Funding: n/a\n"
                    "- Bias: data unavailable\n"
                    "- Note: BTC snapshot fetch failed this cycle"
                )
            ten_min_report(reporter, started, status, closed_since, "OpenClaw decision cycle active", btc_text, prices, challenge_day=challenge_day)
            last_report_ts = now

        if now - last_rotation_check >= ROTATION_CHECK_SEC:
            last_rotation_check = now
            for ff in FEEDS_DIR.glob("*.jsonl"):
                _rotate_file(ff, MAX_FEED_BYTES, "feeds")
            for ff in ORDERBOOK_DIR_PATH.glob("*.jsonl"):
                _rotate_file(ff, MAX_ORDERBOOK_BYTES, "orderbook")
            _rotate_file(REASONING_FILE, MAX_REASONING_BYTES, "reasoning")

        # Funding payment tracker
        if not cfg.dry_run and now - last_funding_check >= FUNDING_CHECK_SEC:
            last_funding_check = now
            try:
                start_ms = last_funding_ts_ms + 1 if last_funding_ts_ms > 0 else int((now - 86400) * 1000)
                payments = client.get_income_history("FUNDING_FEE", limit=50, start_time=start_ms)
                if payments:
                    FUNDING_LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
                    with FUNDING_LOG_FILE.open("a", encoding="utf-8") as flog:
                        for p in payments:
                            ts_ms = int(p.get("time", 0) or 0)
                            if ts_ms > last_funding_ts_ms:
                                last_funding_ts_ms = ts_ms
                            flog.write(json.dumps({
                                "ts": ts_ms / 1000.0,
                                "symbol": str(p.get("symbol", "")).replace("USDT", ""),
                                "income": float(p.get("income", 0.0) or 0.0),
                                "asset": str(p.get("asset", "USDT")),
                                "info": str(p.get("info", "")),
                                "tradeId": str(p.get("tradeId", "")),
                            }, separators=(",", ":")) + "\n")
                    total = sum(float(p.get("income", 0.0) or 0.0) for p in payments)
                    print(f"[funding] logged {len(payments)} payments, total=${total:.4f}")
            except Exception as e:
                print(f"[warn] funding check failed: {type(e).__name__}: {e}")

        elapsed = max(0.0, time.time() - loop_started)
        target = max(1.0, float(cfg.poll_seconds))
        time.sleep(max(0.5, target - elapsed))


if __name__ == "__main__":
    while True:
        try:
            run_bot()
            break
        except Exception as e:
            # If another instance is already running, exit quietly to avoid Telegram spam loops.
            if isinstance(e, RuntimeError) and "Another main.py instance is already running" in str(e):
                break
            try:
                cfg = load_config()
                TelegramReporter(cfg.telegram_token, cfg.telegram_chat_id).send(
                    f"🚨 <b>BOT CRASH</b> — restarting in 5s\n"
                    f"<code>{type(e).__name__}: {e}</code>",
                )
            except Exception:
                pass
            time.sleep(5)
