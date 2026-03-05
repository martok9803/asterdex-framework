from __future__ import annotations

import json
from pathlib import Path
from typing import Any

CANDLES_ROOT = Path("/mnt/storage/asterdex/candles")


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
                    lines = lines[1:]
                if len(lines) >= n or pos == 0:
                    break
                chunk *= 2
                pos = max(0, end - chunk)
        return lines
    except Exception:
        return []


def tail_jsonl(path: Path, n_lines: int) -> list[dict[str, Any]]:
    if n_lines <= 0 or not path.exists():
        return []
    lines = _read_tail_lines(path, n_lines)
    out: list[dict[str, Any]] = []
    for ln in lines[-n_lines:]:
        ln = ln.strip()
        if not ln:
            continue
        try:
            row = json.loads(ln)
            if isinstance(row, dict):
                out.append(row)
        except Exception:
            continue
    return out


def load_candles(symbol: str, tf: str, n: int = 200, include_forming: bool = False) -> list[dict[str, Any]]:
    path = CANDLES_ROOT / symbol.upper() / f"{tf}.jsonl"
    rows = tail_jsonl(path, max(1, n * 3))
    out: list[dict[str, Any]] = []
    for r in rows:
        if not include_forming and bool(r.get("forming", False)):
            continue
        # Support both wrapped rows ({..., "candle": {...}}) and flat candle rows.
        c = r.get("candle") if isinstance(r.get("candle"), dict) else r
        if not isinstance(c, dict):
            continue
        try:
            out.append(
                {
                    "t_open": int(c.get("t_open", 0) or 0),
                    "open": float(c.get("open", 0.0) or 0.0),
                    "high": float(c.get("high", 0.0) or 0.0),
                    "low": float(c.get("low", 0.0) or 0.0),
                    "close": float(c.get("close", 0.0) or 0.0),
                    "buy_vol_delta": float(c.get("buy_vol_delta", 0.0) or 0.0),
                    "sell_vol_delta": float(c.get("sell_vol_delta", 0.0) or 0.0),
                    "oi_delta": float(c.get("oi_delta", 0.0) or 0.0),
                    "tick_count": int(c.get("tick_count", 0) or 0),
                }
            )
        except Exception:
            continue
    return out[-n:]
