from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

EPS = 1e-9


def _classify(f: dict) -> tuple[str, str]:
    trend_macro = float(f.get("trend_macro", 0.0) or 0.0)
    trend_micro = float(f.get("trend_micro", 0.0) or 0.0)
    body_dom = float(f.get("body_dom_micro", 0.0) or 0.0)
    atr_micro = float(f.get("atr_micro", 0.0) or 0.0)
    atr_macro = float(f.get("atr_macro", 0.0) or 0.0)
    range_pos = float(f.get("range_pos_20", 0.5) or 0.5)

    if trend_macro >= 4 and trend_micro >= 2 and body_dom >= 0.55:
        return "STRONG_TREND_UP", "macro+micro aligned up with strong candle bodies"
    if trend_macro <= -4 and trend_micro <= -2 and body_dom >= 0.55:
        return "STRONG_TREND_DOWN", "macro+micro aligned down with strong candle bodies"
    if abs(trend_micro) <= 1 and abs(trend_macro) <= 2 and body_dom < 0.45:
        return "RANGE", "weak trend scores and low body dominance"
    if (atr_micro / max(atr_macro, EPS)) >= 1.5 and body_dom >= 0.55 and (range_pos >= 0.95 or range_pos <= 0.05):
        return "HIGH_VOL_BREAKOUT", "micro vol expansion at range edge with strong bodies"
    if trend_macro > 0:
        return "WEAK_TREND_UP", "macro positive but strict trend criteria not fully met"
    if trend_macro < 0:
        return "WEAK_TREND_DOWN", "macro negative but strict trend criteria not fully met"
    return "RANGE", "fallback neutral classification"


def generate_regime(features_path: Path, out_path: Path) -> dict:
    if not features_path.exists():
        payload = {
            "ts": time.time(),
            "iso": datetime.now(timezone.utc).isoformat(),
            "symbols": {},
        }
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return payload

    features = json.loads(features_path.read_text(encoding="utf-8"))
    out = {
        "ts": time.time(),
        "iso": datetime.now(timezone.utc).isoformat(),
        "symbols": {},
    }
    for sym, f in (features.get("symbols") or {}).items():
        regime, notes = _classify(f if isinstance(f, dict) else {})
        out["symbols"][sym] = {
            "regime": regime,
            "micro_tf": (f or {}).get("micro_tf", ""),
            "macro_tf": (f or {}).get("macro_tf", ""),
            "notes": notes,
        }

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--features", default="/mnt/storage/asterdex/context/features_snapshot.json")
    ap.add_argument("--out", default="/mnt/storage/asterdex/context/regime.json")
    args = ap.parse_args()
    generate_regime(Path(args.features), Path(args.out))


if __name__ == "__main__":
    main()
