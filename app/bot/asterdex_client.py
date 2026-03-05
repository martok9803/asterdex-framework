"""
AsterDEX Futures REST adapter (HMAC-SHA256).
Auth style:
- API key header: X-MBX-APIKEY
- Signed params: signature=HMAC_SHA256(secret, query)
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from urllib.parse import urlencode

import requests

from bot.models import MarketSnapshot, PositionPlan

ORDERBOOK_DIR = Path("/mnt/storage/asterdex/orderbook")


class AsterDexClient:
    def __init__(self, base_url: str, ws_url: str, api_key: str, api_secret: str, api_passphrase: str, dry_run: bool = True):
        self.base_url = base_url.rstrip("/")
        self.ws_url = ws_url
        self.api_key = api_key
        self.api_secret = api_secret
        self.api_passphrase = api_passphrase
        self.dry_run = dry_run
        self.session = requests.Session()
        self.last_used_weight_1m = 0
        self._symbol_rules_cache: dict[str, dict] = {}
        if self.api_key:
            self.session.headers.update({"X-MBX-APIKEY": self.api_key})

    def validate_credentials(self) -> bool:
        return all([self.base_url, self.api_key, self.api_secret])

    def _sign(self, params: dict) -> str:
        query = urlencode(params, doseq=True)
        return hmac.new(self.api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()

    def _update_quota_headers(self, response: requests.Response):
        used = response.headers.get("x-mbx-used-weight-1m") or response.headers.get("X-MBX-USED-WEIGHT-1M")
        if used is not None:
            try:
                self.last_used_weight_1m = int(float(used))
            except Exception:
                pass

    def remaining_quota_pct(self, quota_limit_1m: int) -> float:
        if quota_limit_1m <= 0:
            return 100.0
        used_pct = min(100.0, (self.last_used_weight_1m / quota_limit_1m) * 100.0)
        return max(0.0, 100.0 - used_pct)

    def _public_get(self, path: str, params: dict | None = None) -> dict:
        url = f"{self.base_url}{path}"
        r = self.session.get(url, params=params or {}, timeout=12)
        self._update_quota_headers(r)
        r.raise_for_status()
        return r.json()

    def _signed_request(self, method: str, path: str, params: dict | None = None) -> dict:
        params = dict(params or {})
        params["timestamp"] = int(time.time() * 1000)
        params.setdefault("recvWindow", 5000)
        params["signature"] = self._sign(params)

        url = f"{self.base_url}{path}"
        method = method.upper()
        if method == "GET":
            r = self.session.get(url, params=params, timeout=12)
        elif method == "POST":
            r = self.session.post(url, params=params, timeout=12)
        elif method == "DELETE":
            r = self.session.delete(url, params=params, timeout=12)
        else:
            raise ValueError(f"Unsupported method: {method}")

        self._update_quota_headers(r)
        if not r.ok:
            detail = r.text[:400]
            raise requests.HTTPError(f"{r.status_code} {detail}", response=r)
        return r.json() if r.text else {}

    def _get_symbol_rules(self, symbol_usdt: str) -> dict:
        cached = self._symbol_rules_cache.get(symbol_usdt)
        if cached:
            return cached
        info = self._public_get("/fapi/v1/exchangeInfo")
        symbols = info.get("symbols", []) if isinstance(info, dict) else []
        row = next((s for s in symbols if s.get("symbol") == symbol_usdt), None) or {}
        filters = {f.get("filterType"): f for f in row.get("filters", []) if isinstance(f, dict)}
        lot = filters.get("MARKET_LOT_SIZE") or filters.get("LOT_SIZE") or {}
        pf = filters.get("PRICE_FILTER") or {}
        rules = {
            "step_size": str(lot.get("stepSize", "0.001")),
            "min_qty": str(lot.get("minQty", "0.001")),
            "min_notional": str((filters.get("MIN_NOTIONAL") or {}).get("notional", "5")),
            "tick_size": str(pf.get("tickSize", "0.0001")),
        }
        self._symbol_rules_cache[symbol_usdt] = rules
        return rules

    @staticmethod
    def _floor_to_step(value: Decimal, step: Decimal) -> Decimal:
        if step <= 0:
            return value
        units = (value / step).to_integral_value(rounding=ROUND_DOWN)
        return units * step

    def _normalize_price(self, symbol_usdt: str, price: float) -> str:
        rules = self._get_symbol_rules(symbol_usdt)
        tick = Decimal(rules.get("tick_size", "0.0001"))
        p = Decimal(str(max(price, 0.0)))
        p = self._floor_to_step(p, tick)
        exp = max(0, -tick.as_tuple().exponent)
        return f"{p:.{exp}f}"

    def change_margin_type(self, symbol: str, margin_type: str = "ISOLATED") -> dict:
        if self.dry_run:
            return {"status": "dry_run", "symbol": symbol, "marginType": margin_type}
        return self._signed_request("POST", "/fapi/v1/marginType", {"symbol": f"{symbol}USDT", "marginType": margin_type})

    def change_leverage(self, symbol: str, leverage: int) -> dict:
        if self.dry_run:
            return {"status": "dry_run", "symbol": symbol, "leverage": leverage}
        return self._signed_request("POST", "/fapi/v1/leverage", {"symbol": f"{symbol}USDT", "leverage": int(leverage)})

    def ensure_isolated_mode(self, symbol: str, leverage: int) -> None:
        if self.dry_run:
            return
        try:
            self.change_margin_type(symbol, "ISOLATED")
        except Exception as e:
            msg = str(e)
            if "No need to change" not in msg and "-4046" not in msg and "-4068" not in msg:
                # non-fatal margin mode error, continue but log via exception path in caller if needed
                pass
        # Leverage set is required for deterministic risk; let errors raise.
        self.change_leverage(symbol, int(leverage))

    def _normalize_market_qty(self, symbol_usdt: str, qty: float, mark_price: float) -> str:
        rules = self._get_symbol_rules(symbol_usdt)
        step = Decimal(rules["step_size"])
        min_qty = Decimal(rules["min_qty"])
        min_notional = Decimal(rules["min_notional"])

        q = Decimal(str(max(qty, 0.0)))
        q = self._floor_to_step(q, step)

        if q < min_qty:
            q = min_qty

        px = Decimal(str(max(mark_price, 1e-9)))
        if q * px < min_notional:
            q = self._floor_to_step((min_notional / px), step)
            if q < min_qty:
                q = min_qty

        # format precision from step (e.g. 0.1->1dp, 0.001->3dp)
        exp = max(0, -step.as_tuple().exponent)
        return f"{q:.{exp}f}"

    def ping(self) -> bool:
        # Futures-style server time endpoint
        self._public_get("/fapi/v1/time")
        return True

    def get_klines(self, symbol: str, interval: str, limit: int = 120) -> list:
        sym = f"{symbol}USDT"
        return self._public_get("/fapi/v1/klines", {"symbol": sym, "interval": interval, "limit": limit})

    def _log_orderbook(self, symbol: str, bids: list, asks: list, timestamp: float) -> None:
        """
        Store L2 orderbook snapshots for future OFI analysis.
        CRITICAL: This is optional - if it fails, don't break trading.
        """
        try:
            ORDERBOOK_DIR.mkdir(parents=True, exist_ok=True)
            file_path = ORDERBOOK_DIR / f"{symbol}.jsonl"
            snapshot = {
                "ts": timestamp,
                "bids": [[float(p), float(q)] for p, q in bids[:10]],
                "asks": [[float(p), float(q)] for p, q in asks[:10]],
            }
            with file_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(snapshot, separators=(",", ":")) + "\n")
        except Exception:
            # Silent fail - don't let logging errors break trading
            pass

    def fetch_market_snapshot(self, symbol: str) -> MarketSnapshot:
        sym = f"{symbol}USDT"

        price = float(self._public_get("/fapi/v1/ticker/price", {"symbol": sym})["price"])
        funding = self._public_get("/fapi/v1/premiumIndex", {"symbol": sym})
        funding_rate = float(funding.get("lastFundingRate", 0.0))

        oi = self._public_get("/fapi/v1/openInterest", {"symbol": sym})
        open_interest = float(oi.get("openInterest", 0.0))

        t24 = self._public_get("/fapi/v1/ticker/24hr", {"symbol": sym})
        qv = float(t24.get("quoteVolume", 0.0))
        chg = float(t24.get("priceChangePercent", 0.0))
        bias = max(-0.25, min(0.25, chg / 100.0))
        buy_volume = qv * (0.5 + bias)
        sell_volume = qv * (0.5 - bias)

        # Orderbook depth (top 20) for imbalance + spread context
        large_bid_ask_imbalance = 0.0
        liquidation_cluster_distance_pct = 0.8
        try:
            depth = self._public_get("/fapi/v1/depth", {"symbol": sym, "limit": 20})
            bids = depth.get("bids", []) if isinstance(depth, dict) else []
            asks = depth.get("asks", []) if isinstance(depth, dict) else []
            self._log_orderbook(symbol, bids, asks, time.time())
            bid_qty = sum(float(b[1]) for b in bids[:20]) if bids else 0.0
            ask_qty = sum(float(a[1]) for a in asks[:20]) if asks else 0.0
            denom = max(bid_qty + ask_qty, 1e-9)
            large_bid_ask_imbalance = (bid_qty - ask_qty) / denom
            best_bid = float(bids[0][0]) if bids else price
            best_ask = float(asks[0][0]) if asks else price
            mid = max((best_bid + best_ask) / 2.0, 1e-9)
            spread_pct = ((best_ask - best_bid) / mid) * 100.0
            liquidation_cluster_distance_pct = max(0.0, spread_pct)
        except Exception:
            pass

        # Optional/placeholder metrics when endpoints are unavailable/expensive
        long_short_ratio = 1.0
        volume_spike_zscore = 0.0

        return MarketSnapshot(
            symbol=symbol,
            price=price,
            funding_rate=funding_rate,
            open_interest_change_pct=open_interest,  # placeholder until OI history diff is implemented
            long_short_ratio=long_short_ratio,
            buy_volume=buy_volume,
            sell_volume=sell_volume,
            large_bid_ask_imbalance=large_bid_ask_imbalance,
            liquidation_cluster_distance_pct=liquidation_cluster_distance_pct,
            volume_spike_zscore=volume_spike_zscore,
        )

    def get_equity(self) -> float:
        data = self._signed_request("GET", "/fapi/v2/account")
        return float(data.get("totalWalletBalance", 0.0))

    def get_account_snapshot(self) -> dict:
        data = self._signed_request("GET", "/fapi/v2/account")
        return {
            "wallet_balance": float(data.get("totalWalletBalance", 0.0) or 0.0),
            "available_balance": float(data.get("availableBalance", 0.0) or 0.0),
            "can_trade": bool(data.get("canTrade", False)),
            "fee_tier": data.get("feeTier"),
            "total_unrealized_profit": float(data.get("totalUnrealizedProfit", 0.0) or 0.0),
        }

    def get_open_positions_snapshot(self) -> list[dict]:
        data = self._signed_request("GET", "/fapi/v2/positionRisk")
        if isinstance(data, dict):
            data = [data]
        out = []
        for p in data:
            amt = float(p.get("positionAmt", 0.0) or 0.0)
            if abs(amt) <= 0:
                continue
            entry = float(p.get("entryPrice", 0.0) or 0.0)
            mark = float(p.get("markPrice", 0.0) or 0.0)
            notional = abs(float(p.get("notional", 0.0) or 0.0))
            lev = int(float(p.get("leverage", 1) or 1))
            side = "LONG" if amt > 0 else "SHORT"
            upnl = float(p.get("unRealizedProfit", 0.0) or 0.0)
            out.append(
                {
                    "pair": str(p.get("symbol", "")).replace("USDT", ""),
                    "direction": side,
                    "entry": entry,
                    "current_price": mark,
                    "tp": 0.0,
                    "sl": 0.0,
                    "leverage": lev,
                    "margin_mode": p.get("marginType", "unknown"),
                    "notional_usd": notional,
                    "quantity": abs(amt),
                    "running_pnl_usd": upnl,
                    "margin_used_usd": notional / max(lev, 1),
                    "fee_open_usd": 0.0,
                    "fee_close_est_usd": 0.0,
                    "fees_paid_usd": 0.0,
                    "opened_at": time.time(),
                }
            )
        return out

    def has_open_position(self, symbol: str) -> bool:
        sym = f"{symbol}USDT"
        data = self._signed_request("GET", "/fapi/v2/positionRisk", {"symbol": sym})
        if isinstance(data, dict):
            data = [data]
        for p in data:
            if p.get("symbol") == sym and abs(float(p.get("positionAmt", 0.0))) > 0:
                return True
        return False

    def new_order(self, **params) -> dict:
        if self.dry_run:
            return {"status": "dry_run", **params}
        return self._signed_request("POST", "/fapi/v1/order", params)

    def cancel_order(self, symbol: str, order_id: int | str) -> dict:
        if self.dry_run:
            return {"status": "dry_run", "symbol": symbol, "orderId": order_id}
        return self._signed_request("DELETE", "/fapi/v1/order", {"symbol": f"{symbol}USDT", "orderId": int(order_id)})

    def cancel_all_orders(self, symbol: str) -> dict:
        if self.dry_run:
            return {"status": "dry_run", "symbol": symbol}
        return self._signed_request("DELETE", "/fapi/v1/allOpenOrders", {"symbol": f"{symbol}USDT"})

    def get_position_risk(self, symbol: str | None = None):
        params = {"symbol": f"{symbol}USDT"} if symbol else None
        return self._signed_request("GET", "/fapi/v2/positionRisk", params)

    def get_funding_rate_history(self, symbol: str, limit: int = 3) -> list[dict]:
        sym = f"{symbol}USDT" if not str(symbol).upper().endswith("USDT") else str(symbol).upper()
        data = self._public_get("/fapi/v1/fundingRate", {"symbol": sym, "limit": max(1, int(limit))})
        return data if isinstance(data, list) else []

    def get_income_history(self, income_type: str = "FUNDING_FEE", limit: int = 50, start_time: int | None = None) -> list[dict]:
        """Fetch account income history (funding fees, realized PnL, commissions, etc.)."""
        params: dict = {"incomeType": income_type, "limit": min(limit, 1000)}
        if start_time is not None:
            params["startTime"] = int(start_time)
        data = self._signed_request("GET", "/fapi/v1/income", params)
        return data if isinstance(data, list) else []

    def get_open_orders(self, symbol: str) -> list[dict]:
        if self.dry_run:
            return []
        data = self._signed_request("GET", "/fapi/v1/openOrders", {"symbol": f"{symbol}USDT"})
        return data if isinstance(data, list) else []

    def get_order(self, symbol: str, order_id: int | str) -> dict:
        if self.dry_run:
            return {"status": "dry_run", "symbol": symbol, "orderId": order_id}
        return self._signed_request("GET", "/fapi/v1/order", {"symbol": f"{symbol}USDT", "orderId": int(order_id)})

    def place_order_with_tp_sl(self, plan: PositionPlan) -> dict:
        sym = f"{plan.symbol}USDT"
        side = "BUY" if plan.side == "LONG" else "SELL"
        close_side = "SELL" if side == "BUY" else "BUY"

        if self.dry_run:
            return {
                "status": "placed",
                "mode": "dry_run",
                "symbol": plan.symbol,
                "side": plan.side,
                "entry": plan.entry,
                "quantity": 0.0,
                "tp_order_id": None,
                "sl_order_id": None,
            }

        mark_price = plan.entry if plan.entry > 0 else 1
        raw_qty = max(plan.size_notional_usd / mark_price, 0.0)
        qty_str = self._normalize_market_qty(sym, raw_qty, mark_price)

        self.ensure_isolated_mode(plan.symbol, plan.leverage)

        entry = self.new_order(symbol=sym, side=side, type="MARKET", quantity=qty_str)
        # Try to resolve final fill details for market entry.
        fill = dict(entry)
        try:
            oid = entry.get("orderId")
            if oid is not None:
                fill = self.get_order(plan.symbol, oid)
        except Exception:
            fill = dict(entry)

        tp_price = self._normalize_price(sym, plan.take_profit)
        sl_price = self._normalize_price(sym, plan.stop_loss)

        tp_resp = self.new_order(
            symbol=sym,
            side=close_side,
            type="TAKE_PROFIT_MARKET",
            stopPrice=tp_price,
            closePosition="true",
            workingType="MARK_PRICE",
        )

        sl_resp = self.new_order(
            symbol=sym,
            side=close_side,
            type="STOP_MARKET",
            stopPrice=sl_price,
            closePosition="true",
            workingType="MARK_PRICE",
        )

        avg_price = float(fill.get("avgPrice", 0.0) or 0.0)
        if avg_price <= 0:
            avg_price = float(fill.get("price", 0.0) or 0.0)
        if avg_price <= 0:
            avg_price = float(plan.entry)

        exec_qty = float(fill.get("executedQty", 0.0) or 0.0)
        if exec_qty <= 0:
            exec_qty = float(fill.get("origQty", 0.0) or 0.0)
        if exec_qty <= 0:
            exec_qty = float(qty_str)

        return {
            "status": "placed",
            "mode": "live",
            "symbol": plan.symbol,
            "side": plan.side,
            "entry": avg_price,
            "quantity": exec_qty,
            "tp_order_id": tp_resp.get("orderId"),
            "sl_order_id": sl_resp.get("orderId"),
            "entry_order_id": fill.get("orderId", entry.get("orderId")),
        }

    def close_position(self, symbol: str) -> dict:
        sym = f"{symbol}USDT"
        if self.dry_run:
            return {"status": "closed", "mode": "dry_run", "symbol": symbol}

        positions = self._signed_request("GET", "/fapi/v2/positionRisk", {"symbol": sym})
        if isinstance(positions, dict):
            positions = [positions]

        for p in positions:
            amt = float(p.get("positionAmt", 0.0))
            if abs(amt) <= 0:
                continue
            side = "SELL" if amt > 0 else "BUY"
            mark_price = float(p.get("markPrice", 0.0) or 0.0)
            qty_str = self._normalize_market_qty(sym, abs(amt), mark_price if mark_price > 0 else 1.0)
            self._signed_request(
                "POST",
                "/fapi/v1/order",
                {"symbol": sym, "side": side, "type": "MARKET", "quantity": qty_str},
            )
        return {"status": "closed", "mode": "live", "symbol": symbol}
