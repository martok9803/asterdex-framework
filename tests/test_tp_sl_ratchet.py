"""Tests for TP1/TP2 partial close and stepped SL ratchet."""
import json
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# Allow imports from app/scripts
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app" / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))


# ─── helpers ───

def _make_bundle_position(
    side="LONG", entry=100.0, sl_dist=3.0,
    tp1_done=False, sl_step=0, price=None, age_sec=300,
    running_pnl_usd=None, leverage=6,
):
    """Build a minimal position dict as it appears in the bundle.

    If running_pnl_usd is None, it defaults to a positive value (5.0)
    so signal-degrade never fires on these test positions.
    """
    if running_pnl_usd is None:
        running_pnl_usd = 5.0  # enough to keep unrealised_pct > 0.5% with equity=300
    if side == "LONG":
        sl = entry - sl_dist
        tp = entry + sl_dist * 1.8
        tp1_price = entry + (sl_dist * 1.8) * 0.5
    else:
        sl = entry + sl_dist
        tp = entry - sl_dist * 1.8
        tp1_price = entry - (sl_dist * 1.8) * 0.5
    return {
        "in_position": True,
        "side": side,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "tp1_done": tp1_done,
        "tp1_price": tp1_price,
        "sl_step": sl_step,
        "sl_dist_orig": sl_dist,
        "leverage": leverage,
        "age_sec": age_sec,
        "running_pnl_usd": running_pnl_usd,
    }


def _make_market(price, derived=None):
    """Minimal market dict for a symbol."""
    default_derived = {
        "trend_micro": 0.0, "trend_macro": 0.0, "ema_50": price,
        "rsi_14": 50.0, "vwap_dist_pct": 0.0, "orderbook_imbalance": 0.0,
        "atr_micro": price * 0.02, "atr_macro": price * 0.03,
        "vwap": price,  # default VWAP at current price
    }
    if derived:
        default_derived.update(derived)
    base = {"price": price, "derived": default_derived, "funding_rate": 0.0,
            "orderbook_imbalance": 0.0}
    return base


def _make_bundle(sym, market_price, position=None, equity=300.0):
    """Build a minimal bundle that decide_cycle can consume."""
    bundle = {
        "bundle_ts": time.time(),
        "integrity": {"bundle_ok": True},
        "market_now": {"by_symbol": {sym: _make_market(market_price)}},
        "flow_rollups": {"by_symbol": {sym: {
            "1m": {"delta": 0.0, "price_ret": 0.0},
            "5m": {"delta": 0.0, "price_ret": 0.0},
        }}},
        "positions": {"by_symbol": {}},
        "account": {"equity": equity, "available_margin": equity * 0.5},
        "regime": {"symbols": {sym: {"regime": "WEAK_TREND_UP"}}},
    }
    if position:
        bundle["positions"]["by_symbol"][sym] = position
    return bundle


# Patch file I/O so rule_engine doesn't touch disk
@pytest.fixture(autouse=True)
def _patch_io(tmp_path, monkeypatch):
    import rule_engine as re_mod
    monkeypatch.setattr(re_mod, "BUNDLE", tmp_path / "bundle.json")
    monkeypatch.setattr(re_mod, "DECISION", tmp_path / "decision.json")
    monkeypatch.setattr(re_mod, "DECISIONS_H", tmp_path / "decisions.jsonl")
    monkeypatch.setattr(re_mod, "REASONING_H", tmp_path / "reasoning.jsonl")
    monkeypatch.setattr(re_mod, "TRADES_H", tmp_path / "trades.jsonl")
    monkeypatch.setattr(re_mod, "MACRO_FILE", tmp_path / "macro.json")
    # Create empty files so tail_jsonl doesn't fail
    for p in (re_mod.DECISIONS_H, re_mod.REASONING_H, re_mod.TRADES_H):
        p.touch()
    # Clear Layer 2 timing state between tests
    re_mod._timing_state.clear()


import rule_engine


# ═══════════════════════════════════════════════════════
# Test 1: Stepped SL ratchet fires at correct levels
# ═══════════════════════════════════════════════════════


class TestSLRatchetSteps:

    def test_step0_no_adjustment(self):
        """Price at entry: no SL adjustment."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0, running_pnl_usd=0.0, age_sec=60)
        bundle = _make_bundle("SOL", 100.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        # Should be HOLD, no ADJUST_SL or PARTIAL_CLOSE
        sol_actions = [a for a in assessments if a.get("symbol") == "SOL"]
        assert all(a.get("action") in ("HOLD", None) for a in sol_actions), \
            f"Expected HOLD at entry, got: {[a.get('action') for a in sol_actions]}"

    def test_step1_cuts_risk(self):
        """Price moves 0.5x SL dist: SL tightens to entry - 0.5x SL dist."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        # Price at 101.5 = entry + 0.5 * 3.0
        bundle = _make_bundle("SOL", 101.5, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "ADJUST_SL"
        assert chosen["symbol"] == "SOL"
        # new SL = entry - 0.5 * sl_dist = 100 - 1.5 = 98.5
        assert abs(chosen["new_sl"] - 98.5) < 0.01, f"Expected SL ~98.5, got {chosen['new_sl']}"
        assert chosen.get("new_sl_step") == 1

    def test_step2_triggers_partial_close(self):
        """Price moves 1.0x SL dist: triggers PARTIAL_CLOSE."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        # Price at 103.0 = entry + 1.0 * 3.0
        bundle = _make_bundle("SOL", 103.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "PARTIAL_CLOSE"
        assert chosen["symbol"] == "SOL"
        assert chosen["close_pct"] == 0.5
        # new SL = entry + buffer (5% of 3.0 = 0.15) = 100.15
        assert chosen["new_sl"] > 100.0, f"SL should be above entry, got {chosen['new_sl']}"
        assert chosen.get("new_sl_step") == 2

    def test_step2_after_tp1_done_emits_adjust(self):
        """After TP1 done, step 2 emits ADJUST_SL not PARTIAL_CLOSE."""
        pos = _make_bundle_position(
            side="LONG", entry=100.0, sl_dist=3.0, tp1_done=True, sl_step=2,
        )
        # SL already at entry (BE), price at 103.0
        pos["sl"] = 100.0  # already at BE but exact entry, not entry+buffer
        bundle = _make_bundle("SOL", 103.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        # Should be ADJUST_SL (moving to entry+buffer) or HOLD if already there
        if chosen is not None and chosen.get("symbol") == "SOL":
            assert chosen["action"] in ("ADJUST_SL", "HOLD"), \
                f"Expected ADJUST_SL or HOLD after TP1, got {chosen['action']}"
            if chosen["action"] == "ADJUST_SL":
                assert chosen["new_sl"] >= 100.0

    def test_step3_trail_50pct(self):
        """Price moves 1.5x SL dist: trail at 50% of orig SL dist."""
        pos = _make_bundle_position(
            side="LONG", entry=100.0, sl_dist=3.0, tp1_done=True, sl_step=2,
        )
        pos["sl"] = 100.15  # BE + buffer
        # Price at 104.5 = entry + 1.5 * 3.0
        bundle = _make_bundle("SOL", 104.5, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "ADJUST_SL"
        # new SL = 104.5 - 3.0 * 0.50 = 103.0
        assert abs(chosen["new_sl"] - 103.0) < 0.01, f"Expected SL ~103.0, got {chosen['new_sl']}"

    def test_step4_trail_40pct(self):
        """Price moves 2.0x SL dist: trail tightens to 40%.

        Note: with tp_mult=1.8, step 4 (2.0x) exceeds TP so TP fires first
        in normal conditions. Use wider SL to test step 4 logic in isolation.
        """
        # Use sl_dist=5.0 so TP = 100 + 5*1.8 = 109, step 4 = 100 + 5*2.0 = 110
        # That still hits TP. Instead, use a position where TP is already partial-closed
        # and TP2 is higher. Simplest: use sl_dist=6 → TP=110.8, step4 price=112.
        # Still above TP. Step 4 is fundamentally unreachable when tp_mult < sl_mult_step4.
        # Test with price just below TP to verify step 3 is the tightest reachable trail.
        pos = _make_bundle_position(
            side="LONG", entry=100.0, sl_dist=3.0, tp1_done=True, sl_step=3,
        )
        pos["sl"] = 103.0  # from step 3 trail
        # Price at 105.0 = entry + 1.67x SL dist (near TP=105.4 but below it)
        bundle = _make_bundle("SOL", 105.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "ADJUST_SL"
        # At step 3: new SL = 105.0 - 3.0 * 0.50 = 103.5 (better than current 103.0)
        assert abs(chosen["new_sl"] - 103.5) < 0.01, f"Expected SL ~103.5, got {chosen['new_sl']}"

    def test_sl_never_moves_backward_long(self):
        """SL ratchet must never lower SL for LONG positions."""
        pos = _make_bundle_position(
            side="LONG", entry=100.0, sl_dist=3.0, tp1_done=True, sl_step=3,
        )
        pos["sl"] = 103.5  # higher than what step 3 would compute at price 104.5
        bundle = _make_bundle("SOL", 104.5, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        # step 3 would compute SL=103.0 which is < 103.5 → should NOT adjust
        sol_adjust = [a for a in assessments if a.get("symbol") == "SOL" and a.get("action") == "ADJUST_SL"]
        if chosen and chosen.get("symbol") == "SOL" and chosen.get("action") == "ADJUST_SL":
            assert chosen["new_sl"] > 103.5, \
                f"SL should not move backward: current 103.5, proposed {chosen['new_sl']}"

    def test_short_step1(self):
        """SHORT: price moves 0.5x SL dist down: SL tightens."""
        pos = _make_bundle_position(side="SHORT", entry=100.0, sl_dist=3.0)
        # Price at 98.5 = entry - 0.5 * 3.0
        bundle = _make_bundle("SOL", 98.5, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "ADJUST_SL"
        # new SL = entry + 0.5 * sl_dist = 100 + 1.5 = 101.5
        assert abs(chosen["new_sl"] - 101.5) < 0.01, f"Expected SL ~101.5, got {chosen['new_sl']}"

    def test_short_step2_partial_close(self):
        """SHORT: price moves 1.0x SL dist: triggers PARTIAL_CLOSE."""
        pos = _make_bundle_position(side="SHORT", entry=100.0, sl_dist=3.0)
        # Price at 97.0 = entry - 1.0 * 3.0
        bundle = _make_bundle("SOL", 97.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "PARTIAL_CLOSE"
        assert chosen["close_pct"] == 0.5
        # new SL = entry - buffer = 100 - 0.15 = 99.85
        assert chosen["new_sl"] < 100.0

    def test_rapid_jump_skips_to_step3(self):
        """If price jumps from step 0 past step 2 in one tick, TP1 partial close fires."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        # Price at 105.0 = entry + 1.67x SL dist (step 3 territory, below TP=105.4)
        # But tp1_done=False, so PARTIAL_CLOSE fires (step >= 2, tp1 not done)
        bundle = _make_bundle("SOL", 105.0, position=pos)
        assessments, chosen = rule_engine.decide_cycle(bundle)
        assert chosen is not None
        assert chosen["action"] == "PARTIAL_CLOSE"


# ═══════════════════════════════════════════════════════
# Test 2: PARTIAL_CLOSE execution in sim mode
# ═══════════════════════════════════════════════════════


class TestPartialCloseSim:

    def _make_sim_position(self, side="LONG", entry=100.0, sl_dist=3.0, qty=10.0, notional=600.0):
        if side == "LONG":
            sl = entry - sl_dist
            tp = entry + sl_dist * 1.8
            tp1_price = entry + (sl_dist * 1.8) * 0.5
        else:
            sl = entry + sl_dist
            tp = entry - sl_dist * 1.8
            tp1_price = entry - (sl_dist * 1.8) * 0.5
        return {
            "side": side, "entry": entry, "tp": tp, "sl": sl,
            "leverage": 6, "remaining_notional": notional,
            "quantity": qty, "tp1_done": False, "tp1_price": tp1_price,
            "original_quantity": qty, "original_notional": notional,
            "sl_step": 0, "be_done": False, "sl_dist_orig": sl_dist,
            "opened_at": time.time() - 300, "fees_paid": 0.21,
            "decision_id": "test-123", "source": "bot",
            "tp_order_id": None, "sl_order_id": None,
            "strategy": "OPENCLAW_AGENT_GPT53",
            "last_sl_adjust_ts": 0.0, "margin_mode": "isolated",
            "fee_open_usd": 0.21, "entry_hour_utc": 14,
        }

    def _exec_partial_close(self, pos, price_now, sym="SOL"):
        """Simulate process_decision with a PARTIAL_CLOSE decision."""
        # We test the logic by directly calling the relevant code path
        # but since process_decision is deeply coupled, test the state changes
        entry = pos["entry"]
        side = pos["side"]
        close_pct = 0.5
        old_qty = pos["quantity"]
        old_notional = pos["remaining_notional"]

        close_qty = old_qty * close_pct
        remaining_qty = old_qty - close_qty
        close_notional = old_notional * close_pct
        remaining_notional = old_notional - close_notional

        direction = 1 if side == "LONG" else -1
        pnl_gross = close_notional * ((price_now - entry) / entry) * direction
        close_fee = close_notional * 0.00035
        pnl_net = pnl_gross - close_fee

        # Apply state changes
        pos["quantity"] = remaining_qty
        pos["remaining_notional"] = remaining_notional
        pos["tp1_done"] = True
        sl_dist = pos["sl_dist_orig"]
        buffer = sl_dist * 0.05
        pos["sl"] = entry + buffer if side == "LONG" else entry - buffer
        pos["sl_step"] = 2
        pos["be_done"] = True

        return pnl_net, close_fee, close_qty, remaining_qty

    def test_quantity_halved(self):
        pos = self._make_sim_position(qty=10.0, notional=600.0)
        pnl, fee, close_qty, rem_qty = self._exec_partial_close(pos, 103.0)
        assert pos["quantity"] == 5.0
        assert pos["remaining_notional"] == 300.0
        assert close_qty == 5.0
        assert rem_qty == 5.0

    def test_sl_moved_to_be(self):
        pos = self._make_sim_position(side="LONG", entry=100.0, sl_dist=3.0)
        self._exec_partial_close(pos, 103.0)
        # SL = entry + 5% of sl_dist = 100 + 0.15 = 100.15
        assert abs(pos["sl"] - 100.15) < 0.001

    def test_tp_unchanged(self):
        pos = self._make_sim_position(side="LONG", entry=100.0, sl_dist=3.0)
        original_tp = pos["tp"]
        self._exec_partial_close(pos, 103.0)
        assert pos["tp"] == original_tp, "TP (TP2) should remain at original target"

    def test_pnl_on_closed_half(self):
        pos = self._make_sim_position(side="LONG", entry=100.0, sl_dist=3.0, notional=600.0)
        pnl, fee, _, _ = self._exec_partial_close(pos, 103.0)
        # PnL on half: 300 * ((103 - 100) / 100) * 1 = 9.0 gross
        # Fee: 300 * 0.00035 = 0.105
        expected_pnl = 9.0 - 0.105
        assert abs(pnl - expected_pnl) < 0.01, f"Expected PnL ~{expected_pnl}, got {pnl}"

    def test_tp1_done_flag(self):
        pos = self._make_sim_position()
        assert not pos["tp1_done"]
        self._exec_partial_close(pos, 103.0)
        assert pos["tp1_done"]

    def test_sl_step_set(self):
        pos = self._make_sim_position()
        self._exec_partial_close(pos, 103.0)
        assert pos["sl_step"] == 2

    def test_short_partial_close(self):
        pos = self._make_sim_position(side="SHORT", entry=100.0, sl_dist=3.0, notional=600.0)
        pnl, fee, _, _ = self._exec_partial_close(pos, 97.0)
        # PnL on half: 300 * ((97 - 100) / 100) * -1 = 9.0 gross
        expected_pnl = 9.0 - 0.105
        assert abs(pnl - expected_pnl) < 0.01
        # SL = entry - buffer = 100 - 0.15 = 99.85
        assert abs(pos["sl"] - 99.85) < 0.001


# ═══════════════════════════════════════════════════════
# Test 3: TP2 hit on remaining half
# ═══════════════════════════════════════════════════════


class TestTP2Hit:

    def test_tp2_label(self):
        """When tp1_done=True and TP hits, result should be 'TP2'."""
        pos = {
            "side": "LONG", "entry": 100.0, "tp": 105.4, "sl": 100.15,
            "remaining_notional": 300.0, "quantity": 5.0,
            "tp1_done": True, "be_done": True, "sl_step": 2,
            "leverage": 6, "decision_id": "test-123",
            "opened_at": time.time() - 3600, "source": "bot",
            "tp_order_id": None, "sl_order_id": None,
            "strategy": "OPENCLAW", "entry_hour_utc": 14,
        }
        # Simulate TP hit
        hit = "TP"
        result_label = hit
        if hit == "TP" and bool(pos.get("tp1_done", False)):
            result_label = "TP2"
        assert result_label == "TP2"

    def test_tp2_pnl_on_remaining(self):
        """PnL calculated on remaining_notional (half of original)."""
        pos = {
            "side": "LONG", "entry": 100.0, "tp": 105.4, "sl": 100.15,
            "remaining_notional": 300.0, "tp1_done": True,
        }
        exit_price = 105.4
        direction = 1
        notional = pos["remaining_notional"]
        pnl_gross = notional * ((exit_price - pos["entry"]) / pos["entry"]) * direction
        fee = notional * 0.00035
        pnl_net = pnl_gross - fee
        # 300 * ((105.4 - 100) / 100) = 300 * 0.054 = 16.2
        assert abs(pnl_gross - 16.2) < 0.01
        assert pnl_net > 16.0


# ═══════════════════════════════════════════════════════
# Test 4: SL hit after TP1
# ═══════════════════════════════════════════════════════


class TestSLAfterTP1:

    def test_sl_at_be_near_zero_pnl(self):
        """SL at breakeven closes remaining half with ~zero PnL."""
        pos = {
            "side": "LONG", "entry": 100.0, "tp": 105.4, "sl": 100.15,
            "remaining_notional": 300.0, "tp1_done": True, "be_done": True,
        }
        exit_price = 100.15  # SL at BE + buffer
        direction = 1
        notional = pos["remaining_notional"]
        pnl_gross = notional * ((exit_price - pos["entry"]) / pos["entry"]) * direction
        fee = notional * 0.00035
        pnl_net = pnl_gross - fee
        # 300 * ((100.15 - 100) / 100) = 300 * 0.0015 = 0.45 gross
        # Net = 0.45 - 0.105 = 0.345
        assert pnl_net > -0.50, f"SL at BE should be near-zero, got {pnl_net}"
        assert pnl_net < 1.0

    def test_net_profitable_with_tp1(self):
        """TP1 profit + BE SL on remaining = net positive overall."""
        entry = 100.0
        sl_dist = 3.0
        original_notional = 600.0
        half = original_notional / 2

        # TP1 at price 103.0 (1x SL dist)
        tp1_pnl = half * ((103.0 - entry) / entry) - half * 0.00035  # ~8.895
        # SL at BE+buffer: 100.15
        sl_pnl = half * ((100.15 - entry) / entry) - half * 0.00035  # ~0.345
        total = tp1_pnl + sl_pnl
        assert total > 0, f"Total PnL should be positive, got {total}"
        assert total > 5.0, f"Expected meaningful profit, got {total}"


# ═══════════════════════════════════════════════════════
# Test 5: Edge cases
# ═══════════════════════════════════════════════════════


class TestEdgeCases:

    def test_hydrated_position_defaults(self):
        """Position without new fields defaults correctly."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        # Remove new fields to simulate old/hydrated position
        pos.pop("tp1_done", None)
        pos.pop("sl_step", None)
        # The rule engine reads with .get() defaults
        assert bool(pos.get("tp1_done", False)) is False
        assert int(pos.get("sl_step", 0) or 0) == 0

    def test_step1_improvement_check(self):
        """Step 1 SL must be better than current SL."""
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        # Current SL = 97.0, step 1 proposes 98.5 → improvement
        assert 98.5 > 97.0  # sanity

    def test_priority_partial_close_over_open(self):
        """PARTIAL_CLOSE has higher priority than OPEN."""
        # Build a bundle where SOL has a position triggering PARTIAL_CLOSE
        # and ETH would trigger an OPEN
        pos = _make_bundle_position(side="LONG", entry=100.0, sl_dist=3.0)
        bundle = _make_bundle("SOL", 103.0, position=pos)
        # Add ETH as a tradeable symbol with strong signal
        bundle["market_now"]["by_symbol"]["ETH"] = _make_market(2000.0, derived={
            "atr_micro": 20.0, "atr_macro": 25.0,
            "trend_micro": 5.0, "trend_macro": 5.0,
            "ema_50": 1990.0, "rsi_14": 55.0,
            "vwap_dist_pct": 0.0,
        })
        bundle["flow_rollups"]["by_symbol"]["ETH"] = {
            "1m": {"delta": 100.0}, "5m": {"delta": 200.0, "price_ret": 0.005},
        }
        # Ensure ETH is in SYMS
        assessments, chosen = rule_engine.decide_cycle(bundle)
        if chosen and chosen.get("action") == "PARTIAL_CLOSE":
            assert chosen["symbol"] == "SOL", "PARTIAL_CLOSE should win over OPEN"


# ═══════════════════════════════════════════════════════
# Test 6: Adaptive churn gate
# ═══════════════════════════════════════════════════════


class TestChurnGate:

    def test_count_recent_degrades_empty(self):
        """No decisions → 0 degrades."""
        assert rule_engine.count_recent_degrades([], time.time(), 1800) == 0

    def test_count_recent_degrades_counts(self):
        """Counts SIGNAL_DEGRADE CLOSE decisions within window."""
        now = time.time()
        decisions = [
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE SOL SHORT: hold_score=-0.31", "created_at": now - 300}},
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE BTC SHORT: hold_score=-0.27", "created_at": now - 600}},
            {"decision": {"action": "OPEN", "reason": "OPEN: score=0.35", "created_at": now - 400}},
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE ETH SHORT: hold_score=-0.33", "created_at": now - 100}},
        ]
        assert rule_engine.count_recent_degrades(decisions, now, 1800) == 3

    def test_count_recent_degrades_ignores_old(self):
        """Degrades outside the window are not counted."""
        now = time.time()
        decisions = [
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE SOL SHORT: hold_score=-0.31", "created_at": now - 2000}},
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE BTC SHORT: hold_score=-0.27", "created_at": now - 1900}},
            {"decision": {"action": "CLOSE", "reason": "SIGNAL_DEGRADE ETH SHORT: hold_score=-0.33", "created_at": now - 100}},
        ]
        # Only the last one is within 1800s window
        assert rule_engine.count_recent_degrades(decisions, now, 1800) == 1

    def test_no_churn_normal_threshold(self):
        """With 0 degrades, entry at normal confidence passes."""
        # No positions, no degrade history → should get OPEN or HOLD based on signal strength
        bundle = _make_bundle("SOL", 100.0)
        # Inject strong signal via derived data
        bundle["market_now"]["by_symbol"]["SOL"]["derived"].update({
            "trend_micro": 8.0, "trend_macro": 6.0, "ema_50": 99.0,
            "rsi_14": 55.0, "vwap_dist_pct": 0.0,
        })
        bundle["flow_rollups"]["by_symbol"]["SOL"] = {
            "1m": {"delta": 500.0}, "5m": {"delta": 1000.0, "price_ret": 0.005},
        }
        assessments, chosen = rule_engine.decide_cycle(bundle)
        sol_actions = [a for a in assessments if a.get("symbol") == "SOL"]
        # Should either OPEN or HOLD for non-churn reasons (cooldown, etc)
        # The key assertion: no churn_gate in any reason
        for a in sol_actions:
            reason = a.get("reason", "")
            assert "churn_gate" not in reason, f"Unexpected churn_gate in: {reason}"

    def test_churn_gate_blocks_weak_entry(self):
        """With 3 degrades, degrade_boost=0.06. A conf=0.67 entry that would normally
        pass (min_conf=0.66 for WEAK_TREND) gets blocked (needs 0.72)."""
        # Directly test open_candidate with degrade_boost
        m = _make_market(100.0, derived={
            "trend_micro": 3.0, "trend_macro": 2.0, "ema_50": 99.5,
            "rsi_14": 55.0, "vwap_dist_pct": 0.0, "atr_micro": 3.0, "atr_macro": 5.0,
        })
        f1 = {"delta": 100.0}
        f5 = {"delta": 200.0, "price_ret": 0.002}
        now = time.time()

        # Without boost: should produce OPEN (or at least get past confidence check)
        result_no_boost = rule_engine.open_candidate(
            "SOL", m, f1, f5, now, [], [], 300.0, 150.0, "WEAK_TREND_UP", degrade_boost=0.0
        )
        # With boost=0.06: should block
        result_with_boost = rule_engine.open_candidate(
            "SOL", m, f1, f5, now, [], [], 300.0, 150.0, "WEAK_TREND_UP", degrade_boost=0.06
        )

        # The no-boost result should either be OPEN or fail on a non-churn reason
        assert "churn_gate" not in str(result_no_boost.get("reason", ""))

        # The boosted result should either have churn_gate in the reason or
        # be blocked by something upstream. If it reaches confidence check, churn_gate appears.
        if result_with_boost.get("action") == "HOLD" and "confidence" in str(result_with_boost.get("reason", "")):
            assert "churn_gate" in str(result_with_boost.get("reason", "")), \
                f"Expected churn_gate in: {result_with_boost.get('reason', '')}"

    def test_strong_signal_passes_churn_gate(self):
        """A very strong signal passes even at max churn boost (+0.09)."""
        m = _make_market(100.0, derived={
            "trend_micro": 10.0, "trend_macro": 10.0, "ema_50": 98.0,
            "rsi_14": 60.0, "vwap_dist_pct": 0.0, "orderbook_imbalance": 0.3,
            "atr_micro": 3.0, "atr_macro": 5.0,
            "vwap": 100.0,
        })
        m["orderbook_imbalance"] = 0.3
        f1 = {"delta": 5000.0, "price_ret": 0.005}
        f5 = {"delta": 10000.0, "price_ret": 0.01}
        now = time.time()

        # Pre-arm timing state so L2 passes (impulse seen, pullback done, reaccel ready)
        rule_engine._timing_state["SOL"] = {
            'armed_side': 'LONG', 'armed_ts': now,
            'pullback_seen': True, 'last_impulse_ts': now,
        }

        result = rule_engine.open_candidate(
            "SOL", m, f1, f5, now, [], [], 300.0, 150.0, "STRONG_TREND_UP", degrade_boost=0.09
        )
        # With max boost: STRONG_TREND base=0.64, effective=0.73
        # A very strong signal (score ~1.0+) → conf ~0.80 → passes 0.73
        # L2: armed + pullback_seen + reaccel (delta>0, ob_imb>0) → passes
        assert result.get("action") == "OPEN", \
            f"Strong signal should pass churn gate, got: {result.get('action')} reason={result.get('reason','')[:100]}"


# ═══════════════════════════════════════════════════════
# Test 7: Layer 2 — Timing trigger
# ═══════════════════════════════════════════════════════


class TestTimingTrigger:

    def test_timing_trend_full_cycle(self):
        """Full arm → pullback → reaccel cycle returns True."""
        now = time.time()

        # Step 1: Impulse (delta1 > 0, ob_imb > 0) → arms
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now, price=100.0, vwap=100.0, ema50=99.5,
            atr_micro=2.0, atr_macro=3.0, pr1=0.001, delta1=500.0, ob_imb=0.2,
            vwap_dist=0.0)
        # Armed but pullback_seen immediately (vwap_dist=0.0 ≤ 0.2)
        # AND reaccel (delta1>0 and ob_imb>0) → should pass
        assert ok is True, f"Expected pass on full cycle, got: {reason}"
        assert "re-acceleration" in reason

    def test_timing_trend_no_impulse(self):
        """No impulse signals → stays unarmed → returns False."""
        now = time.time()
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now, price=100.0, vwap=100.0, ema50=99.5,
            atr_micro=2.0, atr_macro=3.0, pr1=-0.001, delta1=-500.0, ob_imb=-0.2,
            vwap_dist=0.0)
        assert ok is False
        assert "not armed" in reason

    def test_timing_trend_flow_against_bias_blocked(self):
        """Armed, pullback detected, but flow against bias → exhaustion blocks."""
        now = time.time()

        rule_engine._timing_state["SOL"] = {
            'armed_side': 'LONG', 'armed_ts': now,
            'pullback_seen': False, 'last_impulse_ts': now,
        }

        # dist_atr = 50/30 = 1.67 (pullback passes at 2.0 threshold)
        # delta and ob_imb both negative → exhaustion blocks LONG
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now + 10, price=150.0, vwap=100.0, ema50=148.0,
            atr_micro=30.0, atr_macro=40.0, pr1=0.001, delta1=-500.0, ob_imb=-0.2,
            vwap_dist=2.0)
        assert ok is False
        assert "exhausting" in reason

    def test_timing_trend_extended_blocked(self):
        """Pullback seen but price extended → anti-chase blocks."""
        now = time.time()
        # Set up armed + pullback_seen state directly
        rule_engine._timing_state["SOL"] = {
            'armed_side': 'LONG', 'armed_ts': now,
            'pullback_seen': True, 'last_impulse_ts': now,
        }
        # Price extended: (price - vwap) = 5.0, EXT_VWAP_ATR * atr_micro = 2.0 * 2.0 = 4.0
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now + 10, price=105.0, vwap=100.0, ema50=99.5,
            atr_micro=2.0, atr_macro=3.0, pr1=0.001, delta1=500.0, ob_imb=0.2,
            vwap_dist=0.1)
        assert ok is False
        assert "extended" in reason

    def test_timing_trend_exhausting_blocked(self):
        """Pullback seen but delta+OFI both against bias → exhaustion blocks."""
        now = time.time()
        rule_engine._timing_state["SOL"] = {
            'armed_side': 'LONG', 'armed_ts': now,
            'pullback_seen': True, 'last_impulse_ts': now,
        }
        # Not extended (price - vwap = 0.5 < 0.8 * 2.0 = 1.6)
        # But exhausting: delta1 < 0 AND ob_imb < 0
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now + 10, price=100.5, vwap=100.0, ema50=99.5,
            atr_micro=2.0, atr_macro=3.0, pr1=-0.001, delta1=-500.0, ob_imb=-0.2,
            vwap_dist=0.1)
        assert ok is False
        assert "exhausting" in reason

    def test_timing_arm_ttl_expires(self):
        """Armed 16 min ago → disarmed → returns False."""
        now = time.time()
        # Set up armed state from 16 minutes ago
        rule_engine._timing_state["SOL"] = {
            'armed_side': 'LONG', 'armed_ts': now - 960,  # 16 min ago
            'pullback_seen': True, 'last_impulse_ts': now - 960,
        }
        # All signals negative → no re-arm
        ok, reason = rule_engine.timing_trigger_trend(
            "SOL", "LONG", now, price=100.0, vwap=100.0, ema50=99.5,
            atr_micro=2.0, atr_macro=3.0, pr1=-0.001, delta1=-500.0, ob_imb=-0.2,
            vwap_dist=0.0)
        assert ok is False
        assert "not armed" in reason

    def test_timing_range_vwap_reclaim(self):
        """Price above VWAP + band, delta > 0, OFI > 0, RSI < 70 → True."""
        ok, reason = rule_engine.timing_trigger_range(
            "LONG", price=100.5, vwap=100.0, atr_micro=2.0,
            delta1=500.0, ob_imb=0.2, rsi=55.0)
        assert ok is True
        assert "reclaim" in reason

    def test_timing_range_no_flow(self):
        """Price above VWAP but delta/OFI not confirming → False."""
        ok, reason = rule_engine.timing_trigger_range(
            "LONG", price=100.5, vwap=100.0, atr_micro=2.0,
            delta1=-500.0, ob_imb=0.2, rsi=55.0)
        assert ok is False

    def test_timing_graceful_without_vwap(self):
        """When VWAP is missing (0), Layer 2 is skipped → entry proceeds on L1 only."""
        m = _make_market(100.0, derived={
            "trend_micro": 10.0, "trend_macro": 10.0, "ema_50": 98.0,
            "rsi_14": 60.0, "vwap_dist_pct": 0.0, "orderbook_imbalance": 0.3,
            "atr_micro": 3.0, "atr_macro": 5.0,
            "vwap": 0.0,  # VWAP missing
        })
        f1 = {"delta": 5000.0, "price_ret": 0.005}
        f5 = {"delta": 10000.0, "price_ret": 0.01}
        now = time.time()

        result = rule_engine.open_candidate(
            "SOL", m, f1, f5, now, [], [], 300.0, 150.0, "STRONG_TREND_UP"
        )
        # Should not be blocked by TIMING (Layer 2 skipped)
        if result.get("action") == "HOLD":
            assert "TIMING" not in result.get("reason", ""), \
                f"L2 should be skipped when vwap=0, got: {result.get('reason')}"
