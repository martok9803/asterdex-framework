import time

from bot.models import Signal, PositionPlan, MarketSnapshot


class RiskEngine:
    def __init__(self, equity_usd: float, daily_loss_limit_pct: float, max_notional_per_trade_pct: float,
                 loss_pause_pct: float = 10.0, loss_pause_seconds: float = 14400.0):
        self.start_equity = max(0.0, equity_usd)
        self.current_equity = max(0.0, equity_usd)
        self.daily_loss_limit_pct = daily_loss_limit_pct
        self.max_notional_per_trade_pct = max_notional_per_trade_pct
        self._initialized = self.start_equity > 0
        self.realized_pnl_usd = 0.0
        self.realized_trades = 0
        self.loss_pause_pct = loss_pause_pct
        self.loss_pause_seconds = loss_pause_seconds
        self._paused_until: float = 0.0

    @property
    def daily_pnl_pct(self) -> float:
        # Keep baseline safe; if we don't have a valid starting equity yet, report flat 0.00%.
        if self.start_equity <= 0:
            return 0.0
        return (self.realized_pnl_usd / self.start_equity) * 100

    @property
    def is_paused(self) -> bool:
        return time.time() < self._paused_until

    @property
    def pause_remaining_sec(self) -> float:
        return max(0.0, self._paused_until - time.time())

    def check_loss_pause(self) -> bool:
        """Check if loss pause should activate. Returns True if pause was just triggered (newly)."""
        if self.realized_trades == 0 or self.loss_pause_pct <= 0:
            return False
        if self.daily_pnl_pct <= -self.loss_pause_pct and not self.is_paused:
            self._paused_until = time.time() + self.loss_pause_seconds
            return True
        return False

    def can_trade(self) -> bool:
        # Loss limit should never trigger before any realized simulated trade result exists.
        if self.realized_trades == 0:
            return True
        if self.is_paused:
            return False
        return self.daily_pnl_pct > -self.daily_loss_limit_pct

    def position_notional(self) -> float:
        return self.current_equity * (self.max_notional_per_trade_pct / 100.0)

    def build_plan(self, snap: MarketSnapshot, signal: Signal, leverage: int) -> PositionPlan:
        entry = snap.price
        # Conservative RR ~ 1:1.5 with hard stop mandatory
        stop_pct = 0.8 / leverage
        tp_pct = stop_pct * 1.5

        if signal.side == "LONG":
            stop_loss = entry * (1 - stop_pct / 100)
            take_profit = entry * (1 + tp_pct / 100)
        else:
            stop_loss = entry * (1 + stop_pct / 100)
            take_profit = entry * (1 - tp_pct / 100)

        return PositionPlan(
            symbol=snap.symbol,
            side=signal.side,
            entry=entry,
            take_profit=take_profit,
            stop_loss=stop_loss,
            leverage=leverage,
            size_notional_usd=self.position_notional(),
        )

    def mark_equity(self, equity: float):
        if equity <= 0:
            return
        if not self._initialized:
            self.start_equity = equity
            self._initialized = True
        self.current_equity = equity

    def record_realized_pnl(self, pnl_usd: float):
        self.realized_pnl_usd += pnl_usd
        self.realized_trades += 1
        self.current_equity = max(0.0, self.current_equity + pnl_usd)
