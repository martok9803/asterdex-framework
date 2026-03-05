from pydantic import BaseModel


class MarketSnapshot(BaseModel):
    symbol: str
    price: float
    funding_rate: float
    open_interest_change_pct: float
    long_short_ratio: float
    buy_volume: float
    sell_volume: float
    large_bid_ask_imbalance: float
    liquidation_cluster_distance_pct: float
    volume_spike_zscore: float


class Signal(BaseModel):
    symbol: str
    side: str  # LONG / SHORT
    confidence: float
    reason: str


class PositionPlan(BaseModel):
    symbol: str
    side: str
    entry: float
    take_profit: float
    stop_loss: float
    leverage: int
    size_notional_usd: float
