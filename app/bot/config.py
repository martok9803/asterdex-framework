from pydantic import BaseModel
from dotenv import load_dotenv
import os


class Config(BaseModel):
    base_url: str
    ws_url: str
    api_key: str
    api_secret: str
    api_passphrase: str = ""
    equity_usd: float
    daily_loss_limit_pct: float
    telegram_token: str
    telegram_chat_id: str
    asterdex_env: str = "testnet"
    dry_run: bool = True
    log_level: str = "INFO"
    poll_seconds: int = 10
    run_hours: int = 12
    signal_long_threshold: float = 1.5
    signal_short_threshold: float = -1.5

    symbols: tuple[str, ...] = ("SOL", "ETH", "XRP", "BTC", "BNB", "HYPE")
    max_notional_per_trade_pct: float = 7.5
    loss_pause_pct: float = 10.0
    loss_pause_hours: float = 4.0
    default_leverage: dict[str, int] = {
        "SOL": 3,
        "ETH": 3,
        "XRP": 2,
        "BTC": 3,
        "BNB": 3,
            }


def load_config() -> Config:
    load_dotenv()
    return Config(
        base_url=os.getenv("ASTERDEX_BASE_URL", ""),
        ws_url=os.getenv("ASTERDEX_WS_URL", ""),
        api_key=os.getenv("ASTERDEX_API_KEY", ""),
        api_secret=os.getenv("ASTERDEX_API_SECRET", ""),
        api_passphrase=os.getenv("ASTERDEX_API_PASSPHRASE", ""),
        equity_usd=float(os.getenv("ASTERDEX_ACCOUNT_EQUITY_USD", "0")),
        daily_loss_limit_pct=float(os.getenv("DAILY_LOSS_LIMIT_PCT", "30")),
        telegram_token=os.getenv("TELEGRAM_BOT_TOKEN", ""),
        telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", ""),
        asterdex_env=os.getenv("ASTERDEX_ENV", "testnet"),
        dry_run=os.getenv("DRY_RUN", "true").lower() in ("1", "true", "yes", "on"),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        poll_seconds=int(os.getenv("POLL_SECONDS", "10")),
        run_hours=int(os.getenv("RUN_HOURS", "12")),
        signal_long_threshold=float(os.getenv("SIGNAL_LONG_THRESHOLD", "1.5")),
        signal_short_threshold=float(os.getenv("SIGNAL_SHORT_THRESHOLD", "-1.5")),
        loss_pause_pct=float(os.getenv("LOSS_PAUSE_PCT", "10")),
        loss_pause_hours=float(os.getenv("LOSS_PAUSE_HOURS", "4")),
    )
