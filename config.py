import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    # Wallet
    PRIVATE_KEY: str = os.getenv("POLYMARKET_PRIVATE_KEY", "")
    API_KEY: str = os.getenv("POLYMARKET_API_KEY", "")
    API_SECRET: str = os.getenv("POLYMARKET_API_SECRET", "")
    API_PASSPHRASE: str = os.getenv("POLYMARKET_API_PASSPHRASE", "")

    # Mode
    TEST_MODE: bool = os.getenv("TEST_MODE", "true").lower() == "true"

    # Budget
    BANKROLL: float = float(os.getenv("BANKROLL", "200"))
    BUY_BUDGET: float = float(os.getenv("BUY_BUDGET", "80"))

    # Orders — bigger max = more capital per order = faster deployment
    ORDER_SIZE_MIN: int = int(os.getenv("ORDER_SIZE_MIN", "5"))
    ORDER_SIZE_MAX: int = int(os.getenv("ORDER_SIZE_MAX", "60"))

    # Skew / Signal
    SKEW_SENSITIVITY: float = float(os.getenv("SKEW_SENSITIVITY", "500"))
    SIGNAL_CONFIDENCE_THRESHOLD: float = float(os.getenv("SIGNAL_CONFIDENCE_THRESHOLD", "0.02"))

    # Buy-winners: max price to buy — above this there's no edge
    # Sweet spot: 50-70c → profit per token = (1 - buy_price) on win
    MAX_BUY_PRICE: float = float(os.getenv("MAX_BUY_PRICE_TO_BUY", "0.72"))

    # Risk
    MAX_DAILY_LOSS_PCT: float = float(os.getenv("MAX_DAILY_LOSS_PCT", "20"))
    MAX_CONSECUTIVE_LOSSES: int = int(os.getenv("MAX_CONSECUTIVE_LOSSES", "4"))

    # Markets
    TRADE_BTC: bool = os.getenv("TRADE_BTC", "true").lower() == "true"
    TRADE_ETH: bool = os.getenv("TRADE_ETH", "true").lower() == "true"
    TRADE_SOL: bool = os.getenv("TRADE_SOL", "true").lower() == "true"
    MARKET_TIMEFRAMES: list[int] = [int(x) for x in os.getenv("MARKET_TIMEFRAMES", "5").split(",")]

    # Polygon
    POLYGON_RPC_URL: str = os.getenv("POLYGON_RPC_URL", "https://polygon-bor-rpc.publicnode.com")

    # Binance symbols
    BINANCE_SYMBOLS: dict[str, str] = {
        "BTC": "btcusdt",
        "ETH": "ethusdt",
        "SOL": "solusdt",
    }

    # Polymarket
    CLOB_BASE_URL: str = "https://clob.polymarket.com"
    GAMMA_BASE_URL: str = "https://gamma-api.polymarket.com"
    WS_URL: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

    @classmethod
    def enabled_assets(cls) -> list[str]:
        assets = []
        if cls.TRADE_BTC:
            assets.append("BTC")
        if cls.TRADE_ETH:
            assets.append("ETH")
        if cls.TRADE_SOL:
            assets.append("SOL")
        return assets

    @classmethod
    def validate(cls):
        if not cls.TEST_MODE and not cls.PRIVATE_KEY:
            raise ValueError("POLYMARKET_PRIVATE_KEY required for live mode")
        if cls.BUY_BUDGET > cls.BANKROLL:
            raise ValueError("BUY_BUDGET cannot exceed BANKROLL")
        if cls.BUY_BUDGET <= 0:
            raise ValueError("BUY_BUDGET must be positive")
