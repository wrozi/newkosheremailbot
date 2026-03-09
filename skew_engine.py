import math
import logging

from config import Config

logger = logging.getLogger(__name__)


class SkewEngine:
    """Computes directional signal from Binance price vs strike price.

    SNIPER MODE: Higher thresholds, wait for confirmed strong signals.
    Trades less often but wins way more when it does trade.
    """

    def __init__(self):
        self.k = Config.SKEW_SENSITIVITY
        self._tanh = math.tanh

    def compute_signal(self, binance_price: float, strike_price: float) -> float:
        """Raw signal: fractional distance from strike."""
        if strike_price <= 0:
            return 0.0
        return (binance_price - strike_price) / strike_price

    def compute_skew(self, binance_price: float, strike_price: float) -> float:
        """Skew factor in [-1, +1]. Positive = Up favored, Negative = Down favored."""
        if strike_price <= 0:
            return 0.0
        return self._tanh(self.k * (binance_price - strike_price) / strike_price)

    def get_winning_side(self, skew: float) -> str | None:
        """Returns 'Up' or 'Down' indicating which side is winning, or None if unclear."""
        if abs(skew) < Config.SIGNAL_CONFIDENCE_THRESHOLD:
            return None
        return "Up" if skew > 0 else "Down"

    def get_aggressiveness(self, skew: float, time_elapsed_pct: float) -> float:
        """How aggressively to buy winning side. Returns 0-1.

        SNIPER MODE:
        - Wait for signal to develop (1% elapsed = ~3s)
        - Only go all-in on truly strong signals (>0.35 skew)
        - Moderate ramp — full aggression by 5% elapsed (15s)
        - Min aggressiveness 0.40 — when we DO trade, deploy meaningfully
        """
        abs_skew = abs(skew)

        if abs_skew < Config.SIGNAL_CONFIDENCE_THRESHOLD:
            return 0.0

        # Let signal develop — start at 1% elapsed (~3s into window)
        if time_elapsed_pct < 0.01:
            return 0.0

        # Strong signal override — only on truly strong signals
        if abs_skew >= 0.35:
            return 1.0

        # Ramp to full aggressiveness by 5% elapsed (15s)
        ramp_end = 0.05
        time_factor = min(1.0, time_elapsed_pct / ramp_end)

        # Signal strength — saturate at 0.15 skew (balanced sensitivity)
        signal_factor = min(1.0, abs_skew / 0.15)

        raw = signal_factor * time_factor
        return max(0.40, raw) if raw > 0 else 0.0

    def compute_buy_price(self, winning_side_ask: float, aggressiveness: float) -> float:
        """Compute limit buy price for winning side shares.

        SNIPER MODE: Moderate premium (3%) — don't overpay.
        Lower buy price = bigger profit margin when token resolves at $1.
        We're selective so each trade matters more.
        """
        premium = aggressiveness * 0.03
        price = winning_side_ask * (1 + premium)
        return min(Config.MAX_BUY_PRICE, max(0.45, round(price, 2)))
