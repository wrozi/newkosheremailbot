import logging
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

from data.polymarket_ws import PolymarketWS

logger = logging.getLogger(__name__)


@dataclass
class SimulatedOrder:
    order_id: str
    token_id: str
    side: str
    price: float
    size: float
    status: str = "open"
    created_at: float = field(default_factory=time.time)


class PaperExecutor:
    """Simulates buy-only trading operations for test mode."""

    def __init__(self, polymarket_ws: Optional[PolymarketWS] = None):
        self._orders: dict[str, SimulatedOrder] = {}
        self._fill_callbacks: list[Callable] = []
        self._polymarket_ws = polymarket_ws
        self._usdc_balance: float = 0

    def set_balance(self, balance: float):
        self._usdc_balance = balance

    def on_fill(self, callback: Callable):
        self._fill_callbacks.append(callback)

    async def place_limit_order(self, token_id: str, side: str, price: float, size: float, post_only: bool = False) -> Optional[str]:
        order_id = f"paper_{uuid.uuid4().hex[:12]}"
        order = SimulatedOrder(
            order_id=order_id, token_id=token_id,
            side=side, price=price, size=size,
        )
        self._orders[order_id] = order

        fill_prob = self._estimate_fill_probability(token_id, side, price)
        if random.random() < fill_prob:
            order.status = "filled"
            for cb in self._fill_callbacks:
                try:
                    cb(order_id, size, price)
                except Exception as e:
                    logger.error(f"Fill callback error: {e}")

        return order_id

    async def get_last_trade_price(self, token_id: str) -> Optional[float]:
        if not self._polymarket_ws:
            return 0.50
        book = self._polymarket_ws.get_orderbook(token_id)
        if book and book.mid_price:
            return book.mid_price
        return 0.50

    async def cancel_order(self, order_id: str) -> bool:
        order = self._orders.get(order_id)
        if order and order.status == "open":
            order.status = "cancelled"
            return True
        return False

    async def cancel_all(self) -> bool:
        for order in self._orders.values():
            if order.status == "open":
                order.status = "cancelled"
        return True

    async def get_order_status(self, order_id: str) -> Optional[dict]:
        order = self._orders.get(order_id)
        if order:
            return {"id": order.order_id, "status": order.status}
        return None

    def simulate_fills(self):
        """Check open orders against orderbook and simulate fills."""
        now = time.time()
        fills = []
        for order in list(self._orders.values()):
            if order.status != "open":
                continue
            fill_prob = self._estimate_fill_probability(order.token_id, order.side, order.price)
            age = now - order.created_at
            time_bonus = min(0.5, age / 10)
            if random.random() < fill_prob + time_bonus:
                order.status = "filled"
                fills.append((order.order_id, order.size, order.price))
        for order_id, size, price in fills:
            for cb in self._fill_callbacks:
                try:
                    cb(order_id, size, price)
                except Exception as e:
                    logger.error(f"Fill callback error: {e}")

    def _estimate_fill_probability(self, token_id: str, side: str, price: float) -> float:
        """Buy order fill probability based on orderbook."""
        if not self._polymarket_ws:
            return 0.35
        book = self._polymarket_ws.get_orderbook(token_id)
        if not book:
            return 0.25
        if book.best_ask is None:
            return 0.1
        if price >= book.best_ask:
            return 0.95
        elif price >= book.best_ask - 0.01:
            return 0.70
        elif price >= book.best_ask - 0.03:
            return 0.40
        return 0.08
