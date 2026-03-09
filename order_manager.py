import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Optional, Protocol

from config import Config

logger = logging.getLogger(__name__)


@dataclass
class Order:
    order_id: str
    token_id: str
    side: str  # "buy"
    price: float
    size: float
    created_at: float = field(default_factory=time.time)
    filled: float = 0
    status: str = "open"


class OrderExecutor(Protocol):
    async def place_limit_order(self, token_id: str, side: str, price: float, size: float, post_only: bool = False) -> Optional[str]: ...
    async def cancel_order(self, order_id: str) -> bool: ...
    async def get_order_status(self, order_id: str) -> Optional[dict]: ...
    async def get_last_trade_price(self, token_id: str) -> Optional[float]: ...


class OrderManager:
    """Places, tracks, and cancels buy orders."""

    def __init__(self, executor: OrderExecutor):
        self.executor = executor
        self._active_orders: dict[str, Order] = {}
        self._fill_log: list[dict] = []
        self._total_bought: float = 0
        self._total_bought_cost: float = 0

    @property
    def active_orders(self) -> list[Order]:
        return [o for o in self._active_orders.values() if o.status == "open"]

    @property
    def active_buy_orders(self) -> list[Order]:
        return [o for o in self._active_orders.values() if o.status == "open" and o.side == "buy"]

    @property
    def total_bought(self) -> float:
        return self._total_bought

    @property
    def total_bought_cost(self) -> float:
        return self._total_bought_cost

    def reset(self):
        self._active_orders.clear()
        self._fill_log.clear()
        self._total_bought = 0
        self._total_bought_cost = 0

    def _check_inline_fill(self, order_id: str, order: Order):
        """Check if paper executor already filled this order inline."""
        if not hasattr(self.executor, '_orders'):
            return
        porder = self.executor._orders.get(order_id)
        if porder and porder.status == "filled" and order.filled == 0:
            for cb in getattr(self.executor, '_fill_callbacks', []):
                try:
                    cb(order_id, order.size, order.price)
                except Exception:
                    pass

    async def place_buy(self, token_id: str, price: float, size: float) -> Optional[Order]:
        size = max(Config.ORDER_SIZE_MIN, min(Config.ORDER_SIZE_MAX, round(size, 2)))
        price = round(price, 2)
        if price <= 0 or price >= 1:
            return None
        order_id = await self.executor.place_limit_order(token_id, "buy", price, size)
        if order_id:
            order = Order(order_id=order_id, token_id=token_id, side="buy", price=price, size=size)
            self._active_orders[order_id] = order
            self._check_inline_fill(order_id, order)
            return order
        return None

    async def cancel_all(self):
        orders = self.active_orders
        if not orders:
            return
        if hasattr(self.executor, 'cancel_all'):
            try:
                await self.executor.cancel_all()
                for o in orders:
                    o.status = "cancelled"
                return
            except Exception:
                pass
        await asyncio.gather(*[self._cancel_order(o) for o in orders], return_exceptions=True)

    async def _cancel_order(self, order: Order):
        try:
            success = await self.executor.cancel_order(order.order_id)
            if success:
                order.status = "cancelled"
            else:
                logger.info(f"Order {order.order_id[:16]} not cancelled, keeping open for fill detection")
        except Exception as e:
            logger.error(f"Cancel error for {order.order_id}: {e}")

    def record_fill(self, order_id: str, filled_size: float, filled_price: float):
        order = self._active_orders.get(order_id)
        if not order:
            return
        order.filled += filled_size
        order.status = "filled" if order.filled >= order.size else "partial"

        self._fill_log.append({
            "order_id": order_id, "side": order.side,
            "price": filled_price, "size": filled_size,
            "proceeds": filled_price * filled_size, "timestamp": time.time(),
        })

        self._total_bought += filled_size
        self._total_bought_cost += filled_price * filled_size
