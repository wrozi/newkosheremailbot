"""Buy-Winners Market Maker — max-profit, speed-optimized.

Strategy:
1. Binance leads Polymarket by 5-15s on BTC price
2. BUY winning-side tokens while still cheap (50-70c)
3. Wait for 5-minute window to expire
4. Winners redeem for $1 each → profit = (1 - avg_buy_price) per token

Profit levers (all maxed):
- SPEED: 0.3s cooldown, concurrent orders, instant repricing
- FILL RATE: DCA ladder (3 price tiers), aggressive repricing
- COVERAGE: Enter windows with 25%+ remaining, buy until 88% elapsed
- CAPITAL: Conviction-scaled sizing, full budget on strong signals
- SIGNAL: Momentum confirmation, strong skew = instant all-in
- PROTECTION: Smart reversal handling with loss accounting
"""
import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Optional

from config import Config
from core.inventory import Inventory
from core.order_manager import OrderManager
from core.portfolio import Portfolio, WindowResult
from core.risk import RiskManager
from core.skew_engine import SkewEngine
from data.binance_ws import BinanceWS
from data.polymarket_api import MarketInfo, PolymarketAPI
from data.polymarket_ws import PolymarketWS

log = logging.getLogger(__name__)

# ── Tuning constants (SNIPER MODE — high win rate overnight) ──
# Philosophy: FAST execution but SELECTIVE entry.
# Only trade when signal is strong + confirmed. Skip noisy windows.
# Result: fewer trades, way more wins, bankroll grows steadily.
BUY_COOLDOWN = 0.20        # 200ms between buys — fast but not reckless
MAX_CONCURRENT_ORDERS = 3  # 3 concurrent — enough to fill during lag
BUY_CUTOFF_PCT = 0.80      # Stop buying at 80% — don't chase late
SKEW_START_PCT = 0.01      # Start at 1% elapsed (~3s in — let signal develop)
REPRICE_INTERVAL = 0.4     # Reprice every 400ms
SIGNAL_WAIT_SEC = 0.5      # 500ms signal wait — let Binance price settle
MIN_WINDOW_PCT = 0.35      # Only enter windows with 35%+ remaining (~105s)
STRONG_SKEW = 0.35         # Only all-in on truly strong signals
MOMENTUM_WINDOW = 3        # Confirm direction with 3 price checks


class MarketMaker:
    """Main loop: discover window → buy winners → redeem."""

    def __init__(
        self,
        binance_ws: BinanceWS,
        polymarket_ws: PolymarketWS,
        polymarket_api: PolymarketAPI,
        order_manager: OrderManager,
        portfolio: Portfolio,
        risk: RiskManager,
        skew_engine: SkewEngine,
        on_event=None,
    ):
        self.binance = binance_ws
        self.poly_ws = polymarket_ws
        self.poly_api = polymarket_api
        self.orders = order_manager
        self.portfolio = portfolio
        self.risk = risk
        self.skew = skew_engine
        self.on_event = on_event or (lambda *a, **kw: None)

        self._running = False
        self._current_market: Optional[MarketInfo] = None
        self._current_inventory: Optional[Inventory] = None
        self._phase = "idle"
        self._current_skew = 0.0
        self._fill_poll_task: Optional[asyncio.Task] = None
        self._buy_spent = 0.0
        self._pending_redeems: list[dict] = []

    # ── Public properties ─────────────────────────────────
    @property
    def current_market(self) -> Optional[MarketInfo]:
        return self._current_market

    @property
    def current_inventory(self) -> Optional[Inventory]:
        return self._current_inventory

    @property
    def phase(self) -> str:
        return self._phase

    # ── Fill callback ─────────────────────────────────────
    def _on_fill(self, order_id: str, filled_size: float, filled_price: float):
        self.orders.record_fill(order_id, filled_size, filled_price)
        order = self.orders._active_orders.get(order_id)
        if not order or not self._current_inventory or not self._current_market:
            return
        if order.token_id == self._current_market.up_token_id:
            side = "Up"
        elif order.token_id == self._current_market.down_token_id:
            side = "Down"
        else:
            return
        self._current_inventory.apply_buy(side, filled_size, filled_price)
        self.on_event("fill_buy", side=side, size=filled_size, price=filled_price,
                      up=self._current_inventory.up_shares,
                      down=self._current_inventory.down_shares)

    # ── Main loop ─────────────────────────────────────────
    async def run(self, asset: str, timeframe: int = 5):
        self._running = True
        log.info("MarketMaker started | asset=%s tf=%dm", asset, timeframe)
        self.on_event("start", asset=asset, timeframe=timeframe)

        while self._running:
            try:
                if not self.risk.check():
                    self.on_event("risk_halt", reason=self.risk.halt_reason)
                    await asyncio.sleep(60)
                    continue

                self._phase = "discovering"
                market = await self._discover_market(asset, timeframe)
                if not market:
                    await asyncio.sleep(0.3)
                    continue

                self._current_market = market
                self.on_event("new_window",
                    market=market.question,
                    strike=market.strike_price,
                    start=market.start_time.isoformat(),
                    end=market.end_time.isoformat(),
                    condition_id=market.condition_id,
                )

                await self.poly_ws.subscribe(market.up_token_id)
                await self.poly_ws.subscribe(market.down_token_id)

                await self._execute_window(market, asset, timeframe)

                await self.poly_ws.unsubscribe(market.up_token_id)
                await self.poly_ws.unsubscribe(market.down_token_id)

                await asyncio.sleep(0.5)

            except asyncio.CancelledError:
                break
            except Exception as e:
                log.error("MarketMaker error: %s", e, exc_info=True)
                self.on_event("error", error=str(e))
                await asyncio.sleep(3)

    async def stop(self):
        self._running = False
        if self._fill_poll_task:
            self._fill_poll_task.cancel()
            self._fill_poll_task = None
        await self.orders.cancel_all()

    # ── Market discovery (more aggressive entry) ──────────
    async def _discover_market(self, asset: str, timeframe: int) -> Optional[MarketInfo]:
        markets = await self.poly_api.discover_active_markets(asset, timeframe)
        if not markets:
            return None

        now = datetime.now(timezone.utc)
        for market in markets:
            remaining = (market.end_time - now).total_seconds()
            # Enter with 25% time remaining (was 50%) — still 75s in a 5min window
            if remaining > market.duration_seconds * MIN_WINDOW_PCT:
                return market

        if markets:
            next_end = markets[0].end_time
            wait_time = max(0, (next_end - now).total_seconds()) + 1.5
            if wait_time < 300:
                self.on_event("waiting", seconds=wait_time)
                await asyncio.sleep(wait_time)
                return await self._discover_market(asset, timeframe)
        return None

    # ── Fill polling (live mode) ──────────────────────────
    async def _poll_fills(self):
        """Poll CLOB API for order fills. Adaptive: 80ms active, 400ms idle."""
        while self._running:
            try:
                orders = self.orders.active_orders
                if orders:
                    tasks = [self.orders.executor.get_order_status(o.order_id) for o in orders]
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for order, status in zip(orders, results):
                        if isinstance(status, Exception) or not status:
                            continue
                        filled = float(status.get("size_matched", 0))
                        if filled > order.filled:
                            self._on_fill(order.order_id, filled - order.filled,
                                          float(status.get("price", order.price)))
                    await asyncio.sleep(0.08)  # 80ms — faster fill detection
                else:
                    await asyncio.sleep(0.40)
            except Exception as e:
                log.error("Fill poll error: %s", e)
                await asyncio.sleep(0.40)

    # ── Window execution ──────────────────────────────────
    async def _execute_window(self, market: MarketInfo, asset: str, timeframe: int):
        inv = Inventory()
        self._current_inventory = inv
        self._current_skew = 0.0
        self._buy_spent = 0.0
        self.orders.reset()

        is_paper = hasattr(self.orders.executor, 'simulate_fills')
        if not is_paper:
            self._fill_poll_task = asyncio.create_task(self._poll_fills())

        # Pre-compute — avoid attribute lookups in hot loop
        _get_price = self.binance.get_price
        _strike = market.strike_price
        _threshold = Config.SIGNAL_CONFIDENCE_THRESHOLD
        _max_buy = Config.MAX_BUY_PRICE
        _min_size = Config.ORDER_SIZE_MIN
        _up_token = market.up_token_id
        _down_token = market.down_token_id

        try:
            # ── Set strike from Binance ──
            if _strike == 0:
                for _ in range(10):
                    bp = _get_price(asset)
                    if bp:
                        market.strike_price = bp
                        _strike = bp
                        self.on_event("strike_set", strike=bp, asset=asset)
                        break
                    await asyncio.sleep(0.1)
                if _strike == 0:
                    self.on_event("error", error="No Binance price for strike")
                    return

            # ── Fast signal wait ──
            self._phase = "waiting_signal"
            t0 = time.time()
            has_signal = False
            while time.time() - t0 < SIGNAL_WAIT_SEC:
                bp = _get_price(asset)
                if bp:
                    skew = self.skew.compute_skew(bp, _strike)
                    self._current_skew = skew
                    if abs(skew) >= _threshold:
                        has_signal = True
                        self.on_event("signal", price=bp, strike=_strike,
                                      skew=skew, aggressiveness=0,
                                      winning_side="Up" if skew > 0 else "Down",
                                      remaining=market.time_remaining)
                        break
                await asyncio.sleep(0.03)  # 30ms poll — faster signal detection

            if not has_signal:
                bp = _get_price(asset)
                if bp and market.time_remaining > 60:
                    log.info("No signal yet, monitoring (remaining: %.0fs)", market.time_remaining)
                else:
                    self.on_event("skip_window", reason="No signal + insufficient time")
                    return

            # ── Momentum tracker ──
            price_history: list[float] = []

            # ── Monitoring loop ──
            self._phase = "monitoring"
            last_buy_time = 0.0
            winning_side = None
            last_log = 0.0
            last_event = 0.0
            budget = min(Config.BUY_BUDGET, self.portfolio.current_bankroll * 0.95)
            budget_done = False
            buy_count = 0

            while market.time_remaining > 0 and self._running:
                now = time.time()
                elapsed = min(1.0, max(0.0, (now - market._start_ts) / market._duration))
                remaining = max(0, market._end_ts - now)

                bp = _get_price(asset)
                if bp is None:
                    await asyncio.sleep(0.03)
                    continue

                # Track momentum (last N prices)
                price_history.append(bp)
                if len(price_history) > MOMENTUM_WINDOW:
                    price_history.pop(0)

                skew = self.skew.compute_skew(bp, _strike)
                self._current_skew = skew
                abs_skew = abs(skew)

                # Winning side (inline)
                new_side = None
                if abs_skew >= _threshold:
                    new_side = "Up" if skew > 0 else "Down"

                # Momentum confirmation: is price moving in our direction?
                momentum_ok = True
                if len(price_history) >= MOMENTUM_WINDOW:
                    if new_side == "Up":
                        momentum_ok = price_history[-1] >= price_history[0]
                    elif new_side == "Down":
                        momentum_ok = price_history[-1] <= price_history[0]

                # UI throttle: 2x/sec
                if now - last_event >= 0.5:
                    self.on_event("signal", price=bp, strike=_strike,
                                  skew=skew,
                                  aggressiveness=self.skew.get_aggressiveness(skew, elapsed),
                                  winning_side=new_side, remaining=remaining)
                    last_event = now

                # Log: 1x/5s
                if now - last_log >= 5:
                    log.info("MONITOR | price=%.2f strike=%.2f skew=%.4f side=%s "
                             "elapsed=%.0f%% up=%.1f down=%.1f spent=$%.2f/$%.2f "
                             "momentum=%s orders=%d",
                             bp, _strike, skew, new_side or "-",
                             elapsed * 100, inv.up_shares, inv.down_shares,
                             self._buy_spent, budget,
                             "OK" if momentum_ok else "AGAINST",
                             len(self.orders.active_buy_orders))
                    last_log = now

                # ── Reversal handling (smart) ──
                if new_side:
                    if winning_side and new_side != winning_side:
                        log.info("REVERSAL: %s -> %s (existing pos: up=%.1f down=%.1f)",
                                 winning_side, new_side, inv.up_shares, inv.down_shares)
                        self.on_event("reversal", old_side=winning_side, new_side=new_side)
                        await self.orders.cancel_all()

                        # If we already have significant position on the wrong side,
                        # reduce remaining budget to limit further exposure
                        wrong_shares = inv.up_shares if new_side == "Down" else inv.down_shares
                        if wrong_shares > 0:
                            budget = min(budget, self._buy_spent + (Config.BUY_BUDGET * 0.5))
                            log.info("REVERSAL: Capping budget to $%.2f (wrong-side shares: %.1f)",
                                     budget, wrong_shares)

                        budget_done = False
                    winning_side = new_side

                # ── Buy logic (aggressive, concurrent) ──
                active_buys = self.orders.active_buy_orders
                n_active = len(active_buys)

                if not budget_done and elapsed < BUY_CUTOFF_PCT:
                    can_buy = (
                        winning_side
                        and now - last_buy_time >= BUY_COOLDOWN
                        and elapsed >= SKEW_START_PCT
                        and n_active < MAX_CONCURRENT_ORDERS
                        and self._buy_spent < budget
                        and momentum_ok
                    )

                    if can_buy:
                        self._phase = "buying"
                        aggr = self.skew.get_aggressiveness(skew, elapsed)

                        # CONVICTION SCALING: Strong signals get immediate all-in
                        if abs_skew >= STRONG_SKEW and buy_count == 0:
                            aggr = 1.0
                            log.info("STRONG SIGNAL | skew=%.4f -> ALL-IN", skew)

                        if aggr > 0.01:
                            log.info("BUY #%d | side=%s aggr=%.3f skew=%.4f momentum=%s active=%d",
                                     buy_count + 1, winning_side, aggr, skew,
                                     "OK" if momentum_ok else "WEAK", n_active)
                            await self._place_buy(market, inv, winning_side, aggr,
                                                  skew, budget, _up_token, _down_token)
                            last_buy_time = now
                            buy_count += 1
                            if self._buy_spent >= budget:
                                budget_done = True
                        self._phase = "monitoring"

                    # Reprice stale orders (faster, adaptive bump)
                    elif active_buys and now - last_buy_time > REPRICE_INTERVAL:
                        oldest = min(active_buys, key=lambda o: o.created_at)
                        age = now - oldest.created_at
                        if age > REPRICE_INTERVAL:
                            bump = min(0.05, 0.01 + age * 0.01)
                            new_price = min(_max_buy, oldest.price + bump)
                            unfilled = sum(o.size - o.filled for o in active_buys
                                           if o.token_id == oldest.token_id)
                            if unfilled >= _min_size:
                                log.info("REPRICE | %.1fs old, %.2f -> %.2f (bump=%.2f)",
                                         age, oldest.price, new_price, bump)
                                await self.orders.cancel_all()
                                await self.orders.place_buy(
                                    oldest.token_id, new_price,
                                    min(unfilled, Config.ORDER_SIZE_MAX))
                                last_buy_time = now

                if is_paper:
                    self.orders.executor.simulate_fills()

                await asyncio.sleep(0.03)  # 30ms loop — fastest possible

            # ── End of window ──
            await self.orders.cancel_all()
            self._phase = "redeeming"
            await self._resolve_and_record(market, inv, asset, timeframe)

        finally:
            if self._fill_poll_task:
                self._fill_poll_task.cancel()
                self._fill_poll_task = None

    # ── Buy placement (DCA ladder) ────────────────────────
    async def _place_buy(
        self, market: MarketInfo, inv: Inventory,
        side: str, aggr: float, skew: float, budget: float,
        up_token: str, down_token: str,
    ):
        remaining_budget = budget - self._buy_spent
        if remaining_budget < Config.ORDER_SIZE_MIN:
            return

        token_id = up_token if side == "Up" else down_token

        # ── Price discovery (5-level priority chain) ──
        ask_price = None
        ask_depth = 0.0

        # 1. Fresh WS orderbook
        book = self.poly_ws.get_orderbook(token_id)
        if self.poly_ws.is_book_fresh(token_id, 15) and book and book.best_ask and book.best_ask >= 0.05:
            ask_price = book.best_ask
            ask_depth = sum(lvl.size for lvl in book.asks[:3])

        # 2. Complement pricing (instant — no network)
        if ask_price is None:
            other = down_token if side == "Up" else up_token
            other_book = self.poly_ws.get_orderbook(other)
            if other_book and other_book.best_bid and other_book.best_bid >= 0.05:
                ask_price = max(0.50, round(1.0 - other_book.best_bid + 0.01, 2))

        # 3. REST orderbook (live mode)
        if ask_price is None and hasattr(self.orders.executor, 'get_orderbook_rest'):
            try:
                rest = await self.orders.executor.get_orderbook_rest(token_id)
                if rest and rest.get("best_ask") and rest["best_ask"] >= 0.05:
                    ask_price = rest["best_ask"]
                    ask_depth = rest.get("ask_depth", 0)
            except Exception:
                pass

        # 4. REST last trade
        if ask_price is None and hasattr(self.orders.executor, 'get_last_trade_price'):
            try:
                ltp = await self.orders.executor.get_last_trade_price(token_id)
                if ltp and ltp >= 0.05:
                    ask_price = ltp + 0.01
            except Exception:
                pass

        # 5. Formula fallback
        if ask_price is None:
            ask_price = min(0.70, 0.5 + abs(skew) * 0.2)

        if ask_price > Config.MAX_BUY_PRICE:
            log.info("BUY SKIP | ask=%.4f > max=%.2f", ask_price, Config.MAX_BUY_PRICE)
            return

        # ── Conviction-scaled sizing ──
        buy_price = self.skew.compute_buy_price(ask_price, aggr)
        max_tokens = remaining_budget / buy_price

        # Deploy MORE capital on strong signals
        if abs(skew) >= STRONG_SKEW:
            deploy = 1.0  # All-in on strong signals
        elif abs(skew) >= 0.20:
            deploy = max(0.60, min(1.0, aggr * 1.8))
        else:
            deploy = max(0.40, min(1.0, aggr * 1.5))

        buy_size = max(Config.ORDER_SIZE_MIN,
                       min(Config.ORDER_SIZE_MAX, round(max_tokens * deploy, 2)))
        buy_size = min(buy_size, max_tokens)

        if ask_depth > 0:
            buy_size = max(Config.ORDER_SIZE_MIN, min(buy_size, ask_depth * 0.8))

        if buy_size < Config.ORDER_SIZE_MIN:
            return

        # ── DCA Ladder (3 tiers for better fill rate) ──
        if buy_size > Config.ORDER_SIZE_MIN * 3:
            # Tier 1: 50% at best price (aggressive — fills first)
            t1_size = max(Config.ORDER_SIZE_MIN, min(Config.ORDER_SIZE_MAX, round(buy_size * 0.50, 2)))
            t1_price = buy_price

            # Tier 2: 30% at +1c (catches thin book)
            t2_size = max(Config.ORDER_SIZE_MIN, min(Config.ORDER_SIZE_MAX, round(buy_size * 0.30, 2)))
            t2_price = min(Config.MAX_BUY_PRICE, buy_price + 0.01)

            # Tier 3: 20% at +2c (sweeps remaining liquidity)
            t3_size = round(buy_size - t1_size - t2_size, 2)
            t3_price = min(Config.MAX_BUY_PRICE, buy_price + 0.02)

            log.info("BUY DCA | %s T1=%.0f@%.2f T2=%.0f@%.2f T3=%.0f@%.2f",
                     side, t1_size, t1_price, t2_size, t2_price, t3_size, t3_price)

            tasks = [self.orders.place_buy(token_id, t1_price, t1_size)]
            if t2_size >= Config.ORDER_SIZE_MIN:
                tasks.append(self.orders.place_buy(token_id, t2_price, t2_size))
            if t3_size >= Config.ORDER_SIZE_MIN:
                tasks.append(self.orders.place_buy(token_id, t3_price, t3_size))

            results = await asyncio.gather(*tasks, return_exceptions=True)

            placed = 0
            for r in results:
                if not isinstance(r, Exception) and r is not None:
                    placed += r.size * r.price
            if placed > 0:
                self._buy_spent += placed
                self.on_event("buy", side=side, size=buy_size, price=buy_price,
                              up=inv.up_shares, down=inv.down_shares)
        else:
            log.info("BUY | %s %.1f @ %.2f (ask=%.2f budget=$%.2f)",
                     side, buy_size, buy_price, ask_price, remaining_budget)
            order = await self.orders.place_buy(token_id, buy_price, buy_size)
            if order:
                self._buy_spent += buy_size * buy_price
                self.on_event("buy", side=side, size=order.size, price=buy_price,
                              up=inv.up_shares, down=inv.down_shares)

    # ── Resolve & record ──────────────────────────────────
    async def _resolve_and_record(
        self, market: MarketInfo, inv: Inventory,
        asset: str, timeframe: int,
    ):
        # Wait for window to end (adaptive sleep)
        while market.time_remaining > 0 and self._running:
            r = market.time_remaining
            await asyncio.sleep(1.0 if r > 10 else (0.3 if r > 2 else 0.1))

        # Determine outcome
        bp = self.binance.get_price(asset)
        if bp and market.strike_price > 0:
            outcome = "Up" if bp >= market.strike_price else "Down"
        else:
            outcome = "Up" if self._current_skew > 0 else "Down"
        self.on_event("resolved", outcome=outcome)

        # Defer redeem — batch later with recover.py
        winning = inv.up_shares if outcome == "Up" else inv.down_shares
        if winning > 0:
            self._pending_redeems.append({
                "condition_id": market.condition_id,
                "shares": winning, "side": outcome,
                "timestamp": time.time(),
            })
            log.info("REDEEM DEFERRED | %s %.1f shares (pending: %d)",
                     outcome, winning, len(self._pending_redeems))
            self.on_event("redeem_deferred", shares=winning, side=outcome,
                          pending_count=len(self._pending_redeems))
            inv.apply_redeem(winning, side=outcome)

        # Record result
        pnl = inv.compute_pnl()
        result = WindowResult(
            market_id=market.condition_id, asset=asset, timeframe=timeframe,
            start_time=market.start_time.timestamp(),
            end_time=market.end_time.timestamp(),
            strike_price=market.strike_price, outcome=outcome,
            buys_cost=inv.usdc_spent, redeem_value=inv.usdc_redeemed,
            pnl=pnl, num_buys=int(self.orders.total_bought),
        )
        self.portfolio.record_window(result)
        self.portfolio.save_results()

        self.on_event("window_complete",
            pnl=pnl, daily_pnl=self.portfolio.daily_pnl,
            win_rate=self.portfolio.win_rate,
            windows=self.portfolio.windows_traded,
            summary=inv.summary())

        if hasattr(self.orders.executor, 'set_balance'):
            self.orders.executor.set_balance(self.portfolio.current_bankroll)

        self._phase = "idle"
        self._current_market = None
        self._current_inventory = None
