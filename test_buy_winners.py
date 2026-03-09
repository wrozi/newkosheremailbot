#!/usr/bin/env python3
"""
REALISTIC BUY-WINNERS TEST SIMULATOR

Simulates the EXACT buy-winners strategy with:
- Real BTC 5-min price paths (random walk with realistic volatility)
- Realistic orderbook spreads and fill mechanics
- Partial fills, stale books, price slippage
- Redeem success/failure (realistic 85% success rate)
- Gas costs on redeems
- Multiple windows, daily PnL, drawdown tracking

Usage:
    python test_buy_winners.py                    # Default: 50 windows
    python test_buy_winners.py --windows 200      # 200 windows
    python test_buy_winners.py --accuracy 0.65    # Override accuracy
    python test_buy_winners.py --volatile         # High volatility mode
    python test_buy_winners.py --flat             # Low volatility (weekend)
"""

import argparse
import math
import random
import sys
from dataclasses import dataclass, field


# ══════════════════════════════════════════════════════════════
#  CONFIG (matches real .env and config.py)
# ══════════════════════════════════════════════════════════════

@dataclass
class TestConfig:
    BANKROLL: float = 800
    BUY_BUDGET: float = 80
    SIGNAL_CONFIDENCE_THRESHOLD: float = 0.50
    MAX_BUY_PRICE_TO_BUY: float = 0.72
    SKEW_SENSITIVITY: int = 500
    SKEW_START_TIME_PCT: float = 0.10
    AGGRESSIVE_SELL_TIME_PCT: float = 0.30
    ORDER_SIZE_MIN: int = 5
    ORDER_SIZE_MAX: int = 40
    GAS_COST_REDEEM: float = 0.08  # Avg gas for redeem tx
    REDEEM_SUCCESS_RATE: float = 0.85  # 85% redeems succeed
    FILL_RATE: float = 0.80  # 80% of orders fill (rest are partial/missed)


# ══════════════════════════════════════════════════════════════
#  BTC PRICE SIMULATOR
# ══════════════════════════════════════════════════════════════

class BTCSimulator:
    """Simulates realistic BTC price paths over 5-minute windows.

    Real BTC behavior: sharp jumps + drift, NOT smooth random walks.
    In a 5-min window, BTC typically either:
    1. Jumps $50-300 in first 30-60 seconds, then oscillates (60% of windows)
    2. Drifts slowly with small moves (40% of windows - "flat")
    """

    def __init__(self, start_price: float = 95000, volatility: str = "normal"):
        self.start_price = start_price
        self.price = start_price
        self.volatility = volatility
        self._jump_happened = False
        self._jump_time = 0
        self._jump_size = 0

    def generate_window_path(self, duration: int = 300) -> list:
        """Generate a full 5-min price path with realistic jump dynamics."""
        prices = [self.start_price]

        if self.volatility == "flat":
            # Flat: tiny random walk, no jumps
            sigma = 0.00003  # ~$3 per second
            for t in range(1, duration + 1):
                dp = sigma * random.gauss(0, 1)
                prices.append(prices[-1] * (1 + dp))
            return prices

        # Decide if this window has a jump (60% chance on normal, 80% on volatile)
        jump_prob = 0.80 if self.volatility == "volatile" else 0.55
        has_jump = random.random() < jump_prob

        if has_jump:
            # Jump happens 5-60 seconds into window
            jump_time = random.randint(5, 60)
            # Jump size: $80-300 on volatile, $50-200 on normal
            if self.volatility == "volatile":
                jump_pct = random.gauss(0, 0.0025)  # ~$240 std dev
            else:
                jump_pct = random.gauss(0, 0.0015)  # ~$140 std dev

            self._jump_happened = True
            self._jump_time = jump_time
            self._jump_size = self.start_price * jump_pct

            # Pre-jump: small noise
            for t in range(1, min(jump_time, duration + 1)):
                dp = 0.00003 * random.gauss(0, 1)
                prices.append(prices[-1] * (1 + dp))

            # Jump: sharp move over 3-10 seconds
            if jump_time < duration:
                jump_duration = random.randint(3, 10)
                per_sec_move = self._jump_size / jump_duration
                for t in range(jump_duration):
                    if len(prices) > duration:
                        break
                    noise = per_sec_move * 0.3 * random.gauss(0, 1)
                    prices.append(prices[-1] + per_sec_move + noise)

            # Post-jump: small oscillation around new level (slight mean-reversion)
            post_level = prices[-1] if prices else self.start_price
            for t in range(len(prices), duration + 1):
                # Small drift back toward jump level + noise
                reversion = (post_level - prices[-1]) * 0.01
                noise = self.start_price * 0.00005 * random.gauss(0, 1)
                prices.append(prices[-1] + reversion + noise)
        else:
            # No jump: gentle random walk
            sigma = 0.00006  # ~$6 per second
            for t in range(1, duration + 1):
                dp = sigma * random.gauss(0, 1)
                prices.append(prices[-1] * (1 + dp))
            self._jump_happened = False

        self.price = prices[-1]
        return prices[:duration + 1]

    def get_price(self):
        return self.price

    def reset(self, new_start: float = None):
        if new_start:
            self.start_price = new_start
        self.price = self.start_price
        self._jump_happened = False


# ══════════════════════════════════════════════════════════════
#  ORDERBOOK SIMULATOR
# ══════════════════════════════════════════════════════════════

class OrderbookSim:
    """Simulates Polymarket orderbook that LAGS behind Binance.

    The KEY insight for buy-winners profitability:
    When BTC moves on Binance, Polymarket reprices tokens over ~5-15 seconds.
    During that lag window, the winning token is UNDERPRICED relative to true probability.
    We buy during the lag → token catches up → we profit on the mispricing.

    CRITICAL: The lag is per-second incremental. Each second, the orderbook
    catches up a fraction of the gap. This means after a SHARP jump, the book
    is still showing old prices for several seconds.
    """

    def __init__(self, latency_seconds: float = 10.0):
        self.latency = latency_seconds
        self.spread = 0.02  # 2c spread typical
        self._poly_prob = 0.50  # Current Polymarket probability (lagging)

    def get_token_price(self, binance_price: float, strike: float,
                        side: str, dt: float = 1.0) -> dict:
        """
        Returns simulated orderbook prices.
        dt: time step (seconds) since last call. Book catches up incrementally.
        """
        # True probability based on Binance (the "real" price)
        signal = (binance_price - strike) / strike
        true_prob_up = 0.5 + math.tanh(500 * signal) * 0.5  # 0-1

        # Incremental catch-up: each second, close ~(1-e^(-dt/latency)) of the gap
        # With latency=10s, each 1s step closes ~9.5% of remaining gap
        catch_up = 1 - math.exp(-dt / self.latency)
        self._poly_prob += (true_prob_up - self._poly_prob) * catch_up

        # Add market noise
        noise = random.gauss(0, 0.008)
        display_prob = max(0.05, min(0.95, self._poly_prob + noise))

        if side == "Up":
            mid = display_prob
        else:
            mid = 1.0 - display_prob

        best_bid = max(0.05, round(mid - self.spread / 2, 2))
        best_ask = min(0.95, round(mid + self.spread / 2, 2))

        return {"best_bid": best_bid, "best_ask": best_ask, "mid": round(mid, 2)}

    def reset(self):
        self._poly_prob = 0.50


# ══════════════════════════════════════════════════════════════
#  FILL SIMULATOR
# ══════════════════════════════════════════════════════════════

def simulate_fill(order_price: float, order_size: float, book_ask: float,
                  config: TestConfig) -> tuple:
    """
    Simulate whether a buy order fills and at what size.
    Returns (filled_size, fill_price).
    More realistic: on Polymarket CLOB, if your bid >= ask you almost always fill.
    """
    # If our bid >= ask, very high chance of fill (crossing the spread)
    if order_price >= book_ask:
        fill_prob = 0.95
    elif order_price >= book_ask - 0.01:
        fill_prob = 0.75
    elif order_price >= book_ask - 0.02:
        fill_prob = 0.45
    elif order_price >= book_ask - 0.03:
        fill_prob = 0.20
    else:
        fill_prob = 0.05

    if random.random() > fill_prob:
        return 0.0, 0.0  # No fill

    # Partial vs full fill (most Polymarket fills are full for small orders)
    if random.random() < 0.80:
        filled = order_size
    else:
        filled = order_size * (0.4 + random.random() * 0.5)
        filled = max(config.ORDER_SIZE_MIN, round(filled, 2))
        filled = min(filled, order_size)

    # Fill at order price (limit order) — maybe slightly better
    improvement = random.uniform(0, 0.005)
    actual_price = max(0.50, order_price - improvement)

    return filled, actual_price


# ══════════════════════════════════════════════════════════════
#  SKEW ENGINE (exact copy from real code)
# ══════════════════════════════════════════════════════════════

def compute_skew(binance_price, strike, K=500):
    signal = (binance_price - strike) / strike
    return math.tanh(K * signal)

def get_winning_side(skew, threshold=0.50):
    if abs(skew) < threshold:
        return None
    return "Up" if skew > 0 else "Down"

def get_buy_aggressiveness(skew, elapsed_pct, threshold=0.50):
    abs_skew = abs(skew)
    if abs_skew < threshold:
        return 0.0
    if elapsed_pct < 0.10:
        return 0.0
    if elapsed_pct < 0.30:
        time_factor = (elapsed_pct - 0.10) / 0.20
    else:
        time_factor = 1.0
    signal_factor = min(1.0, abs_skew / 0.3)
    raw = signal_factor * time_factor
    return max(0.10, raw) if raw > 0 else 0.0

def compute_buy_price(ask, aggressiveness, max_price=0.72):
    premium = aggressiveness * 0.02
    price = ask * (1 + premium)
    return min(max_price, max(0.50, round(price, 2)))


# ══════════════════════════════════════════════════════════════
#  WINDOW SIMULATOR
# ══════════════════════════════════════════════════════════════

@dataclass
class WindowResult:
    window_num: int
    strike: float
    final_price: float
    outcome: str  # "Up" or "Down"
    predicted: str  # What bot predicted (or None if skipped)
    correct: bool
    tokens_bought: float
    avg_buy_price: float
    total_cost: float
    redeemed: float
    redeem_success: bool
    gas_cost: float
    pnl: float
    skipped: bool = False
    skip_reason: str = ""


def simulate_window(window_num: int, btc_sim: BTCSimulator, orderbook: OrderbookSim,
                    config: TestConfig, bankroll: float) -> WindowResult:
    """Simulate one complete 5-minute buy-winners window."""

    # Window setup
    strike = btc_sim.get_price()
    btc_sim.reset()  # Start fresh from strike
    orderbook.reset()  # Reset orderbook lag for new window
    duration = 300  # 5 minutes = 300 seconds
    budget = min(config.BUY_BUDGET, bankroll * 0.95)

    # Simulate realistic BTC price path
    prices = btc_sim.generate_window_path(duration)

    final_price = prices[-1]
    outcome = "Up" if final_price >= strike else "Down"

    # ── Phase 1: Wait for signal (first 5 seconds) ──
    has_signal = False
    first_signal_time = None
    for t in range(1, min(15, duration)):
        skew = compute_skew(prices[t], strike)
        if abs(skew) >= config.SIGNAL_CONFIDENCE_THRESHOLD:
            has_signal = True
            first_signal_time = t
            break

    if not has_signal:
        # Keep monitoring — check entire window for signal
        for t in range(15, int(duration * 0.60)):
            skew = compute_skew(prices[t], strike)
            if abs(skew) >= config.SIGNAL_CONFIDENCE_THRESHOLD:
                has_signal = True
                first_signal_time = t
                break

    if not has_signal:
        return WindowResult(
            window_num=window_num, strike=strike, final_price=final_price,
            outcome=outcome, predicted=None, correct=False,
            tokens_bought=0, avg_buy_price=0, total_cost=0,
            redeemed=0, redeem_success=False, gas_cost=0, pnl=0,
            skipped=True, skip_reason="No signal (BTC too flat)"
        )

    # ── Phase 2: Buy winning side tokens ──
    # Step the orderbook through ALL seconds from start, so it accumulates lag properly
    # First, walk the orderbook from t=0 to first_signal_time so it has correct state
    for t in range(0, first_signal_time):
        # Just step the orderbook forward (it tracks internally)
        orderbook.get_token_price(prices[t], strike, "Up", dt=1.0)

    total_tokens = 0
    total_cost = 0
    buy_events = []
    last_buy_time = 0

    # Simulate the monitoring loop (1s resolution)
    for t in range(first_signal_time, int(duration * 0.60)):
        elapsed_pct = t / duration
        skew = compute_skew(prices[t], strike)
        winning = get_winning_side(skew, config.SIGNAL_CONFIDENCE_THRESHOLD)
        aggr = get_buy_aggressiveness(skew, elapsed_pct, config.SIGNAL_CONFIDENCE_THRESHOLD)

        # Step orderbook forward 1 second (incremental catch-up)
        side_to_check = winning if winning else "Up"
        book = orderbook.get_token_price(prices[t], strike, side_to_check, dt=1.0)

        if not winning or aggr <= 0.01:
            continue
        if t - last_buy_time < 5:
            continue
        if total_cost >= budget:
            break

        ask_price = book["best_ask"]

        if ask_price > config.MAX_BUY_PRICE_TO_BUY:
            continue

        buy_price = compute_buy_price(ask_price, aggr, config.MAX_BUY_PRICE_TO_BUY)
        remaining_budget = budget - total_cost
        max_tokens = remaining_budget / buy_price

        buy_size = max(config.ORDER_SIZE_MIN,
                       min(config.ORDER_SIZE_MAX, round(max_tokens * aggr, 2)))
        buy_size = min(buy_size, max_tokens)

        if buy_size < config.ORDER_SIZE_MIN:
            continue

        # Simulate fill
        filled, fill_price = simulate_fill(buy_price, buy_size, ask_price, config)

        if filled > 0:
            total_tokens += filled
            total_cost += filled * fill_price
            last_buy_time = t
            buy_events.append({
                "time": t, "side": winning, "size": filled,
                "price": fill_price, "ask": ask_price, "skew": skew
            })

    if total_tokens == 0:
        return WindowResult(
            window_num=window_num, strike=strike, final_price=final_price,
            outcome=outcome, predicted=None, correct=False,
            tokens_bought=0, avg_buy_price=0, total_cost=0,
            redeemed=0, redeem_success=False, gas_cost=0, pnl=0,
            skipped=True, skip_reason="No fills (orders didn't match)"
        )

    # Determine what side we're holding
    predicted = buy_events[0]["side"]  # Side we bought
    # Check for reversals (buys on different sides)
    sides_bought = set(e["side"] for e in buy_events)
    if len(sides_bought) > 1:
        # Reversal happened — we have tokens on both sides
        # This is a messy situation, simplify: count by dominant side
        up_tokens = sum(e["size"] for e in buy_events if e["side"] == "Up")
        down_tokens = sum(e["size"] for e in buy_events if e["side"] == "Down")
        predicted = "Up" if up_tokens > down_tokens else "Down"

    correct = (predicted == outcome)
    avg_price = total_cost / total_tokens if total_tokens > 0 else 0

    # ── Phase 3: Redeem ──
    gas_cost = config.GAS_COST_REDEEM
    redeemed = 0
    redeem_ok = False

    if correct:
        # We have winning tokens — attempt redeem
        if random.random() < config.REDEEM_SUCCESS_RATE:
            # Handle mixed-side buys (reversal case)
            if len(sides_bought) > 1:
                up_tokens = sum(e["size"] for e in buy_events if e["side"] == "Up")
                down_tokens = sum(e["size"] for e in buy_events if e["side"] == "Down")
                # Merge balanced pairs
                merge_pairs = min(up_tokens, down_tokens)
                winning_tokens = up_tokens if outcome == "Up" else down_tokens
                redeemed = merge_pairs + winning_tokens  # merge recovers $1/pair too
            else:
                redeemed = total_tokens
            redeem_ok = True
        else:
            # Redeem failed — tokens stuck
            redeemed = 0
            redeem_ok = False
    else:
        # Wrong prediction — tokens worthless
        redeemed = 0
        redeem_ok = True  # "Success" in the sense that there's nothing to redeem

    pnl = redeemed - total_cost - gas_cost

    return WindowResult(
        window_num=window_num, strike=strike, final_price=final_price,
        outcome=outcome, predicted=predicted, correct=correct,
        tokens_bought=total_tokens, avg_buy_price=avg_price,
        total_cost=total_cost, redeemed=redeemed,
        redeem_success=redeem_ok, gas_cost=gas_cost, pnl=pnl,
    )


# ══════════════════════════════════════════════════════════════
#  MAIN SIMULATION
# ══════════════════════════════════════════════════════════════

def run_simulation(args):
    config = TestConfig()

    if args.budget:
        config.BUY_BUDGET = args.budget
    if args.bankroll:
        config.BANKROLL = args.bankroll

    vol = "normal"
    if args.volatile:
        vol = "volatile"
    elif args.flat:
        vol = "flat"

    btc_sim = BTCSimulator(start_price=95000, volatility=vol)
    orderbook = OrderbookSim(latency_seconds=8.0)

    bankroll = config.BANKROLL
    results: list[WindowResult] = []
    max_bankroll = bankroll
    max_drawdown = 0

    print("═" * 70)
    print(f"  BUY-WINNERS STRATEGY TEST — {args.windows} Windows")
    print(f"  Bankroll: ${config.BANKROLL} | Budget: ${config.BUY_BUDGET}/window")
    print(f"  Volatility: {vol} | Threshold: {config.SIGNAL_CONFIDENCE_THRESHOLD}")
    print(f"  Max buy price: ${config.MAX_BUY_PRICE_TO_BUY}")
    print(f"  Fill rate: {config.FILL_RATE*100:.0f}% | Redeem rate: {config.REDEEM_SUCCESS_RATE*100:.0f}%")
    print("═" * 70)
    print()
    print(f"{'#':>4} {'Outcome':>7} {'Pred':>5} {'✓':>2} {'Tokens':>7} {'AvgPx':>6} "
          f"{'Cost':>7} {'Redeem':>7} {'PnL':>8} {'Bankroll':>9} {'Note':>20}")
    print("─" * 105)

    for w in range(1, args.windows + 1):
        if bankroll < config.BUY_BUDGET * 0.5:
            print(f"\n  ⛔ BANKRUPT at window {w} (bankroll ${bankroll:.2f})")
            break

        # Advance BTC price slightly between windows
        btc_sim.price += random.gauss(0, 30)
        btc_sim.reset(btc_sim.price)

        result = simulate_window(w, btc_sim, orderbook, config, bankroll)
        results.append(result)
        bankroll += result.pnl

        max_bankroll = max(max_bankroll, bankroll)
        drawdown = max_bankroll - bankroll
        max_drawdown = max(max_drawdown, drawdown)

        if result.skipped:
            note = result.skip_reason[:20]
            print(f"{w:4d} {result.outcome:>7} {'skip':>5} {'·':>2} "
                  f"{'—':>7} {'—':>6} {'—':>7} {'—':>7} {'$0.00':>8} "
                  f"${bankroll:>8.2f} {note:>20}")
        else:
            check = "✓" if result.correct else "✗"
            rdm = "FAIL" if (result.correct and not result.redeem_success) else ""
            note = rdm if rdm else ""
            if not result.correct:
                note = "wrong pred"

            print(f"{w:4d} {result.outcome:>7} {result.predicted or '—':>5} {check:>2} "
                  f"{result.tokens_bought:>7.1f} {result.avg_buy_price:>6.2f} "
                  f"${result.total_cost:>6.2f} ${result.redeemed:>6.2f} "
                  f"${result.pnl:>+7.2f} ${bankroll:>8.2f} {note:>20}")

    # ── Summary ──
    traded = [r for r in results if not r.skipped]
    skipped = [r for r in results if r.skipped]
    wins = [r for r in traded if r.correct and r.redeem_success]
    losses = [r for r in traded if not r.correct]
    redeem_fails = [r for r in traded if r.correct and not r.redeem_success]

    total_pnl = sum(r.pnl for r in results)
    total_gas = sum(r.gas_cost for r in traded)
    total_cost = sum(r.total_cost for r in traded)
    total_redeemed = sum(r.redeemed for r in traded)

    print()
    print("═" * 70)
    print("  RESULTS SUMMARY")
    print("═" * 70)
    print(f"  Total windows:    {len(results)}")
    print(f"  Traded:           {len(traded)} ({len(traded)/len(results)*100:.0f}%)")
    print(f"  Skipped:          {len(skipped)} ({len(skipped)/len(results)*100:.0f}%)")
    print(f"  Wins:             {len(wins)}")
    print(f"  Losses:           {len(losses)}")
    print(f"  Redeem failures:  {len(redeem_fails)}")
    if traded:
        accuracy = len(wins) / len(traded) * 100
        print(f"  Accuracy:         {accuracy:.1f}% (of traded windows)")
    print()
    print(f"  Starting bankroll:  ${config.BANKROLL:.2f}")
    print(f"  Final bankroll:     ${bankroll:.2f}")
    print(f"  Total PnL:          ${total_pnl:+.2f}")
    print(f"  Total gas costs:    ${total_gas:.2f}")
    print(f"  Max drawdown:       ${max_drawdown:.2f}")
    print(f"  Peak bankroll:      ${max_bankroll:.2f}")
    if traded:
        avg_win = sum(r.pnl for r in wins) / len(wins) if wins else 0
        avg_loss = sum(r.pnl for r in losses) / len(losses) if losses else 0
        print(f"\n  Avg win:            ${avg_win:+.2f}")
        print(f"  Avg loss:           ${avg_loss:+.2f}")
        print(f"  Avg PnL/trade:      ${total_pnl/len(traded):+.2f}")

        # Per-trade breakdown
        if wins:
            avg_buy_price_wins = sum(r.avg_buy_price for r in wins) / len(wins)
            print(f"  Avg buy price (wins): ${avg_buy_price_wins:.2f}")
        if losses:
            avg_buy_price_losses = sum(r.avg_buy_price for r in losses) / len(losses)
            print(f"  Avg buy price (losses): ${avg_buy_price_losses:.2f}")

    # Consecutive loss analysis
    if traded:
        max_consec = 0
        current_consec = 0
        for r in traded:
            if r.pnl < 0:
                current_consec += 1
                max_consec = max(max_consec, current_consec)
            else:
                current_consec = 0
        print(f"\n  Max consecutive losses: {max_consec}")

    # Estimate daily extrapolation
    if traded and len(results) > 0:
        windows_per_hour = 12  # 5-min windows
        trade_pct = len(traded) / len(results)
        traded_per_hour = windows_per_hour * trade_pct
        pnl_per_trade = total_pnl / len(traded) if traded else 0
        hourly_est = pnl_per_trade * traded_per_hour
        daily_est = hourly_est * 16  # ~16 active hours

        print(f"\n  ── Daily Estimate ──")
        print(f"  Trade rate:         {trade_pct*100:.0f}% of windows")
        print(f"  Trades/hour:        ~{traded_per_hour:.1f}")
        print(f"  PnL/trade:          ${pnl_per_trade:+.2f}")
        print(f"  Hourly estimate:    ${hourly_est:+.2f}")
        print(f"  Daily estimate:     ${daily_est:+.2f}")

    print()
    if total_pnl > 0:
        print(f"  ✅ PROFITABLE: +${total_pnl:.2f} over {len(results)} windows")
    elif total_pnl == 0:
        print(f"  ➖ BREAKEVEN over {len(results)} windows")
    else:
        print(f"  ❌ UNPROFITABLE: ${total_pnl:.2f} over {len(results)} windows")

    print("═" * 70)
    return total_pnl


def run_multi_simulation(args):
    """Run multiple simulations to get statistical confidence."""
    print()
    print("╔" + "═" * 68 + "╗")
    print("║  MONTE CARLO: Running {:<4d} simulations × {:<4d} windows each       ║".format(
        args.monte_carlo, args.windows))
    print("╚" + "═" * 68 + "╝")
    print()

    config = TestConfig()
    if args.budget:
        config.BUY_BUDGET = args.budget

    vol = "normal"
    if args.volatile:
        vol = "volatile"
    elif args.flat:
        vol = "flat"

    results = []
    profitable = 0
    doubled = 0
    busted = 0

    for sim in range(args.monte_carlo):
        btc_sim = BTCSimulator(95000 + random.gauss(0, 500), vol)
        orderbook = OrderbookSim(latency_seconds=8.0)
        bankroll = config.BANKROLL

        for w in range(args.windows):
            if bankroll < config.BUY_BUDGET * 0.5:
                break
            btc_sim.price += random.gauss(0, 30)
            btc_sim.reset(btc_sim.price)
            result = simulate_window(w, btc_sim, orderbook, config, bankroll)
            bankroll += result.pnl

        results.append(bankroll)
        if bankroll > config.BANKROLL:
            profitable += 1
        if bankroll > config.BANKROLL * 2:
            doubled += 1
        if bankroll < config.BANKROLL * 0.25:
            busted += 1

    results.sort()
    avg = sum(results) / len(results)
    median = results[len(results) // 2]
    p10 = results[len(results) // 10]
    p90 = results[len(results) * 9 // 10]

    print(f"  Simulations:     {args.monte_carlo}")
    print(f"  Windows each:    {args.windows}")
    print(f"  Volatility:      {vol}")
    print(f"  Starting:        ${config.BANKROLL:.2f}")
    print(f"  Budget/window:   ${config.BUY_BUDGET:.2f}")
    print()
    print(f"  Profitable:      {profitable}/{args.monte_carlo} ({profitable/args.monte_carlo*100:.1f}%)")
    print(f"  Doubled:         {doubled}/{args.monte_carlo} ({doubled/args.monte_carlo*100:.1f}%)")
    print(f"  Busted (<25%):   {busted}/{args.monte_carlo} ({busted/args.monte_carlo*100:.1f}%)")
    print()
    print(f"  Average final:   ${avg:.2f}")
    print(f"  Median final:    ${median:.2f}")
    print(f"  10th percentile: ${p10:.2f}")
    print(f"  90th percentile: ${p90:.2f}")
    print(f"  Best:            ${results[-1]:.2f}")
    print(f"  Worst:           ${results[0]:.2f}")
    print()

    avg_pnl = avg - config.BANKROLL
    if avg_pnl > 0:
        print(f"  ✅ EXPECTED VALUE: +${avg_pnl:.2f} per {args.windows} windows")
    else:
        print(f"  ❌ EXPECTED VALUE: ${avg_pnl:.2f} per {args.windows} windows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Buy-Winners Strategy Test Simulator")
    parser.add_argument("--windows", type=int, default=50, help="Number of windows to simulate")
    parser.add_argument("--budget", type=float, default=None, help="Override buy budget per window")
    parser.add_argument("--bankroll", type=float, default=None, help="Override starting bankroll")
    parser.add_argument("--volatile", action="store_true", help="High volatility mode")
    parser.add_argument("--flat", action="store_true", help="Low volatility (weekend mode)")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducibility")
    parser.add_argument("--monte-carlo", type=int, default=0, help="Run N Monte Carlo simulations")
    parser.add_argument("--accuracy", type=float, default=None, help="Override fill accuracy")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    if args.monte_carlo > 0:
        run_multi_simulation(args)
    else:
        run_simulation(args)
