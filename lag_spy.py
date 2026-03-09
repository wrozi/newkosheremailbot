#!/usr/bin/env python3
"""
LATENCY EDGE SPY
================
Watches Binance BTC price and Polymarket orderbook side by side.
Measures how long Polymarket takes to reprice after Binance moves.

NO TRADING. NO MONEY. Just watching and measuring.

Usage:
    python lag_spy.py                  # Watch for 30 minutes
    python lag_spy.py --duration 60    # Watch for 60 minutes
    python lag_spy.py --duration 120   # Watch for 2 hours (more data = better)

What it measures:
    - Every time BTC moves $20+ on Binance, it records the timestamp
    - Then watches Polymarket orderbook until the Up/Down token reprices
    - Logs the lag in seconds between Binance move and Polymarket catching up
    - At the end, shows average lag, min/max, and whether the edge exists
"""

import asyncio
import json
import logging
import math
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import websockets

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import Config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("lag_spy")


# ════════════════════════════════════════════════════════
#  DATA STRUCTURES
# ════════════════════════════════════════════════════════

@dataclass
class PriceMove:
    """Records a significant BTC move and how long Poly took to react."""
    binance_time: float        # When Binance price crossed threshold
    binance_price: float       # BTC price at that moment
    move_size: float           # How much BTC moved from strike
    direction: str             # "Up" or "Down"
    poly_ask_at_move: float    # What the winning token ask was when Binance moved
    poly_ask_caught_up: float  # What the ask reached after catching up
    poly_catchup_time: float   # When Poly orderbook reflected the move
    lag_seconds: float         # Delay = catchup_time - binance_time
    window_strike: float       # Strike price of the window


@dataclass
class SpyState:
    """Tracks state across the spy session."""
    # Binance
    btc_price: float = 0.0
    btc_last_update: float = 0.0

    # Current window
    window_strike: float = 0.0
    window_start: float = 0.0
    window_end: float = 0.0
    up_token_id: str = ""
    down_token_id: str = ""
    condition_id: str = ""

    # Polymarket orderbook
    up_best_ask: float = 0.50
    up_best_bid: float = 0.50
    down_best_ask: float = 0.50
    down_best_bid: float = 0.50
    poly_last_update: float = 0.0

    # Move tracking
    pending_move: Optional[dict] = None  # Move waiting for Poly to catch up
    moves: list = field(default_factory=list)

    # Internal
    _ws: object = None  # Polymarket WS reference
    samples: int = 0


# ════════════════════════════════════════════════════════
#  BINANCE WEBSOCKET
# ════════════════════════════════════════════════════════

async def binance_stream(state: SpyState, stop_event: asyncio.Event):
    """Stream BTC trades from Binance."""
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    backoff = 1
    while not stop_event.is_set():
        try:
            async with websockets.connect(url, ping_interval=30) as ws:
                logger.info("Binance WS connected")
                backoff = 1
                async for msg in ws:
                    if stop_event.is_set():
                        break
                    data = json.loads(msg)
                    state.btc_price = float(data["p"])
                    state.btc_last_update = time.time()
        except Exception as e:
            if stop_event.is_set():
                break
            logger.warning(f"Binance WS error: {e}, reconnecting in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


# ════════════════════════════════════════════════════════
#  POLYMARKET WEBSOCKET
# ════════════════════════════════════════════════════════

async def polymarket_stream(state: SpyState, stop_event: asyncio.Event):
    """Stream orderbook from Polymarket."""
    url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    backoff = 1
    while not stop_event.is_set():
        try:
            async with websockets.connect(url, ping_interval=30) as ws:
                logger.info("Polymarket WS connected")
                state._ws = ws  # Store reference so we can subscribe later
                backoff = 1
                subscribed_tokens = set()

                # Subscribe to current tokens if already discovered
                if state.up_token_id:
                    for token_id in [state.up_token_id, state.down_token_id]:
                        sub = json.dumps({
                            "auth": {}, "type": "subscribe",
                            "markets": [], "assets_ids": [token_id],
                            "channels": ["book"],
                        })
                        await ws.send(sub)
                        subscribed_tokens.add(token_id)
                        logger.info(f"Subscribed: {token_id[:12]}...")

                while not stop_event.is_set():
                    # Check if new tokens need subscribing (market discovery happened)
                    for token_id in [state.up_token_id, state.down_token_id]:
                        if token_id and token_id not in subscribed_tokens:
                            sub = json.dumps({
                                "auth": {}, "type": "subscribe",
                                "markets": [], "assets_ids": [token_id],
                                "channels": ["book"],
                            })
                            await ws.send(sub)
                            subscribed_tokens.add(token_id)
                            logger.info(f"Subscribed (new market): {token_id[:12]}...")

                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        continue

                    # Skip empty or non-JSON messages (pings, binary frames)
                    if not raw or not raw.strip():
                        continue
                    try:
                        data = json.loads(raw)
                    except (json.JSONDecodeError, ValueError):
                        continue  # Silently skip non-JSON messages
                    _handle_poly_message(state, data)
        except Exception as e:
            if stop_event.is_set():
                break
            logger.warning(f"Polymarket WS error: {e}, reconnecting in {backoff}s")
            state._ws = None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


def _handle_poly_message(state: SpyState, data):
    """Parse Polymarket orderbook updates."""
    now = time.time()

    def process_book(item):
        token_id = item.get("asset_id", item.get("market", ""))
        if not token_id:
            return

        bids = item.get("bids", [])
        asks = item.get("asks", [])

        best_bid = max((float(b["price"]) for b in bids), default=None) if bids else None
        best_ask = min((float(a["price"]) for a in asks), default=None) if asks else None

        is_up = token_id == state.up_token_id
        is_down = token_id == state.down_token_id

        if not is_up and not is_down:
            return

        label = "Up" if is_up else "Down"

        if is_up:
            old_ask = state.up_best_ask
            if best_bid is not None:
                state.up_best_bid = best_bid
            if best_ask is not None:
                state.up_best_ask = best_ask
            state.poly_last_update = now
            if best_ask is not None and abs(best_ask - old_ask) >= 0.005:
                logger.info(f"Up ask: {old_ask:.2f} -> {best_ask:.2f} ({len(asks)} levels)")
        elif is_down:
            old_ask = state.down_best_ask
            if best_bid is not None:
                state.down_best_bid = best_bid
            if best_ask is not None:
                state.down_best_ask = best_ask
            state.poly_last_update = now
            if best_ask is not None and abs(best_ask - old_ask) >= 0.005:
                logger.info(f"Down ask: {old_ask:.2f} -> {best_ask:.2f} ({len(asks)} levels)")

    if isinstance(data, list):
        for item in data:
            if isinstance(item, dict):
                process_book(item)
    elif isinstance(data, dict):
        msg_type = data.get("type", data.get("event_type", ""))
        if msg_type == "book" or ("bids" in data and "asks" in data):
            process_book(data)
        elif "price_changes" in data or "changes" in data:
            # Delta update — update individual levels
            token_id = data.get("asset_id", data.get("market", ""))
            changes = data.get("price_changes", data.get("changes", []))
            for change in changes:
                side = change.get("side", "").lower()
                price = float(change["price"])
                size = float(change["size"])
                if token_id == state.up_token_id:
                    if side == "buy" and size > 0:
                        state.up_best_bid = max(state.up_best_bid, price)
                    elif side == "sell" and size > 0:
                        # For asks, we want the LOWEST available
                        if state.up_best_ask == 0.50:  # initial default
                            state.up_best_ask = price
                        else:
                            state.up_best_ask = min(state.up_best_ask, price)
                    elif size == 0:
                        pass  # Level removed, we'd need full book to recalc
                    state.poly_last_update = now
                elif token_id == state.down_token_id:
                    if side == "buy" and size > 0:
                        state.down_best_bid = max(state.down_best_bid, price)
                    elif side == "sell" and size > 0:
                        if state.down_best_ask == 0.50:
                            state.down_best_ask = price
                        else:
                            state.down_best_ask = min(state.down_best_ask, price)
                    elif size == 0:
                        pass
                    state.poly_last_update = now


# ════════════════════════════════════════════════════════
#  MARKET DISCOVERY
# ════════════════════════════════════════════════════════

async def discover_market(state: SpyState):
    """Find the current active BTC 5-min market on Polymarket."""
    async with aiohttp.ClientSession() as session:
        window_seconds = 5 * 60
        now = int(time.time())
        current_window_start = (now // window_seconds) * window_seconds

        for offset in [0, window_seconds]:
            ts = current_window_start + offset
            slug = f"btc-updown-5m-{ts}"
            url = f"{Config.GAMMA_BASE_URL}/events"
            try:
                async with session.get(url, params={"slug": slug}) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data:
                            event = data[0] if isinstance(data, list) else data
                            markets = event.get("markets", [])
                            if markets:
                                market = markets[0]
                                raw_tokens = market.get("clobTokenIds", "[]")
                                tokens = json.loads(raw_tokens) if isinstance(raw_tokens, str) else raw_tokens

                                if not tokens or len(tokens) < 2:
                                    tokens_arr = market.get("tokens", [])
                                    if isinstance(tokens_arr, list) and len(tokens_arr) >= 2:
                                        if isinstance(tokens_arr[0], dict):
                                            tokens = [tokens_arr[0].get("token_id", ""),
                                                      tokens_arr[1].get("token_id", "")]
                                        else:
                                            tokens = [str(tokens_arr[0]), str(tokens_arr[1])]

                                if len(tokens) >= 2:
                                    outcomes = market.get("outcomes", ["Up", "Down"])
                                    up_token = tokens[0]
                                    down_token = tokens[1]
                                    if len(outcomes) >= 2 and "down" in str(outcomes[0]).lower():
                                        up_token, down_token = down_token, up_token

                                    state.up_token_id = up_token
                                    state.down_token_id = down_token
                                    state.condition_id = market.get("conditionId", "")
                                    state.window_start = ts
                                    state.window_end = ts + window_seconds
                                    state.window_strike = 0  # Will set from Binance
                                    # Reset orderbook for new market
                                    state.up_best_ask = 0.50
                                    state.up_best_bid = 0.50
                                    state.down_best_ask = 0.50
                                    state.down_best_bid = 0.50

                                    end_ts = ts + window_seconds
                                    remaining = end_ts - now
                                    if remaining > 30:  # At least 30s left
                                        logger.info(f"Found market: {market.get('question', slug)}")
                                        logger.info(f"  Up token:   {up_token[:16]}...")
                                        logger.info(f"  Down token: {down_token[:16]}...")
                                        logger.info(f"  Remaining:  {remaining}s")
                                        return True
            except Exception as e:
                logger.error(f"Discovery error: {e}")

    return False


# ════════════════════════════════════════════════════════
#  LAG MONITOR (CORE LOGIC)
# ════════════════════════════════════════════════════════

MOVE_THRESHOLD = 30  # $30 BTC move = significant enough to measure

async def lag_monitor(state: SpyState, stop_event: asyncio.Event, duration_minutes: int):
    """Main loop: detect BTC moves, measure Polymarket lag."""
    start_time = time.time()
    end_time = start_time + duration_minutes * 60
    last_print = 0
    last_discovery = 0

    logger.info(f"Lag monitor running for {duration_minutes} minutes...")
    logger.info(f"Move threshold: ${MOVE_THRESHOLD} BTC move")
    print()
    print(f"{'Time':>8} {'BTC':>10} {'Move':>8} {'Up Ask':>7} {'Dn Ask':>7} {'Lag':>6} {'Event'}")
    print("─" * 75)

    while not stop_event.is_set() and time.time() < end_time:
        now = time.time()

        # Discover/refresh market every 4.5 minutes
        if now - last_discovery > 270 or state.up_token_id == "":
            found = await discover_market(state)
            if found and state.btc_price > 0:
                state.window_strike = state.btc_price
                logger.info(f"Strike set: ${state.window_strike:,.2f}")
            last_discovery = now
            await asyncio.sleep(2)  # Let WS subscribe
            continue

        # Need Binance price
        if state.btc_price == 0:
            await asyncio.sleep(0.5)
            continue

        # Set strike if not set
        if state.window_strike == 0 and state.btc_price > 0:
            state.window_strike = state.btc_price

        # Calculate current move from strike
        move = state.btc_price - state.window_strike

        # Print status every 5 seconds
        if now - last_print >= 5:
            elapsed = now - start_time
            remaining = end_time - now
            ts = datetime.now().strftime("%H:%M:%S")
            print(f"{ts:>8} ${state.btc_price:>9,.0f} {move:>+7.0f} "
                  f"  {state.up_best_ask:>5.2f}   {state.down_best_ask:>5.2f}   "
                  f"{'—':>4}   [{len(state.moves)} moves, {remaining/60:.0f}m left]")
            last_print = now

        # ── Detect significant BTC move ──
        if state.pending_move is None and abs(move) >= MOVE_THRESHOLD:
            direction = "Up" if move > 0 else "Down"
            winning_ask = state.up_best_ask if direction == "Up" else state.down_best_ask

            state.pending_move = {
                "binance_time": now,
                "binance_price": state.btc_price,
                "move_size": move,
                "direction": direction,
                "poly_ask_at_move": winning_ask,
                "strike": state.window_strike,
            }

            ts = datetime.now().strftime("%H:%M:%S")
            print(f"{ts:>8} ${state.btc_price:>9,.0f} {move:>+7.0f} "
                  f"  {state.up_best_ask:>5.2f}   {state.down_best_ask:>5.2f}   "
                  f"{'':>4}   ** BTC MOVED {direction} ${abs(move):.0f} — watching Poly...")

        # ── Watch for Polymarket to catch up ──
        if state.pending_move is not None:
            pm = state.pending_move
            direction = pm["direction"]
            winning_ask = state.up_best_ask if direction == "Up" else state.down_best_ask
            initial_ask = pm["poly_ask_at_move"]

            # Calculate expected fair price based on BTC move
            signal = (state.btc_price - pm["strike"]) / pm["strike"]
            true_prob = 0.5 + math.tanh(500 * signal) * 0.5
            expected_ask = true_prob if direction == "Up" else (1 - true_prob)

            # Poly "caught up" when ask moves at least 60% toward expected
            if initial_ask < expected_ask:
                catchup_pct = (winning_ask - initial_ask) / (expected_ask - initial_ask + 0.001)
            else:
                catchup_pct = 1.0  # Already there

            lag = now - pm["binance_time"]

            if catchup_pct >= 0.60 or lag > 30:
                # Record the move
                move_record = PriceMove(
                    binance_time=pm["binance_time"],
                    binance_price=pm["binance_price"],
                    move_size=pm["move_size"],
                    direction=direction,
                    poly_ask_at_move=initial_ask,
                    poly_ask_caught_up=winning_ask,
                    poly_catchup_time=now,
                    lag_seconds=lag,
                    window_strike=pm["strike"],
                )
                state.moves.append(move_record)

                ts = datetime.now().strftime("%H:%M:%S")
                if catchup_pct >= 0.60:
                    print(f"{ts:>8} ${state.btc_price:>9,.0f} {move:>+7.0f} "
                          f"  {state.up_best_ask:>5.2f}   {state.down_best_ask:>5.2f}   "
                          f"{lag:>4.1f}s   >> Poly caught up! Ask: {initial_ask:.2f} -> {winning_ask:.2f} "
                          f"(lag: {lag:.1f}s)")
                else:
                    print(f"{ts:>8} ${state.btc_price:>9,.0f} {move:>+7.0f} "
                          f"  {state.up_best_ask:>5.2f}   {state.down_best_ask:>5.2f}   "
                          f"{lag:>4.1f}s   >> TIMEOUT 30s — Poly didn't catch up "
                          f"(ask: {initial_ask:.2f} -> {winning_ask:.2f})")

                state.pending_move = None

                # After a move, reset strike for next detection
                # (wait a bit before looking for next move)
                await asyncio.sleep(3)
                state.window_strike = state.btc_price

        await asyncio.sleep(0.3)  # Check 3x per second

    stop_event.set()


# ════════════════════════════════════════════════════════
#  RESULTS
# ════════════════════════════════════════════════════════

def print_results(state: SpyState, duration_minutes: int):
    """Print final analysis."""
    moves = state.moves

    print()
    print("═" * 70)
    print("  LATENCY EDGE ANALYSIS")
    print("═" * 70)
    print(f"  Monitoring duration: {duration_minutes} minutes")
    print(f"  Total significant moves detected: {len(moves)}")

    if not moves:
        print()
        print("  No significant BTC moves detected during monitoring.")
        print("  Try running during active US market hours with --duration 60+")
        print("═" * 70)
        return

    lags = [m.lag_seconds for m in moves]
    asks_at_move = [m.poly_ask_at_move for m in moves]
    asks_caught_up = [m.poly_ask_caught_up for m in moves]

    avg_lag = sum(lags) / len(lags)
    min_lag = min(lags)
    max_lag = max(lags)
    median_lag = sorted(lags)[len(lags) // 2]

    # Count moves where Poly lagged enough to buy cheap
    profitable_lags = [m for m in moves if m.lag_seconds >= 3.0
                       and m.poly_ask_at_move <= 0.72]

    print()
    print(f"  ── Lag Statistics ──")
    print(f"  Average lag:    {avg_lag:.1f} seconds")
    print(f"  Median lag:     {median_lag:.1f} seconds")
    print(f"  Min lag:        {min_lag:.1f} seconds")
    print(f"  Max lag:        {max_lag:.1f} seconds")

    print()
    print(f"  ── Price During Lag ──")
    print(f"  Avg ask when BTC moved:    {sum(asks_at_move)/len(asks_at_move):.2f}")
    print(f"  Avg ask after catch-up:    {sum(asks_caught_up)/len(asks_caught_up):.2f}")

    print()
    print(f"  ── Edge Assessment ──")
    print(f"  Moves with lag >= 3s AND ask <= $0.72: {len(profitable_lags)}/{len(moves)}")

    if len(profitable_lags) > 0:
        pct = len(profitable_lags) / len(moves) * 100
        avg_buy_price = sum(m.poly_ask_at_move for m in profitable_lags) / len(profitable_lags)
        print(f"  Exploitable move rate: {pct:.0f}%")
        print(f"  Avg buyable ask price: ${avg_buy_price:.2f}")
        print(f"  Theoretical profit per trade: ${1.0 - avg_buy_price:.2f} (redeem at $1)")
        print()
        if avg_lag >= 5:
            print(f"  EDGE EXISTS: Polymarket lags Binance by ~{avg_lag:.0f}s on average.")
            print(f"  The buy-winners strategy should work. Run with small budget to confirm fills.")
        elif avg_lag >= 2:
            print(f"  MARGINAL EDGE: Polymarket lags only ~{avg_lag:.1f}s on average.")
            print(f"  Tight but possible — need fast execution. Test with small budget.")
        else:
            print(f"  NO EDGE: Polymarket reprices in under 2 seconds.")
            print(f"  Not enough time to get buy orders filled. Strategy won't work.")
    else:
        print(f"  NO EXPLOITABLE MOVES found.")
        print(f"  Either Poly reprices too fast, or asks are already above $0.72.")
        print(f"  The edge may not exist, or try during more volatile hours.")

    # Detailed move log
    print()
    print(f"  ── Individual Moves ──")
    print(f"  {'Time':>8} {'BTC Move':>10} {'Dir':>4} {'Ask Before':>10} {'Ask After':>10} {'Lag':>6}")
    print(f"  {'─'*52}")
    for m in moves:
        ts = datetime.fromtimestamp(m.binance_time).strftime("%H:%M:%S")
        print(f"  {ts:>8} {m.move_size:>+9.0f} {m.direction:>4} "
              f"    ${m.poly_ask_at_move:>5.2f}     ${m.poly_ask_caught_up:>5.2f}   {m.lag_seconds:>4.1f}s")

    print("═" * 70)


# ════════════════════════════════════════════════════════
#  MAIN
# ════════════════════════════════════════════════════════

async def run(duration_minutes: int):
    state = SpyState()
    stop_event = asyncio.Event()

    print()
    print("╔" + "═" * 58 + "╗")
    print("║  LATENCY EDGE SPY — No Trading, Just Watching            ║")
    print(f"║  Duration: {duration_minutes} minutes" + " " * (47 - len(str(duration_minutes))) + "║")
    print("║  Press Ctrl+C to stop early                              ║")
    print("╚" + "═" * 58 + "╝")
    print()

    # Start all tasks
    tasks = [
        asyncio.create_task(binance_stream(state, stop_event)),
        asyncio.create_task(polymarket_stream(state, stop_event)),
        asyncio.create_task(lag_monitor(state, stop_event, duration_minutes)),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass
    finally:
        stop_event.set()
        for t in tasks:
            t.cancel()

    print_results(state, duration_minutes)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Latency Edge Spy")
    parser.add_argument("--duration", type=int, default=30,
                        help="How many minutes to watch (default: 30)")
    parser.add_argument("--threshold", type=int, default=30,
                        help="BTC move threshold in dollars (default: $30)")
    args = parser.parse_args()
    MOVE_THRESHOLD = args.threshold

    try:
        asyncio.run(run(args.duration))
    except KeyboardInterrupt:
        print("\nStopped by user.")
