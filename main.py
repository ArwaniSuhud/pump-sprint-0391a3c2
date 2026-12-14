#!/usr/bin/env python3
"""Deterministic paper-trading bot for the pumpfun-replay/v2 harness.

Protocol: newline-delimited JSON. The harness sends one `hello`, then a
stream of `batch` messages (each carrying events, marks, fills and the
account snapshot for a slot), and finally `done`. For every batch the bot
replies with exactly one line: {"type": "reply", "seq": <seq>, "orders": [...]}.

Strategy in one paragraph: buy young bonding-curve coins only after broad,
real demand has already shown up (many distinct buyers, buy volume clearly
beating sell volume in the last minute, price already lifted off the launch
price but not yet parabolic, and enough real SOL reserve that a meaningful
order fits under the 1%-of-reserve cap). Size orders close to that cap so
winners actually move net PnL, hold at most five positions, and exit
mechanically: take profit, hard stop, trailing stop off the peak, a time
stop, and an immediate exit if the creator starts selling. Each coin is
traded at most once, which also keeps the distinct-coin count climbing
toward the 20 round-trip guardrail; if the clock runs down with too few
round trips banked, entry filters relax in stages and position size shrinks
so the bar is met cheaply. Paper money only: no network, no keys, no real
funds, and every decision is a pure function of the event stream, so two
runs over the same data produce byte-identical order logs.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- sizing -------------------------------------------------------------
TARGET_ORDER = int(0.55 * LAMPORTS)      # want this much per position
MIN_ORDER = int(0.03 * LAMPORTS)         # below this, fees eat the trade
FILLER_ORDER = int(0.04 * LAMPORTS)      # cheap guardrail round trips
RESERVE_FRACTION = 0.0098                # stay under the 100 bps cap

# --- entry filters (strict stage) ---------------------------------------
MIN_REAL_RESERVE = int(2.0 * LAMPORTS)
MAX_REAL_RESERVE = int(78.0 * LAMPORTS)  # avoid the completion cliff
MIN_UNIQUE_BUYERS = 14
MIN_BUY_TRADES = 14
MAX_AGE_SEC = 600                       # young coins only
MIN_PRICE_MULT = 1.15                     # already lifted off launch
MAX_PRICE_MULT = 4.0                    # but not parabolic
FLOW_WINDOW_SEC = 75
MIN_FLOW_RATIO = 2.4                     # recent buy SOL vs sell SOL (2.6 starved winners)
MIN_RECENT_BUY = int(0.6 * LAMPORTS)

# --- exits ---------------------------------------------------------------
TAKE_PROFIT = 0.32
STOP_LOSS = -0.09
TRAIL_ARM = 0.15                        # arm trailing after +15%
TRAIL_DROP = 0.07                       # sell 7% below the peak
TIME_STOP_SEC = 600

BUY_SLIPPAGE_BPS = 2500
SELL_SLIPPAGE_BPS = 3000

INITIAL_VIRTUAL_SOL = 30.0 * LAMPORTS    # pump.fun launch curve
INITIAL_VIRTUAL_TOKENS = 1_073_000_000_000_000.0
LAUNCH_PRICE = INITIAL_VIRTUAL_SOL / INITIAL_VIRTUAL_TOKENS


def as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default


class Coin:
    __slots__ = (
        "mint", "creator", "born", "price", "real_reserve", "buyers",
        "buy_trades", "sell_trades", "flow", "creator_sold", "complete",
        "traded", "last_seen",
    )

    def __init__(self, mint, creator, born):
        self.mint = mint
        self.creator = creator
        self.born = born
        self.price = LAUNCH_PRICE
        self.real_reserve = 0
        self.buyers = set()
        self.buy_trades = 0
        self.sell_trades = 0
        self.flow = deque()          # (timestamp, signed lamports)
        self.creator_sold = False
        self.complete = False
        self.traded = False
        self.last_seen = born

    def recent_flow(self, now):
        buy = sell = 0
        while self.flow and now - self.flow[0][0] > FLOW_WINDOW_SEC:
            self.flow.popleft()
        for _, amount in self.flow:
            if amount >= 0:
                buy += amount
            else:
                sell -= amount
        return buy, sell


class Position:
    __slots__ = ("mint", "entry_price", "entry_time", "peak", "cost")

    def __init__(self, mint, entry_price, entry_time, cost):
        self.mint = mint
        self.entry_price = entry_price
        self.entry_time = entry_time
        self.peak = entry_price
        self.cost = cost


class Bot:
    def __init__(self):
        self.coins = {}
        self.positions = {}          # mint -> Position (filled buys)
        self.pending_buys = {}       # client_id -> mint
        self.pending_sells = set()   # mints with a sell in flight
        self.counter = 0
        self.now = 0
        self.start_time = None
        self.round_trips = 0
        self.cash = 10 * LAMPORTS
        self.max_open = 5

    # -- state updates ----------------------------------------------------
    def on_hello(self, msg):
        caps = msg.get("caps") or {}
        self.max_open = as_int(caps.get("max_open_positions"), 5) or 5
        capital = msg.get("capital") or {}
        self.cash = as_int(capital.get("lamports"), self.cash)

    def coin_for(self, mint, creator, when):
        coin = self.coins.get(mint)
        if coin is None:
            coin = Coin(mint, creator, when)
            self.coins[mint] = coin
        return coin

    def on_event(self, ev):
        kind = ev.get("event")
        mint = ev.get("mint")
        if not mint:
            return
        when = as_int(ev.get("block_time") or ev.get("timestamp"), self.now)
        if when > self.now:
            self.now = when
        if self.start_time is None and when:
            self.start_time = when

        if kind == "CreateEvent":
            coin = self.coin_for(mint, ev.get("creator") or ev.get("user"), when)
            coin.born = when
            self.update_reserves(coin, ev)
        elif kind == "TradeEvent":
            coin = self.coin_for(mint, ev.get("creator"), when)
            if coin.creator is None:
                coin.creator = ev.get("creator")
            coin.last_seen = when
            self.update_reserves(coin, ev)
            amount = as_int(ev.get("sol_amount") or ev.get("quote_amount"))
            user = ev.get("user")
            if ev.get("is_buy"):
                coin.buy_trades += 1
                if user:
                    coin.buyers.add(user)
                coin.flow.append((when, amount))
            else:
                coin.sell_trades += 1
                coin.flow.append((when, -amount))
                if user and coin.creator and user == coin.creator:
                    coin.creator_sold = True
        elif kind == "CompleteEvent":
            coin = self.coin_for(mint, None, when)
            coin.complete = True

    def update_reserves(self, coin, ev):
        v_sol = as_int(ev.get("virtual_quote_reserves")
                       or ev.get("virtual_sol_reserves"))
        v_tok = as_int(ev.get("virtual_token_reserves"))
        if v_sol > 0 and v_tok > 0:
            coin.price = v_sol / v_tok
        real = as_int(ev.get("real_quote_reserves")
                      or ev.get("real_sol_reserves"))
        if real:
            coin.real_reserve = real

    def on_mark(self, mark):
        mint = mark.get("mint")
        if not mint:
            return
        coin = self.coin_for(mint, None, self.now)
        self.update_reserves(coin, mark)

    def on_fill(self, fill):
        mint = fill.get("mint")
        side = fill.get("side")
        status = fill.get("status")
        client_id = fill.get("client_id")
        if side == "buy":
            self.pending_buys.pop(client_id, None)
            if status == "filled" and mint:
                quote = as_int(fill.get("quote_lamports"))
                tokens = as_int(fill.get("token_amount"))
                price = quote / tokens if tokens > 0 else 0.0
                if price <= 0:
                    coin = self.coins.get(mint)
                    price = coin.price if coin else LAUNCH_PRICE
                self.positions[mint] = Position(mint, price, self.now, quote)
        elif side == "sell":
            self.pending_sells.discard(mint)
            if status == "filled" and mint in self.positions:
                del self.positions[mint]
                self.round_trips += 1

    def on_account(self, account):
        if not account:
            return
        self.cash = as_int(account.get("cash_lamports"), self.cash)
        held = {}
        for pos in account.get("positions") or []:
            mint = pos.get("mint")
            tokens = as_int(pos.get("token_amount"))
            if mint and tokens > 0:
                held[mint] = tokens
        self.held_tokens = held
        # Drop local positions the account no longer shows (already sold).
        for mint in list(self.positions):
            if mint not in held and mint not in self.pending_sells:
                del self.positions[mint]

    # -- decisions ----------------------------------------------------------
    def relaxation_stage(self):
        """0 = strict, 1/2 = progressively looser filler entries."""
        if self.start_time is None:
            return 0
        elapsed = self.now - self.start_time
        banked = self.round_trips + len(self.positions)
        if elapsed > 13500 and banked < 20:
            return 2
        if elapsed > 9000 and banked < 16:
            return 1
        return 0

    def entry_candidate(self, coin, stage):
        if coin.traded or coin.complete or coin.creator_sold:
            return None
        if coin.mint in self.positions:
            return None
        age = self.now - coin.born
        mult = coin.price / LAUNCH_PRICE if coin.price > 0 else 0.0
        buy_flow, sell_flow = coin.recent_flow(self.now)

        if stage == 0:
            if age > MAX_AGE_SEC or age < 20:
                return None
            if not (MIN_REAL_RESERVE <= coin.real_reserve <= MAX_REAL_RESERVE):
                return None
            if len(coin.buyers) < MIN_UNIQUE_BUYERS:
                return None
            if coin.buy_trades < MIN_BUY_TRADES:
                return None
            if not (MIN_PRICE_MULT <= mult <= MAX_PRICE_MULT):
                return None
            if buy_flow < MIN_RECENT_BUY:
                return None
            if buy_flow < MIN_FLOW_RATIO * max(sell_flow, 1):
                return None
            size = min(TARGET_ORDER, int(coin.real_reserve * RESERVE_FRACTION))
            if size < MIN_ORDER:
                return None
            # Rank: fresh flow per unit of reserve, breadth of buyers.
            score = (buy_flow / max(coin.real_reserve, 1)) * len(coin.buyers)
            return score, size

        # Filler stages: still demand some life, but trade small.
        min_real = int(1.5 * LAMPORTS) if stage == 1 else int(0.8 * LAMPORTS)
        if coin.real_reserve < min_real or coin.real_reserve > MAX_REAL_RESERVE:
            return None
        if age > 3600:
            return None
        if len(coin.buyers) < (8 if stage == 1 else 5):
            return None
        if buy_flow <= sell_flow:
            return None
        size = min(FILLER_ORDER, int(coin.real_reserve * RESERVE_FRACTION))
        if size < int(0.012 * LAMPORTS):
            return None
        return buy_flow / max(coin.real_reserve, 1), size

    def exit_reason(self, pos):
        coin = self.coins.get(pos.mint)
        if coin is None or pos.entry_price <= 0:
            return None
        price = coin.price
        if price > pos.peak:
            pos.peak = price
        change = price / pos.entry_price - 1.0
        if coin.creator_sold:
            return "creator_sold"
        if coin.complete:
            return "complete"
        if change >= TAKE_PROFIT:
            return "take_profit"
        if change <= STOP_LOSS:
            return "stop_loss"
        peak_change = pos.peak / pos.entry_price - 1.0
        if peak_change >= TRAIL_ARM and price <= pos.peak * (1.0 - TRAIL_DROP):
            return "trailing"
        if self.now - pos.entry_time >= TIME_STOP_SEC:
            return "time_stop"
        return None

    def decide(self):
        orders = []

        # Exits first: freeing a slot matters more than a new entry.
        for mint in sorted(self.positions):
            if mint in self.pending_sells:
                continue
            pos = self.positions[mint]
            if self.exit_reason(pos) is None:
                continue
            tokens = getattr(self, "held_tokens", {}).get(mint, 0)
            if tokens <= 0:
                continue
            self.counter += 1
            orders.append({
                "side": "sell",
                "client_id": "s%d" % self.counter,
                "mint": mint,
                "token_amount": str(tokens),
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            self.pending_sells.add(mint)

        open_count = len(self.positions) + len(self.pending_buys)
        slots = self.max_open - open_count
        if slots <= 0:
            return orders[:16]

        stage = self.relaxation_stage()
        candidates = []
        for coin in self.coins.values():
            found = self.entry_candidate(coin, stage)
            if found is not None:
                candidates.append((found[0], coin.mint, found[1]))
        # Deterministic order: score desc, then mint asc.
        candidates.sort(key=lambda item: (-item[0], item[1]))

        for _, mint, size in candidates[:slots]:
            if size > self.cash - int(0.01 * LAMPORTS):
                size = self.cash - int(0.01 * LAMPORTS)
            if size < int(0.012 * LAMPORTS):
                continue
            self.counter += 1
            client_id = "b%d" % self.counter
            orders.append({
                "side": "buy",
                "client_id": client_id,
                "mint": mint,
                "quote_lamports": str(size),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            self.pending_buys[client_id] = mint
            self.coins[mint].traded = True
            self.cash -= size

        return orders[:16]

    def prune(self):
        # Forget dead coins we never traded so memory stays bounded.
        if len(self.coins) < 4000:
            return
        stale = [m for m, c in self.coins.items()
                 if not c.traded and m not in self.positions
                 and self.now - c.last_seen > 1800]
        for mint in stale:
            del self.coins[mint]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            bot.on_hello(msg)
        elif kind == "batch":
            for ev in msg.get("events") or []:
                bot.on_event(ev)
            for mark in msg.get("marks") or []:
                bot.on_mark(mark)
            for fill in msg.get("fills") or []:
                bot.on_fill(fill)
            bot.on_account(msg.get("account"))
            orders = bot.decide()
            bot.prune()
            out.write(json.dumps(
                {"type": "reply", "seq": msg.get("seq", 0), "orders": orders},
                separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
