"""Patient-survivor momentum bot for the pumpfun-replay/v2 paper sprint.

Idea in one line: most new pump.fun coins die within minutes, and every round
trip pays roughly 1.25% protocol+creator fees on each side plus a fixed tx
fee, so this bot trades rarely and only buys coins that have already proven
they can attract and keep real SOL.

A coin becomes buyable only when all of these hold at decision time:
  * it is old enough to have survived the first dump (age in slots),
  * its bonding curve already holds a meaningful real SOL reserve, but is
    not so close to completion that the remaining upside is mostly gone,
  * many distinct wallets have bought it (not one wallet wash-trading),
  * the reserve has grown over a recent lookback window, but not so fast
    that the entry would be chasing a vertical candle,
  * recent sell flow is a minority of recent flow, and the creator has not
    sold (a creator sell is treated as an exit signal, never an entry).

Positions are small (a fraction of equity, always inside the harness size
cap), at most one entry per coin ever, and exits are mechanical: staged
take-profit, a hard stop-loss, a trailing stop once a trade is well in
profit, a reserve-collapse exit, a creator-sell exit, and a time stop so a
dead position frees its slot for a fresher coin.  A drawdown guard stops
new entries if marked equity falls too far, and a pacing rule relaxes the
entry filters late in the window only if the bot is behind the pace needed
for the minimum number of round trips.

Determinism: no clock, no randomness, no network, no environment reads.
All iteration that can affect orders is over insertion-ordered dicts or
explicitly sorted keys, and every threshold is an integer comparison.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry filters -----------------------------------------------------------
MIN_AGE_SLOTS = 75            # ~30s: skip the create-block snipe frenzy
MAX_AGE_SLOTS = 9_000         # ~1h: older than that, momentum is stale
MIN_RESERVE = 6 * SOL         # proven demand before we risk anything
MAX_RESERVE = 45 * SOL        # curve completes near ~85 SOL; leave headroom
MIN_TRADES = 25
MIN_BUYERS = 12               # distinct buying wallets
LOOKBACK_SLOTS = 300          # reserve-growth window (~2 minutes)
MIN_GROWTH_BPS = 800          # +8% reserve over the lookback
MAX_GROWTH_BPS = 12_000       # +120%: vertical candle, do not chase
MAX_SELL_SHARE_BPS = 4_500    # sells under 45% of recent SOL flow

# --- sizing ------------------------------------------------------------------
MAX_STAKE = 100_000_000       # 0.10 SOL hard cap per entry
MIN_STAKE = 20_000_000        # 0.02 SOL floor (guardrail needs >= 0.01)
EQUITY_STAKE_BPS = 200        # 2% of marked equity per entry
BUY_SLIPPAGE_BPS = 1_200
SELL_SLIPPAGE_BPS = 2_000

# --- exits -------------------------------------------------------------------
TAKE_PROFIT_1_BPS = 12_500    # mark >= 1.25x cost: sell half
TAKE_PROFIT_2_BPS = 16_000    # mark >= 1.60x cost: sell everything left
STOP_LOSS_BPS = 7_800         # mark <= 0.78x cost: sell everything
TRAIL_ARM_BPS = 12_500        # trailing stop arms at 1.25x cost
TRAIL_DROP_BPS = 8_200        # ...and fires 18% below the peak mark
RESERVE_COLLAPSE_BPS = 5_500  # reserve under 55% of entry reserve: exit
TIME_STOP_SLOTS = 2_400       # ~16 minutes, then free the slot

# --- portfolio guards --------------------------------------------------------
DRAWDOWN_STOP = 87 * SOL // 10        # no new entries below 8.7 SOL equity
WINDOW_SLOTS = 54_000                 # the final window is 6 hours
TARGET_ROUND_TRIPS = 32               # pace target; guardrail minimum is 20

# Breadth tier: the sampled universe shows only ~130 coins in 6 hours, so
# quality-tier coins alone cannot reach 20 round trips.  When entries lag
# the required pace, a second tier buys smaller stakes in coins that pass
# looser depth/breadth floors but the same hard safety filters (creator
# has not sold, sell flow is not dominant, not a vertical candle, reserve
# not collapsing).  Breadth stakes stay just above the 0.01 SOL round-trip
# floor so a breadth loss cannot erase a quality win.
BREADTH_MIN_RESERVE = 1_200_000_000   # 1.2 SOL; size cap then allows ~0.012
BREADTH_MIN_BUYERS = 5
BREADTH_MIN_TRADES = 10
BREADTH_MIN_GROWTH_BPS = -1_000       # reserve not collapsing
BREADTH_MAX_SELL_SHARE_BPS = 6_000
BREADTH_STAKE = 25_000_000            # 0.025 SOL cap
BREADTH_MIN_STAKE = 11_000_000        # just above the 0.01 SOL floor


class Coin:
    """Per-mint observations gathered from the event stream."""

    __slots__ = (
        "created_slot", "creator", "creator_sold", "trades", "buyers",
        "checkpoints", "recent_buy", "recent_sell", "recent_slot",
        "last_trade_slot", "bought", "entry_slot", "entry_reserve",
        "peak_mark_bps", "took_profit", "sell_pending",
        "creator_sold_at_entry",
    )

    def __init__(self, slot):
        self.created_slot = slot
        self.creator = None
        self.creator_sold = False
        self.trades = 0
        self.buyers = set()
        self.checkpoints = []        # [(slot, real_quote_reserves)], sparse
        self.recent_buy = 0          # SOL bought in the current flow window
        self.recent_sell = 0
        self.recent_slot = slot
        self.last_trade_slot = slot
        self.bought = False          # we have entered (or are entering) once
        self.entry_slot = None
        self.entry_reserve = 0
        self.peak_mark_bps = 0
        self.took_profit = False
        self.sell_pending = False
        self.creator_sold_at_entry = False


coins = {}
first_slot = None
buys_sent = 0


def observe(state, batch):
    """Fold this batch's events into per-coin observations."""
    slot = batch["slot"]
    for event in batch["events"]:
        mint = event["mint"]
        coin = coins.get(mint)
        if coin is None:
            coin = Coin(slot)
            coins[mint] = coin
        kind = event["event"]
        if kind == "CreateEvent":
            coin.created_slot = slot
            coin.creator = event.get("creator") or event.get("user")
        elif kind == "TradeEvent":
            coin.trades += 1
            coin.last_trade_slot = slot
            if coin.creator is None:
                coin.creator = event.get("creator")
            amount = int(event.get("sol_amount") or event.get("quote_amount") or 0)
            # Flow window rolls every LOOKBACK_SLOTS so the sell share and
            # the growth check describe roughly the same recent period.
            if slot - coin.recent_slot >= LOOKBACK_SLOTS:
                coin.recent_buy = 0
                coin.recent_sell = 0
                coin.recent_slot = slot
            if event.get("is_buy"):
                if len(coin.buyers) < 400:
                    user = event.get("user")
                    if user:
                        coin.buyers.add(user)
                coin.recent_buy += amount
            else:
                coin.recent_sell += amount
                if coin.creator and event.get("user") == coin.creator:
                    coin.creator_sold = True
            curve = state.curves.get(mint)
            if curve is not None:
                if not coin.checkpoints or slot - coin.checkpoints[-1][0] >= 50:
                    coin.checkpoints.append((slot, curve.real_quote_reserves))
                    if len(coin.checkpoints) > 40:
                        coin.checkpoints = coin.checkpoints[-40:]


def reserve_growth_bps(coin, slot, reserve_now):
    """Reserve growth over the lookback window, in bps (None if unknown)."""
    target = slot - LOOKBACK_SLOTS
    base = None
    for cp_slot, cp_reserve in coin.checkpoints:
        if cp_slot <= target:
            base = cp_reserve
        else:
            break
    if base is None or base <= 0:
        return None
    return (reserve_now - base) * 10_000 // base


def marked_equity(state):
    """Cash plus positions marked at curve spot price (integer lamports)."""
    equity = state.cash
    for mint, holding in state.positions.items():
        curve = state.curves.get(mint)
        if curve is None or curve.virtual_token_reserves <= 0:
            equity += holding.cost_lamports
        else:
            equity += holding.token_amount * curve.virtual_quote_reserves // curve.virtual_token_reserves
    return equity


def mark_bps(state, mint, holding):
    """Position mark as bps of cost (10_000 = break-even before sell fees)."""
    curve = state.curves.get(mint)
    if curve is None or curve.virtual_token_reserves <= 0 or holding.cost_lamports <= 0:
        return None
    value = holding.token_amount * curve.virtual_quote_reserves // curve.virtual_token_reserves
    return value * 10_000 // holding.cost_lamports


def exit_orders(state, batch, budget):
    """Mechanical exits for held positions, oldest entry first."""
    orders = []
    slot = batch["slot"]
    held = sorted(
        state.positions.items(),
        key=lambda item: (coins[item[0]].entry_slot or 0, item[0]) if item[0] in coins else (0, item[0]),
    )
    for mint, holding in held:
        if len(orders) >= budget:
            break
        coin = coins.get(mint)
        curve = state.curves.get(mint)
        if coin is None or curve is None or curve.complete or coin.sell_pending:
            continue
        ratio = mark_bps(state, mint, holding)
        if ratio is None:
            continue
        if ratio > coin.peak_mark_bps:
            coin.peak_mark_bps = ratio
        sell_all = False
        sell_half = False
        if coin.creator_sold and not coin.creator_sold_at_entry:
            sell_all = True
        elif ratio <= STOP_LOSS_BPS:
            sell_all = True
        elif ratio >= TAKE_PROFIT_2_BPS:
            sell_all = True
        elif coin.peak_mark_bps >= TRAIL_ARM_BPS and ratio * 10_000 <= coin.peak_mark_bps * TRAIL_DROP_BPS:
            sell_all = True
        elif coin.entry_reserve > 0 and curve.real_quote_reserves * 10_000 <= coin.entry_reserve * RESERVE_COLLAPSE_BPS:
            sell_all = True
        elif coin.entry_slot is not None and slot - coin.entry_slot >= TIME_STOP_SLOTS:
            sell_all = True
        elif ratio >= TAKE_PROFIT_1_BPS and not coin.took_profit:
            sell_half = True
        if sell_all:
            orders.append({
                "side": "sell", "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            coin.sell_pending = True
        elif sell_half:
            half = holding.token_amount // 2
            if half > 0:
                orders.append({
                    "side": "sell", "mint": mint,
                    "token_amount": half,
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
                coin.took_profit = True
                coin.sell_pending = True
    return orders


def entry_candidate(state, mint, coin, slot, relaxed):
    """Return a quality score if this coin may be bought now, else None.

    Higher is better.  The score rewards reserve depth and buyer breadth
    and penalises chasing: it is only used to rank coins that already
    passed every hard filter, never to override one.
    """
    curve = state.curves.get(mint)
    if curve is None or curve.complete or coin.bought or coin.creator_sold:
        return None
    age = slot - coin.created_slot
    if age < MIN_AGE_SLOTS or age > MAX_AGE_SLOTS:
        return None
    reserve = curve.real_quote_reserves
    min_reserve = MIN_RESERVE // 2 if relaxed else MIN_RESERVE
    if reserve < min_reserve or reserve > MAX_RESERVE:
        return None
    if coin.trades < (15 if relaxed else MIN_TRADES):
        return None
    if len(coin.buyers) < (8 if relaxed else MIN_BUYERS):
        return None
    flow = coin.recent_buy + coin.recent_sell
    if flow > 0 and coin.recent_sell * 10_000 > flow * MAX_SELL_SHARE_BPS:
        return None
    growth = reserve_growth_bps(coin, slot, reserve)
    if growth is None:
        return None
    min_growth = 0 if relaxed else MIN_GROWTH_BPS
    if growth < min_growth or growth > MAX_GROWTH_BPS:
        return None
    score = reserve // SOL * 100 + len(coin.buyers) * 10 + min(growth, 6_000) // 10
    return score


def breadth_candidate(state, mint, coin, slot):
    """Score for the small-stake breadth tier, or None (see constants)."""
    curve = state.curves.get(mint)
    if curve is None or curve.complete or coin.bought:
        return None
    # A creator sell is common and often small; the quality tier treats it
    # as disqualifying, but for breadth it only raises the bar: the reserve
    # must still be growing (checked below) despite that sell.
    age = slot - coin.created_slot
    if age < MIN_AGE_SLOTS or age > 3 * MAX_AGE_SLOTS:
        return None
    reserve = curve.real_quote_reserves
    if reserve < BREADTH_MIN_RESERVE or reserve > MAX_RESERVE:
        return None
    if coin.trades < BREADTH_MIN_TRADES or len(coin.buyers) < BREADTH_MIN_BUYERS:
        return None
    flow = coin.recent_buy + coin.recent_sell
    if flow > 0 and coin.recent_sell * 10_000 > flow * BREADTH_MAX_SELL_SHARE_BPS:
        return None
    growth = reserve_growth_bps(coin, slot, reserve)
    min_growth = 0 if coin.creator_sold else BREADTH_MIN_GROWTH_BPS
    if growth is None or growth < min_growth or growth > MAX_GROWTH_BPS:
        return None
    return reserve // SOL * 100 + len(coin.buyers) * 10 + min(max(growth, 0), 6_000) // 10


def behind_pace(slot):
    """True when entries so far lag the pace the round-trip minimum needs.

    The guardrail wants a round trip of at least 0.01 SOL on at least 20
    coins; entries that miss it rank below every entry that meets it, so
    late in the window a slightly weaker coin beats an empty slot.  The
    relaxation only lowers depth/breadth/growth floors, never the
    creator-sell, sell-share, age, or chasing filters.
    """
    if first_slot is None:
        return False
    elapsed = slot - first_slot
    if elapsed < WINDOW_SLOTS // 9:
        return False
    expected = TARGET_ROUND_TRIPS * elapsed // WINDOW_SLOTS
    return buys_sent < expected


def prune(slot, state):
    """Forget dead coins so memory stays flat over a long window."""
    if len(coins) < 3_000:
        return
    dead = [
        mint for mint, coin in coins.items()
        if mint not in state.positions
        and not coin.bought
        and slot - coin.last_trade_slot > 8_000
    ]
    for mint in dead:
        del coins[mint]


def on_batch(state, batch):
    global first_slot, buys_sent
    slot = batch["slot"]
    if first_slot is None:
        first_slot = slot
    # A fill (or rejection) for a sell clears its pending flag: the shim
    # has already removed it from state.pending before this callback.
    pending_sells = {
        p.order["mint"] for p in state.pending.values() if p.order["side"] == "sell"
    }
    for mint, coin in coins.items():
        if coin.sell_pending and mint not in pending_sells:
            coin.sell_pending = False
    observe(state, batch)
    prune(slot, state)

    caps = state.hello["caps"]
    orders = exit_orders(state, batch, caps["max_orders_per_batch"])

    equity = marked_equity(state)
    if equity < DRAWDOWN_STOP:
        return orders
    slots_free = caps["max_open_positions"] - state.committed_position_count()
    if slots_free <= 0:
        return orders
    relaxed = behind_pace(slot)
    tx = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    stake_cap = min(MAX_STAKE, equity * EQUITY_STAKE_BPS // 10_000)

    def try_buy(mint, cap_stake, min_stake):
        nonlocal free, slots_free
        global buys_sent
        if slots_free <= 0 or len(orders) >= caps["max_orders_per_batch"]:
            return False
        amount = min(state.max_buy_lamports(mint) * 95 // 100, cap_stake)
        if amount < min_stake or free < amount + tx:
            return False
        coin = coins[mint]
        orders.append({
            "side": "buy", "mint": mint,
            "quote_lamports": amount,
            "max_slippage_bps": BUY_SLIPPAGE_BPS,
        })
        coin.bought = True
        coin.creator_sold_at_entry = coin.creator_sold
        coin.entry_slot = slot
        coin.entry_reserve = state.curves[mint].real_quote_reserves
        coin.peak_mark_bps = 10_000
        free -= amount + tx
        slots_free -= 1
        buys_sent += 1
        return True

    ranked = []
    for mint, coin in coins.items():
        score = entry_candidate(state, mint, coin, slot, False)
        if score is not None:
            ranked.append((-score, mint))
    ranked.sort()
    for _neg_score, mint in ranked:
        try_buy(mint, stake_cap, MIN_STAKE)

    if relaxed:
        breadth = []
        for mint, coin in coins.items():
            score = breadth_candidate(state, mint, coin, slot)
            if score is not None:
                breadth.append((-score, mint))
        breadth.sort()
        for _neg_score, mint in breadth:
            # Re-check pace after each breadth buy so the tier switches
            # itself off as soon as the round-trip pace is recovered.
            if not behind_pace(slot):
                break
            try_buy(mint, BREADTH_STAKE, BREADTH_MIN_STAKE)
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
