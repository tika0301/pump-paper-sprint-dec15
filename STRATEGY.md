# Strategy: patient-survivor momentum

## Why this shape

- **Fees punish activity.** Each side pays ~1.25% (protocol + creator)
  plus a fixed tx fee, and a rejected order still pays. A round trip
  starts roughly 2.5% underwater before price moves, so the bot trades
  rarely, in small size, and never re-enters a coin.
- **Most new coins die immediately.** Buying at creation means competing
  with snipers and absorbing the first dump. This bot waits until a coin
  has *proven* demand: real SOL reserve on the curve, many distinct
  buyers, and reserve growth over a recent lookback — while refusing
  vertical candles (growth cap) and coins already near curve completion
  (reserve cap), where remaining upside is thin.
- **Creator behaviour is a hard signal.** A creator sell blocks entry
  forever and exits a held position at the next batch.
- **Exits are mechanical, not hopeful.** Half off at +25% mark, all off
  at +60%, hard stop at -22%, trailing stop armed at +25% and fired
  18% below the peak, reserve-collapse exit, and a ~16-minute time stop
  so slots recycle into fresher coins.
- **Guardrails are respected by construction.** Stake is capped at 2% of
  marked equity and 0.10 SOL, always inside the harness size cap
  (1% of real reserve) and at least 0.02 SOL, so each entry can count
  toward the 20-coin round-trip minimum. A pacing rule relaxes only the
  depth/breadth/growth floors late in the 6-hour window if entries lag
  the pace that minimum needs. New entries stop if marked equity falls
  below 8.7 SOL, far above the 50% max-drawdown guardrail.

## Determinism

No clock, randomness, network, or environment reads. Integer arithmetic
only; iteration order is insertion order or explicitly sorted. Two runs
on the same stream produce byte-identical replies.

## Known limits

- Marks use curve spot price; a real sell also pays fees and moves the
  curve, so realised exits are worse than marks suggest — thresholds
  include headroom for that.
- Buyer breadth counts distinct `user` wallets in the event stream; it
  cannot detect coordinated wallets.
- The pacing rule assumes a ~6-hour window (54,000 slots); on a longer
  dev window it simply stays relaxed once behind pace.
