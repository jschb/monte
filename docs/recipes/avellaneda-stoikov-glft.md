# Avellaneda-Stoikov and GLFT Market Making

Avellaneda-Stoikov (2008) and Guéant-Lehalle-Fernandez-Tapia (GLFT, 2013) are
the best-known models of market making. Both answer two questions: how far from
fair value to quote, and how much to **skew** the quotes against the
inventory. This recipe runs both on Monte's bundled market data.

![PnL and position over the 15-minute test. All three strategies end between $3.46 and $4.09. The fixed spread's PnL moves with an inventory between 5 orders long and 6 short, while Avellaneda-Stoikov and GLFT stay within about 2 orders of flat.](../assets/avellaneda-stoikov-pnl.png)

## Contents

- [Run It](#run-it)
- [The Formulas](#the-formulas)
- [Estimate the Market](#estimate-the-market)
- [From Formula to Quoter](#from-formula-to-quoter)
- [Read the Results](#read-the-results)
- [What the Models Leave Out](#what-the-models-leave-out)
- [Papers](#papers)

## Run It

```sh
python3 examples/avellaneda_stoikov.py
```

[`examples/avellaneda_stoikov.py`](../../examples/avellaneda_stoikov.py) needs
no server, API key or extra Python package. It estimates the market on 15
minutes of Coinbase MON-USD, then simulates both models on the next 15.

[`examples/avellaneda_stoikov.ipynb`](../../examples/avellaneda_stoikov.ipynb)
goes through the same steps with charts, and shows them on GitHub without running
it. To run it, install the `research` extra: `pip install -e ".[research]"`.

## The Formulas

| Symbol | Meaning | In the example |
| --- | --- | --- |
| `sigma` | Volatility, in bps per square root of a second | 4.65, estimated |
| `A`, `k` | A quote `d` bps from the midpoint fills `A * exp(-k * d)` times a second | 0.432 and 0.261, estimated |
| `gamma` | Your risk aversion. Higher skews the quotes more. | 0.01, your choice |
| `T` | Seconds to the closing time, only in Avellaneda-Stoikov | 10, your choice |
| `q` | Your inventory in orders, negative when short | |

Both models give the same shape, and differ only in `skew`:

```text
edge = ln(1 + gamma / k) / gamma + skew / 2

bid distance = edge + skew * q
ask distance = edge - skew * q

Avellaneda-Stoikov:  skew = gamma * sigma^2 * T
GLFT:                skew = sigma * sqrt(gamma / (2 * k * A) * (1 + gamma / k)^(1 + k / gamma))
```

- **Long, both quotes move down:** the bid is less likely to buy more, and the
  ask is more likely to sell. Short is the reverse.
- **Avellaneda-Stoikov plans for a closing time.** A market that never closes
  has none, so the example keeps `T` fixed. The result depends heavily on it:
  try `--horizon-s 60`.
- **GLFT needs no closing time.** Its skew follows from how often quotes fill,
  so it suits markets that trade around the clock. This is the paper's
  approximation. In this example it is within 0.2 bps of the exact answer up to 1
  order of inventory, and skews about 1 bp too much at 5.

## Estimate the Market

[Signal sampling](../core-workflow/signal-sampling.md) records the midpoint
every second and the highest and lowest trade in between.

- **`sigma`** is the standard deviation of one-second returns.
- **`A` and `k`** come from how often trades reached 1 bp, 2 bps and so on beyond
  the midpoint, up to 15. The logs of those rates fall close to a straight line,
  as the models assume. Its slope is `-k`, and `A` is where it meets zero.

**Check that line on your own market.** Where one tick is most of the spread, the
rates fall in steps instead, and `k` means little.

## From Formula to Quoter

A [Quoter](../concepts/actors/quoter.md) already has this shape: an edge, and a
[skew](../concepts/actors/README.md#edge-and-position-skew) that grows with the
inventory. For a limit of `N` orders:

```python
Quoter(
    baseline_edge_bps=edge,
    prop_skew_entry=skew * N / edge,
    prop_skew_exit=skew * N / edge,
    iterations_widen=N,
    iterations_max=N,
    ...
)
```

Each order then sits at the formula's price, rounded outward to the tick. The
match is exact for fixed estimates. If you make
[`baseline_edge_bps` follow volatility](../concepts/strategies/config.md#an-edge-that-follows-volatility),
the skew grows in proportion to the whole edge, not as the formula says.

## Read the Results

```text
                      PnL $   spread PnL   inventory PnL   max DD $   PnL vol $   t-stat   volume $   fills   avg inv   max inv   breakeven fee
-----------------------------------------------------------------------------------------------------------------------------------------------
fixed_spread           3.46         4.18           -0.72       2.70        3.55      1.0     11,238     711       2.5       6.0             3.1
avellaneda_stoikov     3.79         3.93           -0.14       0.37        1.23      3.1     11,398     709       0.5       1.8             3.3
glft                   4.09         4.01            0.07       0.47        1.41      2.9     12,005     742       0.7       2.1             3.4
glft_live_vol          3.90         3.91           -0.01       0.46        1.33      2.9     11,865     739       0.7       2.2             3.3
```

`fixed_spread` quotes as wide as GLFT does when flat, but has no skew.
`glft_live_vol` lets the width follow the last two minutes' volatility.

| Column | Meaning |
| --- | --- |
| `spread PnL` | What fills earned against the midpoint at that moment |
| `inventory PnL` | What later price moves made on the inventory. With `spread PnL`, it adds up to PnL. |
| `max DD` | Maximum drawdown: the largest fall from the highest PnL so far |
| `PnL vol` | PnL volatility: the standard deviation of the total PnL, from one-minute changes scaled by the square root of time |
| `t-stat` | PnL over its volatility. Below about 2, the PnL isn't distinguishable from zero. |
| `avg inv`, `max inv` | The size of the inventory in orders, on average and at most |
| `breakeven fee` | The maker fee, in bps, that would use up all the PnL |

- **The skew cut the risk, not the PnL.** Maximum drawdown fell by more than 80% for about
  the same PnL and number of fills.
- **The fixed spread's PnL isn't statistically significant.** Its t-stat is 1.0.
  GLFT's is 2.9. The t-stat assumes that one minute's PnL says nothing about the
  next, and 15 minutes is a small sample either way.
- **A negative distance is on the far side of fair value.** With a large inventory,
  the models accept a worse price to get rid of it. The orders stay post-only, so
  they never take.

### Risk aversion

The script then runs GLFT at six values of `gamma`, each against a fixed spread
of the same width:

![PnL against maximum drawdown for six risk aversions. GLFT's drawdowns are $0.37 to $0.82, and the fixed spread's $1.74 to $2.92. PnL is $3 to $5 for both.](../assets/avellaneda-stoikov-risk.png)

- **GLFT's maximum drawdown is smaller at every `gamma`.** Higher values keep less
  inventory.
- **PnL alone would mislead.** At `gamma = 0.02` the fixed spread makes more,
  $5.10 against $3.92, with almost five times the drawdown. At the next width it
  makes $3.02.

## What the Models Leave Out

**This shows how the models work, not that they make money.** The test is 15
minutes of one market, and the PnL is about 3.5 bps of the volume traded.

- **Fees.** The example sets them to zero. Coinbase's entry tier charges makers
  far more than 3.5 bps, so the same quotes would lose there.
- **What the market does next.** Both models assume a fill says nothing about the
  next price move. Often it does, so look at
  [fill markouts](../core-workflow/build-a-strategy.md#fill-markouts-in-simulations).
- **A better fair value.** The models quote around the midpoint. A
  [fitted valuation](../core-workflow/fitting-a-model.md) can replace it without
  changing anything else.
- **Changing conditions.** `sigma`, `A` and `k` move through the day, so estimate
  them again regularly.
- **Queues, ticks and delays.** The simulator models them, but the formulas don't.

## Papers

- M. Avellaneda and S. Stoikov, "High-frequency trading in a limit order book",
  *Quantitative Finance* 8(3), 2008.
- O. Guéant, C.-A. Lehalle and J. Fernandez-Tapia, "Dealing with the inventory
  risk: a solution to the market making problem", *Mathematics and Financial
  Economics* 7(4), 2013.
