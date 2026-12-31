"""Avellaneda-Stoikov and GLFT market making on the bundled market data.

Both models say how far from fair value to quote, and how much to skew the
quotes against the inventory. This script:

1. Estimates what the models need from 15 minutes of Coinbase MON-USD: the
   volatility, and how fast fills become rarer further from the midpoint.
2. Turns each model's formula into the settings of a Monte `Quoter`.
3. Simulates both over the next 15 minutes, against a fixed spread that ignores
   its inventory, and a GLFT whose width follows live volatility.
4. Sweeps the risk aversion, to compare PnL and risk at each level.

The simulation charges no fees, to show the models themselves.
docs/recipes/avellaneda-stoikov-glft.md explains the formulas and the results,
and examples/avellaneda_stoikov.ipynb charts them.

Usage:
    python3 examples/avellaneda_stoikov.py
    python3 examples/avellaneda_stoikov.py --gamma 0.02 --horizon-s 20

Papers:
    Avellaneda and Stoikov (2008), "High-frequency trading in a limit order
    book", Quantitative Finance 8(3).
    Gueant, Lehalle and Fernandez-Tapia (2013), "Dealing with the inventory
    risk: a solution to the market making problem", Mathematics and Financial
    Economics 7(4).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import json
import math
from pathlib import Path
import statistics
import sys
import tempfile

# Before the `monte` imports, so an old interpreter gets this message instead
# of an error from newer syntax. macOS's own python3 is 3.9.
if sys.version_info < (3, 10):
    raise SystemExit(
        f"monte needs Python 3.10 or newer; this is {sys.version.split()[0]}. "
        "Re-run with a newer one, such as `python3.12 examples/avellaneda_stoikov.py`."
    )

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from monte._release_binaries import run_example
from monte.signal_sampling import (
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import (
    EMA,
    Constant,
    Expression,
    Midpoint,
    Signal,
    TimeClock,
    TimeLag,
    TradePacketAccumulatorImpulse,
)
from monte.strategy import (
    ConstantReceive,
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
)

MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"
INSTRUMENT = "COINBASE.MONUSD"
TICK_SIZE = 0.000001
# Estimate on 14:45:10-15:00 UTC on 2026-12-04, then simulate 15:00-15:14:59.
TRAIN_START_NS = 1_796_395_510_000_000_000
TRAIN_END_NS = 1_796_396_400_000_000_000
TEST_INIT_NS = 1_796_396_340_000_000_000
TEST_END_NS = 1_796_397_299_000_000_000

ORDER_QUANTITY = 10_000  # MON, about $80 here
GAMMAS = (0.001, 0.002, 0.005, 0.01, 0.02, 0.05)
MAX_ORDERS = 5  # stop adding to a position of this many orders
DEPTHS_BPS = tuple(range(1, 16))
SECOND_NS = 1_000_000_000
MIN_FILLS = 5  # leave out depths reached fewer times than this


@dataclass(frozen=True)
class Market:
    """What the models need to know. Prices are in bps of the midpoint."""

    sigma: float  # volatility, bps per square root of a second
    a: float  # fills per second on one side for a quote at the midpoint
    k: float  # how fast fills drop per bp: fills at depth d are a * exp(-k * d)


@dataclass(frozen=True)
class Quotes:
    """Each side's distance from fair value: `edge` when flat, and `skew` more
    per order of inventory on the side that adds to it, less on the other."""

    edge: float
    skew: float

    def distances(self, inventory: float) -> tuple[float, float]:
        """Bid and ask distance in bps; `inventory` is negative when short."""
        return self.edge + self.skew * inventory, self.edge - self.skew * inventory

    def quoter_settings(self) -> dict[str, float]:
        """The Quoter's edge and its skew, a share of the edge at `MAX_ORDERS`."""
        share = self.skew * MAX_ORDERS / self.edge
        return {
            "baseline_edge_bps": self.edge,
            "prop_skew_entry": share,
            "prop_skew_exit": share,
        }


def avellaneda_stoikov(market: Market, gamma: float, horizon_s: float) -> Quotes:
    """The 2008 model. It trades until a closing time, `horizon_s` away. A market
    that never closes has none, so here the horizon always stays that far."""
    skew = gamma * market.sigma**2 * horizon_s
    return Quotes(edge=math.log(1 + gamma / market.k) / gamma + skew / 2, skew=skew)


def glft(market: Market, gamma: float) -> Quotes:
    """Gueant-Lehalle-Fernandez-Tapia, far from any closing time: the skew
    follows from how often quotes fill instead of from a horizon."""
    k = market.k
    skew = market.sigma * math.sqrt(gamma / (2 * k * market.a) * (1 + gamma / k) ** (1 + k / gamma))
    return Quotes(edge=math.log(1 + gamma / k) / gamma + skew / 2, skew=skew)


def live_volatility_edge(market: Market, quotes: Quotes) -> Signal:
    """The edge of `quotes` with the last minutes' volatility in place of the
    estimated one. The skew keeps its share of the edge."""
    mid = Midpoint(INSTRUMENT)
    change = Expression("10000 * (s0 / s1 - 1)", [mid, TimeLag(mid, 1)])
    mean_square = EMA(Expression("s0 * s0", [change]), TimeClock(1), Constant(120))
    # Half the skew is the part of the edge that grows with volatility.
    calm, per_sigma = quotes.edge - quotes.skew / 2, quotes.skew / 2 / market.sigma
    return Expression(f"{calm!r} + {per_sigma!r} * sqrt(s0)", [mean_square])


def sample_market(
    path: Path, start_ns: int = TRAIN_START_NS, end_ns: int = TRAIN_END_NS
) -> tuple[list[float], list[float]]:
    """The midpoint each second, and how far in bps trades then went beyond it on
    each side before the next second."""
    mid, clock = Midpoint(INSTRUMENT), ClockSampler(1_000)
    signals = [
        mid,
        TradePacketAccumulatorImpulse(INSTRUMENT, "max_price"),
        TradePacketAccumulatorImpulse(INSTRUMENT, "min_price"),
    ]
    SignalSampling.run(
        SignalSamplingSpec(
            signals=signals,
            output_signals=signals,
            samplers=[clock, TradeSampler(INSTRUMENT)],
            start_ts=start_ns,
            end_ts=end_ns,
            output_path=path,
        ),
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    mids: list[float] = []
    reached: list[float] = []
    with path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            high, low = row["trade_packet_max_price"], row["trade_packet_min_price"]
            if row[clock.id] == "1":
                mids.append(float(row[mid.id]))
                reached += [0.0, 0.0]
            elif high and low and mids:
                reached[-2] = max(reached[-2], (float(high) / mids[-1] - 1) * 10_000)
                reached[-1] = max(reached[-1], (1 - float(low) / mids[-1]) * 10_000)
    return mids, reached


def fill_rates(reached: Sequence[float]) -> dict[int, float]:
    """How often a second trades at least each depth in bps, as fills per second."""
    rates = {}
    for depth in DEPTHS_BPS:
        count = sum(distance >= depth for distance in reached)
        if MIN_FILLS <= count < len(reached):
            # The rate that makes this share of seconds have a fill.
            rates[depth] = -math.log(1 - count / len(reached))
    return rates


def estimate_market(mids: Sequence[float], reached: Sequence[float]) -> Market:
    """Volatility from one-second returns; `a` and `k` from a line through the
    log of how often trades reached each depth."""
    returns = [10_000 * math.log(after / before) for before, after in zip(mids, mids[1:])]
    rates = fill_rates(reached)
    slope, intercept = statistics.linear_regression(list(rates), [math.log(rate) for rate in rates.values()])
    return Market(sigma=statistics.stdev(returns), a=math.exp(intercept), k=-slope)


def make_strategy(quotes: Quotes, edge: Signal | None = None) -> Strategy:
    """A Quoter with `quotes`, or with `edge` in place of its fixed edge."""
    mid = Midpoint(INSTRUMENT)
    settings: dict[str, float | Signal] = {**quotes.quoter_settings()}
    if edge is not None:
        settings["baseline_edge_bps"] = edge
    return Strategy(
        actors=[
            Quoter(
                instrument=INSTRUMENT,
                valuation=mid,
                quantity=ORDER_QUANTITY,
                iterations_widen=MAX_ORDERS,
                iterations_max=MAX_ORDERS,
                prop_maintain=0.1,
                price_change_mode="cancel_and_submit",
                post_only=True,
                **settings,
            )
        ],
        pnl_mark_signal=mid,
        pnl_monitor_params={"drawdown_reduce": 50, "drawdown_shutdown": 100},
    )


@dataclass(frozen=True)
class Result:
    """One simulated strategy. The lists have one value per second of the test."""

    pnl: list[float]  # dollars so far, marked at the midpoint
    inventory: list[float]  # in orders, negative when short
    fills: int
    volume: float  # dollars traded
    spread_pnl: float  # earned against the midpoint at the moment of each fill
    max_drawdown: float  # dollars, from the simulator, which marks more often than each second

    @property
    def total(self) -> float:
        return self.pnl[-1]

    @property
    def inventory_pnl(self) -> float:
        """What later price moves made on the inventory."""
        return self.total - self.spread_pnl

    @property
    def pnl_volatility(self) -> float:
        """The standard deviation of the total PnL: that of one-minute PnL changes,
        times the square root of the test's length in minutes."""
        minutes = self.pnl[::60]
        changes = [after - before for before, after in zip(minutes, minutes[1:])]
        return statistics.stdev(changes) * math.sqrt((len(self.pnl) - 1) / 60)

    @property
    def t_stat(self) -> float:
        return self.total / self.pnl_volatility if self.pnl_volatility else 0.0

    @property
    def average_inventory(self) -> float:
        return statistics.fmean(abs(orders) for orders in self.inventory)

    @property
    def max_inventory(self) -> float:
        return max(abs(orders) for orders in self.inventory)

    @property
    def breakeven_fee_bps(self) -> float:
        """The maker fee that would use up all of the PnL."""
        return 10_000 * self.total / self.volume if self.volume else 0.0


def read_result(folder: Path, mids: Sequence[float]) -> Result:
    """Follow one strategy's cash and position through its fills. `mids` has the
    midpoint at each second of the test, the end included."""
    summary = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    with (folder / "fills.csv").open(newline="") as handle:
        fills = list(csv.DictReader(handle))
    cash = position = volume = spread_pnl = 0.0
    pnl, inventory = [], []
    index = 0
    for second, mid in enumerate(mids):
        while index < len(fills) and int(fills[index]["timestamp"]) <= (TRAIN_END_NS + second * SECOND_NS):
            fill = fills[index]
            price, quantity = float(fill["price"]), float(fill["quantity"])
            signed = quantity if fill["side"] == "buy" else -quantity
            cash -= signed * price
            position += signed
            volume += price * quantity
            spread_pnl += signed * (float(fill["fair_value"]) - price)
            index += 1
        pnl.append(cash + position * mid)
        inventory.append(position / ORDER_QUANTITY)
    return Result(pnl, inventory, index, volume, spread_pnl, summary["max_drawdown"])


def simulate(strategies: Mapping[str, Strategy], out_dir: Path) -> dict[str, Result]:
    """Run every strategy over the test window in one replay."""
    StrategySimulationBatch(
        cases=[
            SimulationCase(name, strategy, SimulationOutput(out_dir / name, csvs=("fills",)))
            for name, strategy in strategies.items()
        ],
        market_data_root=MARKET_DATA_ROOT,
        init_ns=TEST_INIT_NS,
        start_ns=TRAIN_END_NS,
        end_ns=TEST_END_NS,
        simulator=SimulatorConfig(INSTRUMENT, ConstantReceive(alo_submit_ms=100, non_alo_submit_ms=100, cancel_ms=100)),
        tick_sizes={INSTRUMENT: TICK_SIZE},
        fees_bps={INSTRUMENT: {"maker": 0, "taker": 0}},
    ).run(REPO_ROOT)
    # Sampling leaves out its end, so go one second further to mark the last fills.
    mids, _ = sample_market(out_dir / "test_samples.csv", TRAIN_END_NS, TEST_END_NS + SECOND_NS)
    return {name: read_result(out_dir / name, mids) for name in strategies}


def compare_models(
    market: Market, gamma: float, horizon_s: float, out_dir: Path
) -> tuple[dict[str, Quotes], dict[str, Result]]:
    """Both models, a fixed spread as wide as GLFT's, and GLFT with live volatility."""
    wide = glft(market, gamma)
    quotes = {
        "fixed_spread": Quotes(edge=wide.edge, skew=0.0),
        "avellaneda_stoikov": avellaneda_stoikov(market, gamma, horizon_s),
        "glft": wide,
    }
    strategies = {name: make_strategy(each) for name, each in quotes.items()}
    strategies["glft_live_vol"] = make_strategy(wide, live_volatility_edge(market, wide))
    return quotes, simulate(strategies, out_dir)


def sweep_gamma(market: Market, gammas: Sequence[float], out_dir: Path) -> dict[str, dict[float, Result]]:
    """GLFT at each risk aversion, and a fixed spread as wide as each."""
    strategies = {}
    for gamma in gammas:
        quotes = glft(market, gamma)
        strategies[f"glft_{gamma}"] = make_strategy(quotes)
        strategies[f"fixed_spread_{gamma}"] = make_strategy(Quotes(quotes.edge, skew=0.0))
    results = simulate(strategies, out_dir)
    return {name: {gamma: results[f"{name}_{gamma}"] for gamma in gammas} for name in ("fixed_spread", "glft")}


COLUMNS = {
    "PnL $": lambda result: f"{result.total:.2f}",
    "spread PnL": lambda result: f"{result.spread_pnl:.2f}",
    "inventory PnL": lambda result: f"{result.inventory_pnl:.2f}",
    "max DD $": lambda result: f"{result.max_drawdown:.2f}",
    "PnL vol $": lambda result: f"{result.pnl_volatility:.2f}",
    "t-stat": lambda result: f"{result.t_stat:.1f}",
    "volume $": lambda result: f"{result.volume:,.0f}",
    "fills": lambda result: f"{result.fills:,d}",
    "avg inv": lambda result: f"{result.average_inventory:.1f}",
    "max inv": lambda result: f"{result.max_inventory:.1f}",
    "breakeven fee": lambda result: f"{result.breakeven_fee_bps:.1f}",
}


def format_results(results: Mapping[str, Result]) -> str:
    header = f"{'':<19s}" + "".join(f"{column:>{len(column) + 3}s}" for column in COLUMNS)
    lines = [header, "-" * len(header)]
    for name, result in results.items():
        cells = (f"{cell(result):>{len(column) + 3}s}" for column, cell in COLUMNS.items())
        lines.append(f"{name:<19s}" + "".join(cells))
    return "\n".join(lines)


def run_models(out_dir: Path, gamma: float, horizon_s: float) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    market = estimate_market(*sample_market(out_dir / "samples.csv"))
    print(f"\n{INSTRUMENT}, estimated on the first 15 minutes:")
    print(f"  sigma = {market.sigma:.2f} bps per square root of a second")
    print(f"  fills = {market.a:.3f} * exp(-{market.k:.3f} * depth in bps) per second and side\n")

    quotes, results = compare_models(market, gamma, horizon_s, out_dir)
    print(f"Bid / ask distance from fair value in bps, gamma = {gamma}:")
    positions = (-MAX_ORDERS, -1, 0, 1, MAX_ORDERS)
    print(f"{'inventory (orders)':<19s}" + "".join(f"{inventory:>+15d}" for inventory in positions))
    for name, each in quotes.items():
        cells = ("{:.1f} / {:.1f}".format(*each.distances(inventory)) for inventory in positions)
        print(f"{name:<19s}" + "".join(f"{cell:>15s}" for cell in cells))
    print("\nSimulated on the next 15 minutes, without fees:")
    print(format_results(results))

    sweep = sweep_gamma(market, GAMMAS, out_dir)
    print("\nPnL and maximum drawdown in $ at each risk aversion, with the same width when flat:")
    print(f"{'gamma':<10s}{'edge bps':>10s}{'GLFT':>18s}{'fixed spread':>18s}")
    for each in GAMMAS:
        pairs = (
            f"{sweep[name][each].total:.2f} / {sweep[name][each].max_drawdown:.2f}" for name in ("glft", "fixed_spread")
        )
        edge = glft(market, each).edge
        print(f"{each:<10g}{edge:>10.1f}" + "".join(f"{pair:>18s}" for pair in pairs))
    print(f"\nFills of each: {out_dir}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Avellaneda-Stoikov and GLFT market making.")
    parser.add_argument(
        "--gamma",
        type=float,
        default=0.01,
        help="Risk aversion, per bp of price move on one order. Higher skews the quotes more.",
    )
    parser.add_argument(
        "--horizon-s",
        type=float,
        default=10,
        help="Seconds to the closing time in Avellaneda-Stoikov.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(tempfile.gettempdir()) / "monte_avellaneda_stoikov",
        help="Output directory for the samples and fills.",
    )
    parser.add_argument(
        "--build",
        action="store_true",
        help="Compile this checkout's Rust binaries instead of using release binaries.",
    )
    args = parser.parse_args(argv)
    if args.gamma <= 0 or args.horizon_s <= 0:
        parser.error("--gamma and --horizon-s must be positive")
    # Simulation specs resolve relative paths against other directories.
    out_dir = args.out.resolve()
    run_example(
        REPO_ROOT,
        lambda: run_models(out_dir, args.gamma, args.horizon_s),
        build=args.build,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
