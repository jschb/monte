from __future__ import annotations

import contextlib
import csv
import importlib.util
import io
import json
import math
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

from monte.strategy import SimulationOutput

REPO_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_PATH = REPO_ROOT / "examples" / "avellaneda_stoikov.py"
BINARIES = ("MONTE_SIGNAL_SAMPLING_BINARY", "MONTE_STRATEGY_SIMULATION_BINARY")


def _load_example():
    spec = importlib.util.spec_from_file_location("avellaneda_stoikov", EXAMPLE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # `dataclass` looks its module up by name.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class AvellanedaStoikovExampleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.example = _load_example()

    def test_the_formulas_match_values_worked_out_by_hand(self) -> None:
        # With gamma = k = 1, ln(1 + gamma / k) = ln 2 and (1 + gamma / k)^2 = 4.
        market = self.example.Market(sigma=2.0, a=0.5, k=1.0)
        glft = self.example.glft(market, gamma=1.0)
        self.assertAlmostEqual(glft.skew, 4.0)
        self.assertAlmostEqual(glft.edge, math.log(2) + 2.0)
        stoikov = self.example.avellaneda_stoikov(market, gamma=1.0, horizon_s=3.0)
        self.assertAlmostEqual(stoikov.skew, 12.0)
        self.assertAlmostEqual(stoikov.edge, math.log(2) + 6.0)
        self.assertEqual(stoikov.distances(0), (stoikov.edge, stoikov.edge))
        bid, ask = stoikov.distances(2)
        self.assertAlmostEqual(bid - ask, 4 * stoikov.skew)

    def test_the_estimate_recovers_a_market_that_follows_the_model(self) -> None:
        a, k, seconds = 0.4, 0.2, 200_000
        reached: list[float] = []
        # The seconds in which trades go at least this deep, for each depth.
        counts = [round(seconds * (1 - math.exp(-a * math.exp(-k * depth)))) for depth in range(1, 17)]
        for depth, (here, deeper) in enumerate(zip(counts, counts[1:]), start=1):
            reached += [depth] * (here - deeper)
        reached += [16.0] * counts[-1]
        reached += [0.0] * (seconds - len(reached))
        market = self.example.estimate_market([100.0, 101.0, 100.0, 101.0], reached)
        self.assertAlmostEqual(market.a, a, places=2)
        self.assertAlmostEqual(market.k, k, places=2)

    def test_a_result_splits_pnl_and_measures_its_risk(self) -> None:
        example = self.example
        start, second = example.TRAIN_END_NS, example.SECOND_NS
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "summary.json").write_text('{"max_drawdown": 31000.0}')
            (folder / "fills.csv").write_text(
                "timestamp,side,price,quantity,fair_value\n"
                f"{start + second},buy,99,10000,100\n"
                f"{start + 2 * second + 1},sell,98,20000,97\n"
            )
            result = example.read_result(folder, [100.0, 100.0, 97.0, 97.0, 96.0])
        # Bought 1 below fair value, lost 3 on it, then sold 2 orders 1 above
        # fair value and gained 1 on the short that left.
        self.assertEqual(result.pnl, [0.0, 10_000.0, -20_000.0, 0.0, 10_000.0])
        self.assertEqual(result.inventory, [0.0, 1.0, 1.0, -1.0, -1.0])
        self.assertEqual((result.spread_pnl, result.inventory_pnl), (30_000.0, -20_000.0))
        self.assertEqual((result.max_drawdown, result.fills), (31_000.0, 2))
        self.assertEqual((result.average_inventory, result.max_inventory), (0.8, 1.0))
        self.assertAlmostEqual(result.breakeven_fee_bps, 1e4 * 10_000 / 2_950_000)
        # Three minutes that change PnL by 1, 3 and 2.
        minutes = [0.0] * 60 + [1.0] * 60 + [4.0] * 60 + [6.0]
        steady = example.Result(minutes, minutes, 0, 0.0, 0.0, 0.0)
        self.assertAlmostEqual(steady.pnl_volatility, math.sqrt(3))
        self.assertAlmostEqual(steady.t_stat, 6 / math.sqrt(3))
        # Half a minute more has no whole-minute change, but still adds risk.
        longer = example.Result(minutes + [6.0] * 30, minutes, 0, 0.0, 0.0, 0.0)
        self.assertAlmostEqual(longer.pnl_volatility, math.sqrt(3.5))

    def test_a_trade_exactly_on_a_second_is_not_another_second(self) -> None:
        example = self.example
        start, second = example.TRAIN_START_NS, example.SECOND_NS

        def write_samples(spec, env) -> None:
            clock, trade = (sampler.id for sampler in spec.samplers)
            columns = [
                "timestamp",
                clock,
                trade,
                spec.signals[0].id,
                "trade_packet_max_price",
                "trade_packet_min_price",
            ]
            rows = [
                [start, 1, 0, 100, "", ""],
                [start + second, 1, 0, 100, "", ""],
                [start + second, 0, 1, 100, 101, 99.5],
                [start + 2 * second, 1, 0, 102, "", ""],
            ]
            with Path(spec.output_path).open("w", newline="") as handle:
                csv.writer(handle).writerows([columns, *rows])

        with TemporaryDirectory() as tmp, mock.patch.object(example.SignalSampling, "run", write_samples):
            mids, reached = example.sample_market(Path(tmp) / "samples.csv")
        self.assertEqual(mids, [100.0, 100.0, 102.0])
        for distance, expected in zip(reached, [0, 0, 100, 50, 0, 0], strict=True):
            self.assertAlmostEqual(distance, expected)

    def test_the_notebook_runs(self) -> None:
        if any(importlib.util.find_spec(name) is None for name in ("matplotlib", "pandas")):
            self.skipTest("the notebook needs the research extra")
        self._skip_without_binaries()
        import matplotlib

        matplotlib.use("Agg")
        notebook = json.loads(EXAMPLE_PATH.with_suffix(".ipynb").read_text(encoding="utf-8"))
        cells = ["".join(c["source"]) for c in notebook["cells"] if c["cell_type"] == "code"]
        namespace: dict[str, object] = {}
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(EXAMPLE_PATH.parent)
        # Test this checkout's binaries, not the released ones.
        this_checkout = mock.patch("monte._release_binaries.run_example", lambda repo_root, run: run())
        with this_checkout, contextlib.redirect_stdout(io.StringIO()):
            for cell in cells:
                exec(cell, namespace)  # noqa: S102
        self.assertEqual(len(namespace["results"]), 4)

    def test_every_simulated_order_is_at_the_price_the_formula_gives(self) -> None:
        self._skip_without_binaries()
        example = self.example
        with TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            original = example.SimulationOutput
            example.SimulationOutput = lambda path, csvs: SimulationOutput(path, csvs=("fills", "actions"))
            self.addCleanup(setattr, example, "SimulationOutput", original)
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed):
                example.run_models(out_dir, gamma=0.01, horizon_s=10)
            self.assertIn("fixed_spread", printed.getvalue())
            market = example.estimate_market(*example.sample_market(out_dir / "samples.csv"))
            self._check_prices(out_dir / "glft", example.glft(market, 0.01))
            self._check_prices(out_dir / "avellaneda_stoikov", example.avellaneda_stoikov(market, 0.01, 10))
            # The PnL covers the whole run, so it ends where the simulator's does.
            _, results = example.compare_models(market, 0.01, 10, out_dir)
            seconds = (example.TEST_END_NS - example.TRAIN_END_NS) // example.SECOND_NS
            for name, result in results.items():
                summary = json.loads((out_dir / name / "summary.json").read_text())
                self.assertEqual(len(result.pnl), seconds + 1)
                self.assertAlmostEqual(result.total, summary["pnl"], places=6)

    def _skip_without_binaries(self) -> None:
        if shutil.which("cargo") is None and not all(os.environ.get(name) for name in BINARIES):
            self.skipTest("cargo is required to run the Rust sampling and simulation binaries")

    def _check_prices(self, folder: Path, quotes) -> None:
        with (folder / "fills.csv").open(newline="") as handle:
            fills = [(int(row["timestamp"]), row["side"], float(row["quantity"])) for row in csv.DictReader(handle)]
        with (folder / "actions.csv").open(newline="") as handle:
            orders = [row for row in csv.DictReader(handle) if row["action_type"] == "submit"]
        self.assertGreater(len(fills), 100)
        self.assertGreater(len(orders), 1_000)
        position, index = 0.0, 0
        for order in orders:
            while index < len(fills) and fills[index][0] <= int(order["timestamp"]):
                _, side, quantity = fills[index]
                position += quantity if side == "buy" else -quantity
                index += 1
            bid, ask = quotes.distances(position / self.example.ORDER_QUANTITY)
            fair, tick = float(order["fair_value"]), self.example.TICK_SIZE
            # Rounded outward to the tick, with room for floating-point error.
            if order["side"] == "buy":
                ticks = math.floor(fair * (1 - bid / 10_000) / tick + 1e-6)
            else:
                ticks = math.ceil(fair * (1 + ask / 10_000) / tick - 1e-6)
            self.assertEqual(round(float(order["price"]) / tick), ticks)


if __name__ == "__main__":
    unittest.main()
