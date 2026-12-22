"""
Checks the grid search against MultiCharts run 16: run 2 on AAPL with SMA 5, 10, 15 against
20, 25, 30. Tests/MultiCharts/trades/optimizer_16_AAPL.csv has one row per pair. Its trade counts
leave out the trade still open at the end, like ours. Run 16 was made with tests4.txt, so the first
bar is dropped.

Run from the repo root:
    python -m unittest Tests.test_optimizer
"""
import logging
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest.data_reader import ReaderFactory
from Backtest.optimizer import optimize
from Backtest.settings import Settings
from Tests import test_portfolio_accounting as accounting
from Tests.test_multicharts import AT_NEXT_OPEN, FOLDER, TEN_SHARES, Cross, load_prices
from Tests.test_universe import TopMomentum

GRID = {"fast": [5, 10, 15], "slow": [20, 25, 30]}
# our statistic: MultiCharts column
COLUMNS = {"Net profit": "Net Profit", "Gross profit": "Gross Profit", "Gross loss": "Gross Loss",
           "Trades": "Total Trades", "Winning trades": "Winning Trades",
           "Losing trades": "Losing Trades", "Profit factor": "Profit Factor"}


class TestOptimizer(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.disable(logging.CRITICAL)
        cls.reader = ReaderFactory("at", {"AAPL": load_prices("AAPL", skip_first_bar=True)})
        cls.settings = Settings(**AT_NEXT_OPEN, **TEN_SHARES)
        cls.multicharts = pd.read_csv(os.path.join(FOLDER, "trades", "optimizer_16_AAPL.csv"))

    @classmethod
    def tearDownClass(cls):
        logging.disable(logging.NOTSET)

    def check(self, result):
        mc = self.multicharts.rename(columns={"FastLen": "fast", "SlowLen": "slow"})
        merged = mc.merge(result, on=["fast", "slow"], how="outer", validate="1:1", indicator=True)
        self.assertTrue((merged["_merge"] == "both").all(), "the pairs differ")
        for ours, theirs in COLUMNS.items():
            # MultiCharts rounds profit factor to 4 decimals
            allowed = 1e-4 if ours == "Profit factor" else 1e-6
            np.testing.assert_allclose(merged[ours], merged[theirs], atol=allowed, rtol=0, err_msg=ours)

    def test_16_grid_matches_multicharts(self):
        result = optimize(Cross, self.reader, GRID, self.settings)
        self.assertEqual(len(result), 9)
        self.check(result)
        self.assertTrue(result["Net profit"].is_monotonic_decreasing)

    def test_workers_give_the_same_result(self):
        one = optimize(Cross, self.reader, GRID, self.settings, sort_by=None)
        many = optimize(Cross, self.reader, GRID, self.settings, sort_by=None, workers=2)
        pd.testing.assert_frame_equal(one, many)

    def test_settings_fields_are_optimized(self):
        result = optimize(Cross, self.reader, {"position_size_value": [10, 20]}, self.settings, sort_by=None)
        # twice the shares, twice the profit
        self.assertAlmostEqual(result["Net profit"][1], 2 * result["Net profit"][0])
        self.assertEqual(result["Trades"][0], result["Trades"][1])

    def test_a_given_universe_is_used_by_every_run(self):
        reader = ReaderFactory("csv_files", accounting.data_path())
        grid = {"pct_invest": [0.2, 0.4]}
        scored = optimize(TopMomentum, reader, grid, sort_by=None)
        universe = TopMomentum("x", settings=Settings(pct_invest=0.2)).run(reader).universe
        given = optimize(TopMomentum, reader, grid, sort_by=None, universe=universe)
        many = optimize(TopMomentum, reader, grid, sort_by=None, universe=universe, workers=2)
        pd.testing.assert_frame_equal(given, scored)
        pd.testing.assert_frame_equal(many, scored)
        # nothing is anybody's member, so nothing trades
        empty = optimize(TopMomentum, reader, grid, sort_by=None, universe=universe & False)
        self.assertTrue((empty["Trades"] == 0).all())
        with self.assertRaises(ValueError):
            optimize(TopMomentum, reader, {"universe_size": [1, 2]}, universe=universe)

    def test_unknown_or_empty_parameters_are_refused(self):
        for params in ({"no_such_thing": [1]}, {"logic": [1]}, {"fast": []}):
            with self.subTest(params=params), self.assertRaises(ValueError):
                optimize(Cross, self.reader, params, self.settings)


if __name__ == "__main__":
    unittest.main()
