"""
Checks that the Spark engine gives the same result as the pandas engine on the real data in
Tests/AmiBroker/data. Needs Java.

Run from the repo root:
    python -m unittest Tests.test_spark_engine
"""
import logging
import shutil
import sys
import unittest

import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import ATR
from Backtest.settings import Settings
from Tests import test_cash_limit
from Tests import test_portfolio_accounting as accounting


class ReversalWithStops(accounting.Reversal):
    def postprocessing(self, data, cond):
        for side in (C.BUY, C.SHORT):
            cond.apply_stop(side, data, 2 * ATR(data, 10)(), trail=True)


class CustomSize(accounting.Reversal):
    """Puts 5% of equity into each trade."""
    def __init__(self, name):
        super().__init__(name)
        self.custom_stop_size = pd.Series(0.05, index=accounting.load_closes(accounting.STOCKS).index)


@unittest.skipUnless(shutil.which("java"), "Spark needs Java")
class TestSparkMatchesPandas(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.disable(logging.CRITICAL)
        cls.addClassCleanup(logging.disable, logging.NOTSET)

    @classmethod
    def tearDownClass(cls):
        from pyspark.sql import SparkSession
        session = SparkSession.getActiveSession()
        if session:
            session.stop()

    def setUp(self):
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])

    def run_backtest(self, engine, strategy, settings):
        for key, value in {**settings, "backtest_engine": engine}.items():
            setattr(Settings, key, value)
        result = strategy("spark")
        result.run(ReaderFactory("csv_files", accounting.data_path()))
        return result

    def check(self, strategy, settings):
        expected = self.run_backtest("pandas", strategy, settings)
        actual = self.run_backtest("spark", strategy, settings)
        self.assertGreater(len(expected.trade_list), 0)
        pd.testing.assert_frame_equal(actual.trade_list, expected.trade_list)
        pd.testing.assert_series_equal(actual.portfolio.equity_curve, expected.portfolio.equity_curve)
        return actual.trade_list

    def test_next_open_fills_then_close_fills(self):
        next_open = self.check(accounting.Reversal, accounting.NEXT_OPEN_FILLS)
        # back to the defaults in the same Spark session: nothing may be left over in the workers
        close_fills = {key: "Close" if key.endswith("_on") else 0
                       for key in accounting.NEXT_OPEN_FILLS}
        close = self.check(accounting.Reversal, close_fills)
        self.assertFalse(next_open["Entry_price"].equals(close["Entry_price"]))

    def test_next_open_fills_with_stops(self):
        self.check(ReversalWithStops, accounting.NEXT_OPEN_FILLS)

    def test_ranking_when_cash_runs_out(self):
        self.check(test_cash_limit.ByMomentum, {**accounting.NEXT_OPEN_FILLS, "pct_invest": 0.4})

    def test_custom_position_size(self):
        self.check(CustomSize, {"position_size_type": "custom"})


if __name__ == "__main__":
    unittest.main()
