"""
Checks that indicators return Series and that conditions which aren't boolean Series on the
asset's dates are refused with an error, instead of being misread.

Run from the repo root:
    python -m unittest Tests.test_conditions
"""
import logging
import sys
import unittest

import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import SMA
from Tests.test_multicharts import load_prices


def strategy(make_buy):
    class Strategy(bt.Backtest):
        def logic(self, current_asset, cond):
            cond.buy = make_buy(current_asset)
            cond.sell = SMA(current_asset, C.CLOSE, 5)() < SMA(current_asset, C.CLOSE, 25)()
    return Strategy("conditions")


class TestConditions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.disable(logging.CRITICAL)
        cls.data = load_prices("AAPL")

    @classmethod
    def tearDownClass(cls):
        logging.disable(logging.NOTSET)

    def run_with(self, make_buy):
        s = strategy(make_buy)
        s = s.run(ReaderFactory("at", {"AAPL": self.data}))
        return s

    def test_sma_is_a_series(self):
        sma = SMA(self.data, C.CLOSE, 5)()
        self.assertIsInstance(sma, pd.Series)
        pd.testing.assert_series_equal(sma, self.data[C.CLOSE].rolling(5).mean().round(4))

    def test_sma_refuses_a_list_of_columns(self):
        with self.assertRaises(TypeError):
            SMA(self.data, [C.CLOSE], 5)

    def test_a_boolean_series_runs(self):
        s = self.run_with(lambda d: SMA(d, C.CLOSE, 5)() > SMA(d, C.CLOSE, 25)())
        self.assertGreater(len(s.trade_list), 0)

    def test_bad_conditions_are_refused(self):
        bad = {
            "a DataFrame": (TypeError, lambda d: d[[C.CLOSE]] > 100),
            "not boolean": (TypeError, lambda d: d[C.CLOSE] - d[C.OPEN]),
            "other dates": (ValueError, lambda d: (d[C.CLOSE] > d[C.OPEN]).iloc[1:]),
        }
        for name, (error, make_buy) in bad.items():
            with self.subTest(name), self.assertRaises(error):
                self.run_with(make_buy)

    def test_an_error_names_the_asset(self):
        with self.assertRaises(TypeError) as caught:
            self.run_with(lambda d: d[C.CLOSE] - d[C.OPEN])
        self.assertIn("while processing AAPL", caught.exception.__notes__)


if __name__ == "__main__":
    unittest.main()
