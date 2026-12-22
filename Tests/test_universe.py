"""
Checks universe selection on the real data in Tests/AmiBroker/data. The expected universe is
worked out here with plain pandas.

Run from the repo root:
    python -m unittest Tests.test_universe
"""
import logging
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from Tests import test_portfolio_accounting as accounting


class TopMomentum(bt.Backtest):
    """Trades the close crossing its SMA(5), only while the stock is one of the 2 that rose most in 20 bars."""
    universe_size = 2

    def universe(self, data):
        return data[C.CLOSE] / data[C.CLOSE].shift(20)

    def logic(self, data, cond):
        member = data[C.IN_UNIVERSE]
        average = data[C.CLOSE].rolling(5).mean()
        cond.buy = (data[C.CLOSE] > average) & member
        cond.sell = (data[C.CLOSE] < average) | ~member


class AboveAverage(TopMomentum):
    """A boolean universe: the close is over its SMA(50)."""
    def universe(self, data):
        return data[C.CLOSE] > data[C.CLOSE].rolling(50).mean()


def reader():
    return ReaderFactory("csv_files", accounting.data_path())


def expected_members(size=2):
    closes = {stock: pd.read_csv(accounting.data_path(stock), index_col="Date", parse_dates=True)[C.CLOSE]
              for stock in accounting.STOCKS}
    momentum = pd.DataFrame({stock: close / close.shift(20) for stock, close in closes.items()})
    ranks = momentum[sorted(momentum.columns)].rank(axis=1, ascending=False, method="first")
    return ranks <= size


class TestUniverse(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    @staticmethod
    def run_strategy(strategy=TopMomentum, universe=None, **settings):
        s = strategy("universe", settings=Settings(**{**accounting.CLOSE_FILLS, "pct_invest": 0.4, **settings}))
        return s.run(reader(), universe=universe)

    def test_select_keeps_the_highest_with_ties_by_name(self):
        scores = pd.DataFrame({"B": [3, 1, np.nan], "A": [3, 2, 1], "C": [1, 3, np.nan]},
                              index=pd.bdate_range("2020-01-01", periods=3))
        members = TopMomentum("x").select(scores)
        expected = pd.DataFrame({"B": [True, False, False], "A": [True, True, True], "C": [False, True, False]},
                                index=scores.index)
        pd.testing.assert_frame_equal(members, expected)

    def test_select_needs_a_size_for_numbers(self):
        class NoSize(TopMomentum):
            universe_size = None
        with self.assertRaises(ValueError):
            NoSize("x").select(pd.DataFrame({"A": [1.0]}, index=pd.bdate_range("2020-01-01", periods=1)))

    def test_universe_is_the_top_scores_of_all_stocks(self):
        result = self.run_strategy()
        expected = expected_members()
        pd.testing.assert_frame_equal(result.universe[expected.columns], expected, check_names=False, check_freq=False)

    def test_entries_only_while_a_member(self):
        for strategy in (TopMomentum, AboveAverage):
            with self.subTest(strategy=strategy.__name__):
                result = self.run_strategy(strategy)
                trades = result.trade_list
                self.assertGreater(len(trades), 0)
                members = result.universe.stack()
                at_entry = [members[(pd.Timestamp(d), s)] for d, s in zip(trades["Date_entry"], trades["Symbol"])]
                self.assertTrue(all(at_entry))

    def test_a_saved_universe_gives_the_same_run(self):
        first = self.run_strategy()
        again = self.run_strategy(universe=first.universe.copy())
        pd.testing.assert_frame_equal(again.trade_list, first.trade_list)
        pd.testing.assert_series_equal(again.portfolio.equity_curve, first.portfolio.equity_curve)
        pd.testing.assert_frame_equal(again.universe, first.universe)

    def test_a_given_universe_replaces_the_method(self):
        """Like index members: a stock left out is never a member, and a warning says so."""
        dates = pd.bdate_range("2000-01-01", "2030-01-01")
        members = pd.DataFrame({"AAPL": True, "T": True}, index=dates)
        logging.disable(logging.NOTSET)
        with self.assertLogs("Backtest.platform_core", logging.WARNING) as logs:
            result = self.run_strategy(universe=members)
        self.assertIn("leaves out 4 assets", "".join(logs.output))
        self.assertEqual(set(result.trade_list["Symbol"]), {"AAPL", "T"})

    def test_bad_universes_are_refused(self):
        dates = pd.bdate_range("2020-01-01", periods=2)
        for bad in (pd.DataFrame({"AAPL": [1.0, 0.0]}, index=dates),
                    pd.DataFrame({"AAPL": [True, False]}),
                    pd.Series([True, False], index=dates)):
            with self.subTest(bad=type(bad).__name__), self.assertRaises(TypeError):
                self.run_strategy(universe=bad)

    def test_a_score_without_the_stocks_dates_names_the_stock(self):
        class Short(TopMomentum):
            def universe(self, data):
                return data[C.CLOSE].iloc[1:]
        with self.assertRaises(ValueError) as caught:
            self.run_strategy(Short)
        self.assertTrue(any("while scoring" in note for note in caught.exception.__notes__))

    def test_no_universe(self):
        result = self.run_strategy(accounting.Reversal)
        self.assertIsNone(result.universe)


if __name__ == "__main__":
    unittest.main()
