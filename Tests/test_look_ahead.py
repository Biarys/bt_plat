"""
Checks that no trade uses prices from its own future, on the real data in Tests/AmiBroker/data.

Each strategy runs on all the data and then on data that ends earlier. Everything up to the
earlier end has to be the same. Data is cut on days with trades, because a rule that looks one
bar ahead only gives itself away on the last bar.

To check your own strategy, add a test that calls self.check(YourStrategy, fills).

Run from the repo root:
    python -m unittest Tests.test_look_ahead
"""
import logging
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.indicators import ATR
from Backtest.settings import Settings
from Tests import test_cash_limit
from Tests import test_portfolio_accounting as accounting

CUTS = 8
START = "2011-05-01"
FEES = {"commission_per_share": 0.005, "commission_min": 1}


class Frames:
    """Reader for data that is already loaded."""
    def __init__(self, frames):
        self.frames = frames
        self.keys = list(frames)

    def read_data(self, name):
        return name, self.frames[name].copy()


class ReversalWithStops(accounting.Reversal):
    def postprocessing(self, data, cond):
        for side in (C.BUY, C.SHORT):
            cond.apply_stop(side, data, ATR(data, 10)(), trail=True)


class RankedWithStops(test_cash_limit.ByMomentum):
    def postprocessing(self, data, cond):
        cond.apply_stop(C.BUY, data, ATR(data, 10)())


class LooksAhead(bt.Backtest):
    """Buys today if tomorrow closes higher."""
    def logic(self, data, cond):
        cond.buy = data["Close"].shift(-1) > data["Close"]
        cond.sell = data["Close"].shift(-1) < data["Close"]


class TestLookAhead(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frames = {
            stock: pd.read_csv(accounting.data_path(stock), index_col="Date", parse_dates=True).loc[START:]
            for stock in accounting.STOCKS}

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        Settings.backtest_engine = "pandas"

    def run_until(self, strategy, end=None, only_open=False):
        """With only_open, the last bar has just opened, so its open is the only price known."""
        frames = {stock: data.loc[:end].copy() for stock, data in self.frames.items()}
        if only_open:
            for data in frames.values():
                if data.index[-1] == end:
                    data.loc[end, ["High", "Low", "Close"]] = data.loc[end, "Open"]
        result = strategy("look ahead")
        result.run(Frames(frames))
        trades = result.trade_list
        trades["Date_exit"] = pd.to_datetime(trades["Date_exit"], errors="coerce")
        return result.portfolio, trades.sort_values(["Date_entry", "Symbol"], ignore_index=True)

    def assert_same(self, actual, expected, columns):
        pd.testing.assert_frame_equal(actual[columns].reset_index(drop=True),
                                      expected[columns].reset_index(drop=True))

    def check(self, strategy, settings):
        for key, value in settings.items():
            setattr(Settings, key, value)
        entry = ["Symbol", "Direction", "Date_entry", "Entry_price", "Weight"]
        portfolio, trades = self.run_until(strategy)

        days = np.unique(np.r_[trades["Date_entry"], trades["Date_exit"].dropna()])
        entry_days = np.unique(trades["Date_entry"])
        self.assertGreater(len(entry_days), CUTS)

        def pick(dates):
            return [pd.Timestamp(d) for d in dates[np.linspace(len(dates) // 10, len(dates) - 1, CUTS, dtype=int)]]

        for cut in pick(days):
            with self.subTest("day is over", cut=cut):
                cut_portfolio, cut_trades = self.run_until(strategy, cut)
                expected = trades[trades["Date_entry"] <= cut].copy()
                self.assert_same(cut_trades, expected, entry)
                # exits after the cut haven't happened yet
                expected["Date_exit"] = expected["Date_exit"].where(expected["Date_exit"] <= cut)
                self.assert_same(cut_trades, expected, ["Date_exit"])
                closed = expected["Date_exit"].notna().values
                self.assert_same(cut_trades[closed], expected[closed], ["Exit_price", "Fees", "Dollar_profit"])
                bars = len(cut_portfolio.value)
                np.testing.assert_allclose(cut_portfolio.value, portfolio.value[:bars])
                np.testing.assert_allclose(cut_portfolio.avail_amount, portfolio.avail_amount[:bars])

        # orders filled at the open can't depend on the rest of that day either
        if Settings.buy_on == Settings.short_on == "Open":
            for cut in pick(entry_days):
                with self.subTest("day has just opened", cut=cut):
                    _, cut_trades = self.run_until(strategy, cut, only_open=True)
                    self.assert_same(cut_trades, trades[trades["Date_entry"] <= cut], entry)

    def assert_caught(self, strategy, settings):
        # subTest would report the failures of the inner check as failures of this test
        case = type("Inner", (TestLookAhead,), {"runTest": lambda self: self.check(strategy, settings)})()
        result = unittest.TestResult()
        case.run(result)
        self.assertEqual(result.errors, [])
        self.assertGreater(len(result.failures), 0)

    def test_reversals_close_fills(self):
        self.check(accounting.Reversal, {**accounting.CLOSE_FILLS, **FEES})

    def test_reversals_next_open_fills(self):
        self.check(accounting.Reversal, {**accounting.NEXT_OPEN_FILLS, **FEES})

    def test_trailing_stops_close_fills(self):
        self.check(ReversalWithStops, accounting.CLOSE_FILLS)

    def test_trailing_stops_next_open_fills(self):
        self.check(ReversalWithStops, accounting.NEXT_OPEN_FILLS)

    def test_ranking_with_little_cash_close_fills(self):
        self.check(RankedWithStops, {**accounting.CLOSE_FILLS, "pct_invest": 0.4})

    def test_ranking_with_little_cash_next_open_fills(self):
        self.check(RankedWithStops, {**accounting.NEXT_OPEN_FILLS, "pct_invest": 0.4})

    def test_catches_a_strategy_that_uses_tomorrows_close(self):
        self.assert_caught(LooksAhead, accounting.CLOSE_FILLS)
        self.assert_caught(LooksAhead, accounting.NEXT_OPEN_FILLS)

    def test_catches_buying_at_the_open_on_that_days_close(self):
        """Known problem in TODO.md: these settings are allowed, but the results aren't real."""
        no_delay = {key: 0 if key.endswith("_delay") else value
                    for key, value in accounting.NEXT_OPEN_FILLS.items()}
        self.assert_caught(accounting.Reversal, no_delay)


if __name__ == "__main__":
    unittest.main()
