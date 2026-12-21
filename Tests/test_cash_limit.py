"""
Checks the cash limit and entry ranking on the real data in Tests/AmiBroker/data.

Expected sizes are worked out from trade dates, prices and csv closes, so they do not share any
code with Backtest/portfolio.py.

Run from the repo root:
    python -m unittest Tests.test_cash_limit
"""
import logging
import math
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from Tests import test_portfolio_accounting as accounting


def momentum(close):
    return close / close.shift(20)


def strong_only(close):
    """No rank for stocks that fell, so ranked and unranked entries compete."""
    return momentum(close).where(momentum(close) > 1)


class Crossing(bt.Backtest):
    """Trades often, so several stocks regularly enter on the same bar."""
    ranking = None
    shorts = False

    def logic(self, data, cond):
        average = data["Close"].rolling(5).mean()
        cond.buy = data["Close"] > average
        cond.sell = data["Close"] < average
        if self.shorts:
            cond.short = cond.sell.copy()
            cond.cover = cond.buy.copy()
        if self.ranking:
            cond.rank = type(self).ranking(data["Close"])


class ByMomentum(Crossing):
    ranking = momentum


class ByStrongMomentum(Crossing):
    ranking = strong_only


class ByMomentumBothWays(Crossing):
    ranking = momentum
    shorts = True


class TestCashLimit(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        Settings.backtest_engine = "pandas"

    def check(self, strategy, settings=accounting.CLOSE_FILLS, delay=0, wanted=None):
        """wanted(equity, price) is the size before the cash limit. Default is 40% of equity."""
        for key, value in {"pct_invest": 0.4, **settings}.items():
            setattr(Settings, key, value)
        wanted = wanted or (lambda equity, price: math.floor(equity * 0.4 / price))
        result = strategy("cash")
        result.run(ReaderFactory("csv_files", accounting.data_path()))

        trades, closes = result.trade_list, accounting.load_closes(accounting.STOCKS)
        equity, cash = accounting.rebuild_from_trades(trades, closes, Settings.start_amount)
        np.testing.assert_allclose(result.portfolio.value, equity, rtol=0, atol=1e-4)
        np.testing.assert_allclose(result.portfolio.avail_amount, cash, rtol=0, atol=1e-4)
        if not strategy.shorts:
            self.assertGreaterEqual(result.portfolio.avail_amount.min(), 0)

        ranks = {}
        for stock in accounting.STOCKS:
            close = pd.read_csv(accounting.data_path(stock), index_col="Date", parse_dates=True)["Close"]
            # the rank known when the signal was given
            ranks[stock] = strategy.ranking(close).shift(delay) if strategy.ranking else close * np.nan

        expected = accounting.expected_weights(trades, closes, Settings.start_amount, wanted, ranks)
        np.testing.assert_array_equal(trades["Weight"].values.astype(float), expected.values)

        # make sure the data really runs out of cash, and that the ranking decides who gets it
        skipped_first, not_alphabetical = 0, 0
        for date, entries in trades.groupby("Date_entry"):
            entries = entries.assign(rank=[ranks[s][date] for s in entries["Symbol"]])
            entries = entries.sort_values("Symbol").sort_values(
                "rank", ascending=False, kind="stable", na_position="last")
            opened, symbols = (entries["Weight"] > 0).tolist(), entries["Symbol"].tolist()
            # a cheaper entry further down still opens after one that didn't fit
            skipped_first += any(b and not a for a, b in zip(opened, opened[1:]))
            not_alphabetical += opened[0] and not opened[-1] and symbols[0] > symbols[-1]
        self.assertGreater((trades["Weight"] == 0).sum(), 0)
        if Settings.position_size_type == "share":
            # percent sizes all cost about the same, so only fixed sizes leave room for this
            self.assertGreater(skipped_first, 0)
        if strategy.ranking:
            self.assertGreater(not_alphabetical, 0)
        else:
            self.assertEqual(not_alphabetical, 0)

    def test_highest_rank_first(self):
        self.check(ByMomentum)

    def test_next_open_fills_use_the_rank_from_the_signal_bar(self):
        self.check(ByMomentum, accounting.NEXT_OPEN_FILLS, delay=1)

    def test_missing_ranks_go_last(self):
        self.check(ByStrongMomentum)

    def test_longs_and_shorts_share_one_ranking(self):
        self.check(ByMomentumBothWays)

    def test_alphabetical_without_a_ranking(self):
        self.check(Crossing)

    def test_fixed_share_size(self):
        self.check(ByMomentum, {"position_size_type": "share", "position_size_value": 150},
                   wanted=lambda equity, price: 150)


if __name__ == "__main__":
    unittest.main()
