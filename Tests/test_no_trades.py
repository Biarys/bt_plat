"""
Checks that a strategy without trades gives an empty trade list and a flat equity curve.

Run from the repo root:
    python -m unittest Tests.test_no_trades
"""
import os
import sys
import unittest
from unittest import mock

import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings

DATA = os.path.join("Tests", "AmiBroker", "data")
STOCKS = ["AA", "AAPL", "DDD", "DY", "JPM", "T"]
DEFAULTS = {
    "backtest_engine": "pandas", "start_amount": 10000,
    "buy_on": "Close", "sell_on": "Close", "short_on": "Close", "cover_on": "Close",
    "buy_delay": 0, "sell_delay": 0, "short_delay": 0, "cover_delay": 0,
    "position_size_type": "share", "position_size_value": 10, "pct_invest": 0.1,
    "commission_min": 0, "commission_pct": 0, "commission_per_share": 0,
}
NEXT_OPEN = {
    "buy_on": "Open", "sell_on": "Open", "short_on": "Open", "cover_on": "Open",
    "buy_delay": 1, "sell_delay": 1, "short_delay": 1, "cover_delay": 1,
}
FEES = {"commission_min": 1, "commission_pct": 0.001, "commission_per_share": 0.01}


def never(data):
    return pd.Series(False, index=data.index)


def always(data):
    return pd.Series(True, index=data.index)


def last_bar(data):
    return pd.Series(data.index == data.index[-1], index=data.index)


class NothingSet(bt.Backtest):
    def logic(self, data, cond):
        pass


class AllFalse(bt.Backtest):
    def logic(self, data, cond):
        cond.buy, cond.sell, cond.short, cond.cover = (never(data) for _ in range(4))


class LongNeverBuys(bt.Backtest):
    def logic(self, data, cond):
        cond.buy, cond.sell = never(data), never(data)


class ShortNeverShorts(bt.Backtest):
    def logic(self, data, cond):
        cond.short, cond.cover = never(data), never(data)


class ExitsOnly(bt.Backtest):
    def logic(self, data, cond):
        cond.buy, cond.sell, cond.short, cond.cover = never(data), always(data), never(data), always(data)


class StopsOnly(bt.Backtest):
    def logic(self, data, cond):
        cond.buy, cond.short = never(data), never(data)
        cond.apply_stop(C.BUY, data, 1.0)
        cond.apply_stop(C.SHORT, data, 1.0, trail=True)


class SignalOnLastBar(bt.Backtest):
    """With a delay of one bar there is no bar left to fill the entry."""
    def logic(self, data, cond):
        cond.buy, cond.sell = last_bar(data), never(data)


class OneStockTrades(bt.Backtest):
    """Only JPM has prices this early, so the other stocks have no trades."""
    def logic(self, data, cond):
        dates = data.index
        cond.buy = pd.Series(dates == "1976-08-25", index=dates)
        cond.sell = pd.Series(dates == "1976-08-31", index=dates)


class CustomSize(AllFalse):
    def __init__(self, name):
        super().__init__(name)
        dates = pd.read_csv(os.path.join(DATA, "DDD.csv"), index_col="Date", parse_dates=True).index
        self.custom_stop_size = pd.Series(0.05, index=dates)


NO_TRADES = [NothingSet, AllFalse, LongNeverBuys, ShortNeverShorts, ExitsOnly, StopsOnly]


def run(strategy, stock=None, **settings):
    with mock.patch.multiple(Settings, **{**DEFAULTS, **settings}):
        s = strategy(strategy.__name__)
        if stock:
            s.run(ReaderFactory("csv_file", os.path.join(DATA, stock + ".csv")))
        else:
            s.run(ReaderFactory("csv_files", DATA))
        return s


class TestNoTrades(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        class BuyFirstBar(bt.Backtest):
            def logic(self, data, cond):
                cond.buy, cond.sell = always(data), never(data)
        cls.normal_columns = list(run(BuyFirstBar, "DDD").trade_list.columns)

    def check(self, s):
        self.assertEqual(len(s.trade_list), 0)
        self.assertEqual(list(s.trade_list.columns), self.normal_columns)
        self.assertGreater(len(s.portfolio.equity_curve), 1000)
        self.assertTrue((s.portfolio.equity_curve == 10000).all())
        self.assertTrue((s.portfolio.avail_amount == 10000).all())
        self.assertTrue((s.portfolio.weights == 0).all())
        self.assertTrue((s.portfolio.fees == 0).all())

    def test_one_stock(self):
        for strategy in NO_TRADES:
            for name, settings in (("close", {}), ("next open", NEXT_OPEN)):
                with self.subTest(strategy=strategy.__name__, fills=name):
                    self.check(run(strategy, "DDD", **settings, **FEES))

    def test_position_sizes(self):
        for size in ("share", "pct", "amount"):
            with self.subTest(size=size):
                self.check(run(AllFalse, "DDD", position_size_type=size))

        with self.subTest(size="custom"):
            self.check(run(CustomSize, "DDD", position_size_type="custom"))

    def test_all_stocks(self):
        for strategy in (NothingSet, LongNeverBuys, StopsOnly):
            with self.subTest(strategy=strategy.__name__):
                self.check(run(strategy, **NEXT_OPEN, **FEES))

    def test_signal_without_a_bar_to_fill(self):
        self.check(run(SignalOnLastBar, "DDD", **NEXT_OPEN))

    def test_only_one_stock_trades(self):
        s = run(OneStockTrades)
        self.assertEqual(s.trade_list[C.SYMBOL].tolist(), ["JPM"])


if __name__ == "__main__":
    unittest.main()
