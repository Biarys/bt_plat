"""
Checks trades that open and close on the same day: in at the open, out at the close on a rule.
Uses the real data in Tests/AmiBroker/data. The expected trades are worked out here, one bar at a time.

Run from the repo root:
    python -m unittest Tests.test_same_day_trades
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
from Backtest.engines import PandasEngine
from Backtest.settings import Settings
from Tests import test_cash_limit
from Tests import test_look_ahead
from Tests import test_portfolio_accounting as accounting

# in at the open after the signal, out at the close of the bar that gives the signal
OPEN_TO_CLOSE = {
    "buy_on": "Open", "short_on": "Open", "buy_delay": 1, "short_delay": 1,
    "sell_on": "Close", "cover_on": "Close", "sell_delay": 0, "cover_delay": 0,
}
TEN_SHARES = {"position_size_type": "share", "position_size_value": 10}


class FarStop(accounting.LongOnly):
    """The stop is never hit, but it makes the backtester look for stops."""
    def postprocessing(self, data, cond):
        cond.apply_stop(C.BUY, data, data["Close"])


def expected_trades(stock, sides):
    """(direction, entry date, entry price, exit date, exit price) per trade. Exit date is None if open."""
    data = pd.read_csv(accounting.data_path(stock), index_col="Date", parse_dates=True)
    fast, slow = (data["Close"].rolling(n).mean().round(4).tolist() for n in (5, 25))
    opens, closes, dates = data["Open"].tolist(), data["Close"].tolist(), data.index
    trades = []
    for side in sides:
        sign = 1 if side == "Long" else -1
        ahead = [sign * (f - s) > 0 for f, s in zip(fast, slow)]
        behind = [sign * (f - s) < 0 for f, s in zip(fast, slow)]
        entry = None
        for i in range(1, len(data)):
            if entry is None and ahead[i - 1] and not (i > 1 and ahead[i - 2]):
                entry = i
            if entry is not None and behind[i] and not behind[i - 1]:
                trades.append((side, dates[entry], opens[entry], dates[i], closes[i]))
                entry = None
        if entry is not None:
            trades.append((side, dates[entry], opens[entry], None, closes[-1]))
    return sorted(trades, key=lambda t: t[:2])


class CrossingShort(bt.Backtest):
    """Shorts often, so several stocks regularly enter on the same bar."""
    def logic(self, data, cond):
        average = data["Close"].rolling(5).mean()
        cond.short = data["Close"] < average
        cond.cover = data["Close"] > average


class TestSameDayTrades(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        Settings.backtest_engine = "pandas"

    def run_backtest(self, strategy, stock=None, **settings):
        for key, value in {**OPEN_TO_CLOSE, **settings}.items():
            setattr(Settings, key, value)
        result = strategy("same day")
        result.run(ReaderFactory("csv_file" if stock else "csv_files", accounting.data_path(stock)))
        return result

    @staticmethod
    def same_day(trades):
        return pd.to_datetime(trades["Date_exit"], errors="coerce") == trades["Date_entry"]

    def check(self, strategy, side):
        same_day = 0
        for stock in accounting.STOCKS:
            with self.subTest(stock):
                trades = self.run_backtest(strategy, stock).trade_list
                exits = pd.to_datetime(trades["Date_exit"], errors="coerce")
                actual = sorted(
                    ((direction, entry, price, None if pd.isna(leave) else leave, exit_price)
                     for direction, entry, price, leave, exit_price in
                     zip(trades["Direction"], trades["Date_entry"], trades["Entry_price"], exits,
                         trades["Exit_price"])), key=lambda t: t[:2])
                self.assertEqual(actual, expected_trades(stock, [side]))
                same_day += self.same_day(trades).sum()
        # make sure the data really has them
        self.assertGreater(same_day, 0)

    def test_long(self):
        self.check(accounting.LongOnly, "Long")

    def test_short(self):
        self.check(accounting.ShortOnly, "Short")

    def test_long_with_a_stop(self):
        self.check(FarStop, "Long")

    def test_ddd_by_hand(self):
        """Bar 31.99 32.09 30.48 30.74 on 2015-01-05. The averages cross up before it and down on it."""
        trades = self.run_backtest(accounting.LongOnly, "DDD", **TEN_SHARES).trade_list
        trade = trades[trades["Date_entry"] == "2015-01-05"].iloc[0]
        self.assertEqual(trade["Date_exit"][:10], "2015-01-05")
        self.assertEqual((trade["Entry_price"], trade["Exit_price"], trade["Weight"]), (31.99, 30.74, 10))
        self.assertAlmostEqual(trade["Dollar_profit"], -12.5)
        self.assertEqual(trade["Trade_duration"], pd.Timedelta(0))

    def test_equity_and_cash(self):
        for strategy, size in ((accounting.LongOnly, 0.1), (accounting.ShortOnly, 0.1),
                               (accounting.Reversal, 0.1), (test_cash_limit.Crossing, 0.4), (CrossingShort, 0.4)):
            with self.subTest(strategy.__name__):
                result = self.run_backtest(strategy, pct_invest=size)
                trades, closes = result.trade_list, accounting.load_closes(accounting.STOCKS)
                equity, cash = accounting.rebuild_from_trades(trades, closes, Settings.start_amount)
                np.testing.assert_allclose(result.portfolio.value, equity, rtol=0, atol=1e-4)
                np.testing.assert_allclose(result.portfolio.avail_amount, cash, rtol=0, atol=1e-4)
                if strategy is not accounting.Reversal:
                    self.assertGreater((self.same_day(trades) & (trades["Weight"] > 0)).sum(), 0)

    def test_exit_at_the_same_time_or_earlier_cancels_the_entry(self):
        for settings in ({"sell_on": "Open"}, {"buy_on": "Close"}, {"buy_on": "Close", "sell_on": "Open"}):
            with self.subTest(**settings):
                for stock in accounting.STOCKS:
                    trades = self.run_backtest(accounting.LongOnly, stock, **settings).trade_list
                    self.assertEqual(self.same_day(trades).sum(), 0)

    def test_with_other_signals_around(self):
        """Signals placed by hand on AAPL bars. Entries fill on the bar after the one listed."""
        data = pd.read_csv(accounting.data_path("AAPL"), index_col="Date", parse_dates=True)
        opens, closes = data["Open"], data["Close"]
        for key, value in OPEN_TO_CLOSE.items():
            setattr(Settings, key, value)

        def day_trade(direction, bar):
            return direction, bar, opens.iloc[bar], bar, closes.iloc[bar]

        for name, signals, expected in (
            ("alone", {"buy": [4], "sell": [5]}, [day_trade("Long", 5)]),
            ("twice", {"buy": [4, 8], "sell": [5, 9]}, [day_trade("Long", 5), day_trade("Long", 9)]),
            ("already long, so only the exit counts", {"buy": [2, 6], "sell": [7]},
             [("Long", 3, opens.iloc[3], 7, closes.iloc[7])]),
            ("closes an open short", {"short": [2], "buy": [6], "sell": [7]},
             [("Short", 3, opens.iloc[3], 7, closes.iloc[7]), day_trade("Long", 7)]),
            ("closes an open long", {"buy": [2], "short": [6], "cover": [7]},
             [("Long", 3, opens.iloc[3], 7, closes.iloc[7]), day_trade("Short", 7)]),
            ("buy and short together open nothing", {"buy": [4], "sell": [5], "short": [4]}, []),
            ("buy and short together close a position",
             {"buy": [2, 6], "sell": [4], "short": [6, 9], "cover": [7]},
             [("Long", 3, opens.iloc[3], 4, closes.iloc[4]),
              ("Short", 10, opens.iloc[10], None, closes.iloc[-1])]),
        ):
            with self.subTest(name):
                def logic(_, cond):
                    for side in ("buy", "sell", "short", "cover"):
                        rule = np.zeros(len(data), dtype=bool)
                        rule[signals.get(side, [])] = True
                        setattr(cond, side, pd.Series(rule, index=data.index))

                trades = PandasEngine._processing(("AAPL", data), logic, lambda *_: None).trades
                actual = [(t["Direction"], data.index.get_loc(t["Date_entry"]), t["Entry_price"],
                           None if t["Date_exit"] == "Open" else data.index.get_loc(pd.Timestamp(t["Date_exit"])),
                           t["Exit_price"]) for _, t in trades.iterrows()]
                self.assertEqual(sorted(actual, key=lambda t: t[1::-1]), sorted(expected, key=lambda t: t[1::-1]))

    def test_entries_at_the_open_cannot_spend_cash_from_exits_at_the_close(self):
        result = self.run_backtest(test_cash_limit.Crossing, pct_invest=0.4)
        trades, dates = result.trade_list, result.portfolio.close.index
        cash, value = result.portfolio.avail_amount, result.portfolio.value
        proceeds = (trades["Weight"] * trades["Exit_price"]).groupby(
            pd.to_datetime(trades["Date_exit"], errors="coerce")).sum()

        refused = 0
        for date, entries in trades.groupby("Date_entry"):
            bar = dates.get_loc(date)
            available = cash[bar - 1]
            spent = (entries["Weight"] * entries["Entry_price"]).sum()
            self.assertLessEqual(spent, available + 1e-6)
            for price in entries["Entry_price"][entries["Weight"] == 0]:
                wanted = value[bar - 1] * 0.4 // price * price
                refused += available - spent < wanted <= available - spent + proceeds.get(date, 0)
        # make sure the data really has entries that only that cash could have paid for
        self.assertGreater(refused, 0)

    def test_entries_do_not_depend_on_the_rest_of_the_day_with_little_cash(self):
        case = test_look_ahead.TestLookAhead()
        test_look_ahead.TestLookAhead.setUpClass()
        for strategy in (test_cash_limit.Crossing, CrossingShort):
            case.check(strategy, {**OPEN_TO_CLOSE, "pct_invest": 0.4})

    def test_entries_do_not_depend_on_the_rest_of_the_day(self):
        case = test_look_ahead.TestLookAhead()
        test_look_ahead.TestLookAhead.setUpClass()
        for strategy in (accounting.LongOnly, accounting.ShortOnly):
            case.check(strategy, {**OPEN_TO_CLOSE, **TEN_SHARES})


if __name__ == "__main__":
    unittest.main()
