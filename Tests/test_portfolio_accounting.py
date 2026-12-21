"""
Checks portfolio sizing, cash and equity on the real data in Tests/AmiBroker/data.

Expected equity and cash are rebuilt from the trade list and close prices alone, so they do
not share any code with Backtest/portfolio.py. Trade dates, prices and final profit are
compared with the AmiBroker baselines where those exist.

Run from the repo root:
    python -m unittest Tests.test_portfolio_accounting
"""
import logging
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import SMA
from Backtest.settings import Settings

DATA = os.path.join("Tests", "AmiBroker", "data")
STOCKS = ["AA", "AAPL", "DDD", "DY", "JPM", "T"]
CLOSE_FILLS = {}
NEXT_OPEN_FILLS = {
    "buy_on": "Open", "sell_on": "Open", "short_on": "Open", "cover_on": "Open",
    "buy_delay": 1, "sell_delay": 1, "short_delay": 1, "cover_delay": 1,
}


def sma(data, period):
    return SMA(data, "Close", period)()


class LongOnly(bt.Backtest):
    def logic(self, data, cond):
        cond.buy = sma(data, 5) > sma(data, 25)
        cond.sell = sma(data, 5) < sma(data, 25)


class ShortOnly(bt.Backtest):
    def logic(self, data, cond):
        cond.short = sma(data, 5) < sma(data, 25)
        cond.cover = sma(data, 5) > sma(data, 25)


class Reversal(bt.Backtest):
    """Always in the market: every exit is also an entry in the other direction."""
    def logic(self, data, cond):
        cond.buy = cond.cover = sma(data, 5) > sma(data, 25)
        cond.sell = cond.short = sma(data, 5) < sma(data, 25)
        # separate objects, because the engine names each series
        cond.cover = cond.cover.copy()
        cond.short = cond.short.copy()


class UnrelatedRules(bt.Backtest):
    """Long and short rules often both hold, so the newest entry has to reverse the position."""
    def logic(self, data, cond):
        cond.buy = sma(data, 5) > sma(data, 25)
        cond.sell = sma(data, 5) < sma(data, 25)
        cond.short = sma(data, 30) < sma(data, 50)
        cond.cover = sma(data, 30) > sma(data, 50)


class ConflictingEntries(bt.Backtest):
    """Every buy comes with a short on the same bar."""
    def logic(self, data, cond):
        cond.buy = sma(data, 5) > sma(data, 25)
        cond.sell = sma(data, 5) < sma(data, 25)
        cond.short = cond.buy.copy()
        cond.cover = cond.sell.copy()


class BuyAndHold(bt.Backtest):
    """Bought on the first bar. No sell rule."""
    def logic(self, data, cond):
        cond.buy = data["Close"] > 0


class ShortAndHold(bt.Backtest):
    """Shorted on the first bar. No cover rule."""
    def logic(self, data, cond):
        cond.short = data["Close"] > 0


class UpOrDownBar(bt.Backtest):
    """Long on up bars, short on down bars, so it can trade on the first bar. No exit rules."""
    def logic(self, data, cond):
        cond.buy = data["Close"] > data["Open"]
        cond.short = data["Close"] < data["Open"]


class CustomSize(Reversal):
    """Puts 5% of equity into each trade."""
    def __init__(self, name):
        super().__init__(name)
        self.custom_stop_size = pd.Series(0.05, index=load_closes(["AAPL"]).index)


def data_path(stock=None):
    return os.path.join(DATA, stock + ".csv") if stock else DATA


def load_closes(stocks):
    closes = [pd.read_csv(data_path(s), index_col="Date", parse_dates=True)["Close"].rename(s)
              for s in stocks]
    return pd.concat(closes, axis=1).sort_index().ffill()


def load_baseline(folder, stock):
    prefix = "baseline_short_sma" if folder == "Short" else "baseline_sma"
    return pd.read_excel(f"Tests/AmiBroker/trades/{folder}/{prefix}_5_25_{stock}.xlsx", sheet_name="Tests")


def rebuild_from_trades(trades, closes, start_amount):
    """
    Equity and available cash per bar, from trades and closes only.
    Entering a trade, long or short, sets aside its entry value. Exiting gives back that
    value plus the trade's profit.
    """
    equity = np.full(len(closes), float(start_amount))
    cash = np.full(len(closes), float(start_amount))
    exits = pd.to_datetime(trades["Date_exit"], errors="coerce")
    for (_, trade), exit_date in zip(trades.iterrows(), exits):
        sign = 1 if trade["Direction"] == "Long" else -1
        size, entry = trade["Weight"], trade["Entry_price"]
        first = closes.index.get_loc(trade["Date_entry"])
        last = len(closes) if pd.isna(exit_date) else closes.index.get_loc(exit_date)
        equity[first:last] += sign * size * (closes[trade["Symbol"]].values[first:last] - entry)
        cash[first:last] -= size * entry
        profit = sign * size * (trade["Exit_price"] - entry)
        equity[last:] += profit
        cash[last:] += profit
    return equity, cash


def equity_before_entries(trades, closes, start_amount):
    """
    Two arrays in trade list order: equity at the close before each entry, and what that entry
    bar's exits left of it if they lost money since then.
    """
    equity, _ = rebuild_from_trades(trades, closes, start_amount)
    exits = pd.to_datetime(trades["Date_exit"], errors="coerce")
    result = []
    for date in trades["Date_entry"]:
        bar = closes.index.get_loc(date)
        if bar == 0:
            result.append((start_amount, start_amount))
            continue
        since_close = 0
        for _, trade in trades[exits == date].iterrows():
            sign = 1 if trade["Direction"] == "Long" else -1
            move = trade["Exit_price"] - closes[trade["Symbol"]].iloc[bar - 1]
            since_close += sign * trade["Weight"] * move
        result.append((equity[bar - 1], equity[bar - 1] + min(since_close, 0)))
    return np.array(result, dtype=float).T


def expected_weights(trades, closes, start_amount, wanted, ranks=None):
    """
    Size of every trade, in trade list order. wanted(equity, price) is the size before the cash
    limit. ranks holds one Series per stock, by entry date; without it entries go alphabetically.
    An entry has to fit in the cash left after open short losses. If it doesn't, it is sized from
    the equity left by that bar's exits, and skipped if that doesn't fit either.
    """
    _, cash = rebuild_from_trades(trades, closes, start_amount)
    before, after_exits = [pd.Series(e, index=trades.index)
                           for e in equity_before_entries(trades, closes, start_amount)]
    exits = pd.to_datetime(trades["Date_exit"], errors="coerce").fillna(pd.Timestamp.max)
    shorts = trades[(trades["Direction"] == "Short") & (trades["Weight"] > 0)]
    result = pd.Series(0.0, index=trades.index)
    for date, entries in trades.groupby("Date_entry"):
        bar = closes.index.get_loc(date)
        # cash left at the end of the bar plus what the entries took
        left = cash[bar] + (entries["Weight"] * entries["Entry_price"]).sum()
        held = shorts[(shorts["Date_entry"] < date) & (exits[shorts.index] > date)]
        for _, short in held.iterrows():
            rise = closes[short["Symbol"]].iloc[bar - 1] - short["Entry_price"]
            left -= max(rise, 0) * short["Weight"]

        def order(row):
            rank = ranks[row["Symbol"]][date] if ranks else np.nan
            return np.inf if np.isnan(rank) else -rank, row["Symbol"]

        for i, entry in sorted(entries.iterrows(), key=lambda item: order(item[1])):
            for equity in (before[i], after_exits[i]):
                size = wanted(equity, entry["Entry_price"]) if equity > 0 else 0
                if size * entry["Entry_price"] <= left + 1e-7:
                    result[i] = size
                    left -= size * entry["Entry_price"]
                    break
    return result


def expected_unrelated_trades(stock, delay):
    """
    Walks the bars one at a time holding a single position, and returns
    (direction, entry date, exit date) per trade for UnrelatedRules. Exit is None if still open.
    """
    close = load_closes([stock])[stock]
    average = {n: close.rolling(n).mean().round(4) for n in (5, 25, 30, 50)}

    def turns_true(condition):
        previous = condition.shift(1).fillna(False).astype(bool)
        return (condition & ~previous).shift(delay).fillna(False).astype(bool).values

    buy = turns_true(average[5] > average[25])
    sell = turns_true(average[5] < average[25])
    short = turns_true(average[30] < average[50])
    cover = turns_true(average[30] > average[50])

    trades, held, entry = [], None, None
    for i, date in enumerate(close.index):
        enter_long, enter_short = buy[i] and not sell[i], short[i] and not cover[i]
        target = held
        if (held == "Long" and sell[i]) or (held == "Short" and cover[i]):
            target = None
        if enter_long and enter_short:
            target = None
        elif enter_long:
            target = "Long"
        elif enter_short:
            target = "Short"
        if target != held:
            if held:
                trades.append((held, entry, date))
            held, entry = target, date
    if held:
        trades.append((held, entry, None))
    return trades


class AccountingTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.disable(logging.INFO)

    @classmethod
    def tearDownClass(cls):
        logging.disable(logging.NOTSET)

    def setUp(self):
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        Settings.backtest_engine = "pandas"

    def run_backtest(self, strategy, stock=None, settings=CLOSE_FILLS):
        for key, value in settings.items():
            setattr(Settings, key, value)
        result = strategy("accounting")
        result.run(ReaderFactory("csv_file" if stock else "csv_files", data_path(stock)))
        return result


class TestReversal(AccountingTestCase):
    def test_trades_match_long_and_short_baselines(self):
        """Dates and prices don't depend on size, so they must equal the two one-sided runs."""
        columns = ["Trade", "Date", "Price", "Ex. Price"]
        for stock in STOCKS:
            with self.subTest(stock):
                trades = self.run_backtest(Reversal, stock).trade_list
                actual = trades[["Direction", "Date_entry", "Entry_price", "Exit_price"]].copy()
                actual.columns = columns
                expected = pd.concat([load_baseline("Long", stock), load_baseline("Short", stock)])
                actual, expected = [
                    df[columns].sort_values(["Date", "Trade"]).reset_index(drop=True)
                    for df in (actual, expected)]
                self.assertEqual(actual["Trade"].tolist(), expected["Trade"].tolist())
                self.assertEqual(actual["Date"].tolist(), expected["Date"].tolist())
                for column in ["Price", "Ex. Price"]:
                    np.testing.assert_allclose(actual[column].values.astype(float),
                                               expected[column].values.astype(float), atol=0.006)

    def test_reversals_with_all_equity_always_open(self):
        for settings in (CLOSE_FILLS, NEXT_OPEN_FILLS):
            for stock in STOCKS:
                with self.subTest(stock, settings=settings):
                    trades = self.run_backtest(Reversal, stock, {**settings, "pct_invest": 1}).trade_list
                    expected = expected_weights(trades, load_closes([stock]), Settings.start_amount,
                                                lambda equity, price: np.floor(equity / price))
                    np.testing.assert_array_equal(trades["Weight"].values.astype(float), expected.values)
                    self.assertTrue((trades["Weight"] > 0).all())

    def test_long_after_a_short_that_lost_money_that_day(self):
        """Yesterday's equity buys 203 shares, but closing the short leaves cash for 202."""
        trades = self.run_backtest(Reversal, "AAPL", {"pct_invest": 1}).trade_list
        trade = trades[trades["Date_entry"] == "2011-06-30"].iloc[0]
        self.assertEqual((trade["Direction"], trade["Entry_price"], trade["Weight"]), ("Long", 47.95, 202))

    def test_every_trade_is_sized_from_previous_close_equity(self):
        for stock in ["AAPL", "DDD"]:
            with self.subTest(stock):
                trades = self.run_backtest(Reversal, stock).trade_list
                closes = load_closes([stock])
                equity, _ = rebuild_from_trades(trades, closes, Settings.start_amount)
                before_entry = closes.index.get_indexer(trades["Date_entry"]) - 1
                expected = np.floor(equity[before_entry] * Settings.pct_invest
                                    / trades["Entry_price"].values.astype(float))
                self.assertTrue((expected > 0).all())
                np.testing.assert_array_equal(trades["Weight"].values.astype(float), expected)


class TestTradeList(AccountingTestCase):
    def test_trade_still_held_at_the_end_is_marked_open(self):
        exits = self.run_backtest(LongOnly, "AAPL").trade_list["Date_exit"]
        self.assertEqual(exits.iloc[-1], "Open")
        self.assertFalse(exits.iloc[:-1].isin(["Open", "NaT", "nan"]).any())

    def test_duration_of_open_trades_runs_to_the_stocks_last_bar(self):
        # cut two stocks short, so that they don't all end on the same date
        read_data = ReaderFactory("csv_files", data_path()).read_data
        cut = {"AAPL": 100, "T": 300}
        frames = {}
        for stock in STOCKS:
            data = pd.read_csv(data_path(stock), index_col="Date", parse_dates=True)
            frames[stock] = data.iloc[:len(data) - cut.get(stock, 0)]
        reader = ReaderFactory("csv_files", data_path())
        reader.read_data = lambda name: (read_data(name)[0], frames[read_data(name)[0]])

        for strategy in (BuyAndHold, LongOnly):
            with self.subTest(strategy.__name__):
                result = strategy("accounting")
                result.run(reader)
                trades = result.trade_list
                still_open = trades["Date_exit"] == "Open"
                self.assertTrue(still_open.any())
                end = [frames[symbol].index[-1] if is_open else pd.Timestamp(exit_date)
                       for symbol, exit_date, is_open
                       in zip(trades["Symbol"], trades["Date_exit"], still_open)]
                self.assertEqual(trades["Trade_duration"].tolist(),
                                 (pd.DatetimeIndex(end) - pd.DatetimeIndex(trades["Date_entry"])).tolist())
                self.assertEqual(trades["Trade_duration"].dtype.kind, "m")

    def test_custom_position_size(self):
        result = self.run_backtest(CustomSize, "AAPL", {"position_size_type": "custom"})
        trades, closes = result.trade_list, load_closes(["AAPL"])
        equity, _ = rebuild_from_trades(trades, closes, Settings.start_amount)
        before_entry = closes.index.get_indexer(trades["Date_entry"]) - 1
        expected = np.floor(equity[before_entry] * 0.05 / trades["Entry_price"].values.astype(float))
        np.testing.assert_array_equal(trades["Weight"].values.astype(float), expected)


class TestZeroEquity(AccountingTestCase):
    """Shorting all six stocks and holding loses more than the whole account."""

    def check_no_entries_without_equity(self, settings, size):
        result = self.run_backtest(ShortAndHold, settings=settings)
        trades, closes = result.trade_list, load_closes(STOCKS)
        equity, cash = rebuild_from_trades(trades, closes, Settings.start_amount)
        np.testing.assert_allclose(result.portfolio.value, equity, rtol=0, atol=1e-4)
        np.testing.assert_allclose(result.portfolio.avail_amount, cash, rtol=0, atol=1e-4)

        # equity at the close before each entry; a trade on the first bar has the start amount
        before = np.r_[Settings.start_amount, equity][closes.index.get_indexer(trades["Date_entry"])]
        expected = expected_weights(trades, closes, Settings.start_amount, size)
        np.testing.assert_array_equal(trades["Weight"].values.astype(float), expected)
        # make sure the data really has entries on both sides of zero
        self.assertTrue((before > 0).any() and (before <= 0).any())
        # and entries with a little equity left, all of it needed to buy back the open shorts
        self.assertTrue(((before > 0) & (trades["Weight"] == 0)).any())

    def test_pct_size(self):
        self.check_no_entries_without_equity(
            {}, lambda equity, price: np.floor(equity * Settings.pct_invest / price))

    def test_fixed_share_size(self):
        self.check_no_entries_without_equity(
            {"position_size_type": "share", "position_size_value": 200},
            lambda equity, price: 200)


class TestFirstBarAndMissingExits(AccountingTestCase):
    def check_hold(self, strategy, direction, settings, entry_bar, entry_column, cases):
        for stock in cases:
            with self.subTest(stock or "portfolio"):
                result = self.run_backtest(strategy, stock, settings)
                trades = result.trade_list.set_index("Symbol")
                stocks = [stock] if stock else STOCKS
                self.assertEqual(sorted(trades.index), stocks)
                for name in stocks:
                    data = pd.read_csv(data_path(name), index_col="Date", parse_dates=True)
                    trade = trades.loc[name]
                    self.assertEqual(trade["Direction"], direction)
                    self.assertEqual(trade["Date_entry"], data.index[entry_bar])
                    self.assertEqual(trade["Entry_price"], data[entry_column].iloc[entry_bar])
                    self.assertEqual(trade["Date_exit"], "Open")
                    self.assertEqual(trade["Exit_price"], data["Close"].iloc[-1])
                # 10% of equity each. One of the six no longer fits once JPM and T have grown
                expected = expected_weights(
                    result.trade_list, load_closes(stocks), Settings.start_amount,
                    lambda equity, price: np.floor(equity * Settings.pct_invest / price))
                np.testing.assert_array_equal(
                    result.trade_list["Weight"].values.astype(float), expected.values)
                self.assertEqual((expected == 0).sum(), 0 if stock else 1)
                equity, _ = rebuild_from_trades(
                    result.trade_list, load_closes(stocks), Settings.start_amount)
                np.testing.assert_allclose(result.portfolio.equity_curve, equity, rtol=0, atol=1e-4)

    def test_buy_and_hold_close_fills(self):
        self.check_hold(BuyAndHold, "Long", CLOSE_FILLS, 0, "Close", STOCKS + [None])

    def test_buy_and_hold_next_open_fills(self):
        self.check_hold(BuyAndHold, "Long", NEXT_OPEN_FILLS, 1, "Open", STOCKS + [None])

    def test_short_and_hold_close_fills(self):
        # single stocks only: holding all six shorts loses the whole account, so some never open
        self.check_hold(ShortAndHold, "Short", CLOSE_FILLS, 0, "Close", STOCKS)

    def test_rule_true_on_first_bar_trades_on_it(self):
        first_directions = set()
        for stock in STOCKS:
            with self.subTest(stock):
                data = pd.read_csv(data_path(stock), index_col="Date", parse_dates=True)
                # the direction changes whenever a bar goes the other way; flat bars change nothing
                move = np.sign(data["Close"] - data["Open"])
                move = move[move != 0]
                turns = move[move != move.shift(1)]
                trades = self.run_backtest(UpOrDownBar, stock).trade_list.sort_values("Date_entry")
                self.assertEqual(trades["Date_entry"].tolist(), turns.index.tolist())
                self.assertEqual(trades["Direction"].tolist(),
                                 turns.map({1: "Long", -1: "Short"}).tolist())
                if turns.index[0] == data.index[0]:
                    first_directions.add(trades["Direction"].iloc[0])
        # make sure the data really has both an up and a down first bar
        self.assertEqual(first_directions, {"Long", "Short"})


class TestOppositeSignalReverses(AccountingTestCase):
    """One asset holds one position: an entry closes whatever is open the other way."""

    def check_trades(self, settings, delay):
        for stock in STOCKS:
            with self.subTest(stock):
                trades = self.run_backtest(UnrelatedRules, stock, settings).trade_list
                exits = pd.to_datetime(trades["Date_exit"], errors="coerce")
                actual = [(direction, entry, None if pd.isna(exit_date) else exit_date)
                          for direction, entry, exit_date
                          in zip(trades["Direction"], trades["Date_entry"], exits)]
                expected = expected_unrelated_trades(stock, delay)
                self.assertEqual(sorted(actual, key=lambda t: t[1]), expected)
                # make sure the data really exercises reversals both ways
                flips = {(a[0], b[0]) for a, b in zip(expected, expected[1:]) if a[2] == b[1]}
                self.assertEqual(flips, {("Long", "Short"), ("Short", "Long")})

    def test_trades_close_fills(self):
        self.check_trades(CLOSE_FILLS, delay=0)

    def test_trades_next_open_fills(self):
        self.check_trades(NEXT_OPEN_FILLS, delay=1)

    def test_buy_and_short_on_same_bar_open_nothing(self):
        result = self.run_backtest(ConflictingEntries, "AAPL")
        self.assertEqual(len(result.trade_list), 0)
        self.assertTrue((result.portfolio.value == Settings.start_amount).all())


class TestEquityAndCash(AccountingTestCase):
    def check(self, field, settings):
        cases = [(strategy, "AAPL") for strategy in (LongOnly, ShortOnly, Reversal, UnrelatedRules)]
        cases += [(LongOnly, None), (Reversal, None), (UnrelatedRules, None)]
        for strategy, stock in cases:
            with self.subTest(f"{strategy.__name__} {stock or 'portfolio'}"):
                result = self.run_backtest(strategy, stock, settings)
                closes = load_closes([stock] if stock else STOCKS)
                equity, cash = rebuild_from_trades(result.trade_list, closes, Settings.start_amount)
                expected = cash if field == "avail_amount" else equity
                actual = np.asarray(getattr(result.portfolio, field), dtype=float)
                np.testing.assert_allclose(actual, expected, rtol=0, atol=1e-4)

    def test_equity_curve_close_fills(self):
        self.check("equity_curve", CLOSE_FILLS)

    def test_equity_curve_next_open_fills(self):
        self.check("equity_curve", NEXT_OPEN_FILLS)

    def test_value_close_fills(self):
        self.check("value", CLOSE_FILLS)

    def test_value_next_open_fills(self):
        self.check("value", NEXT_OPEN_FILLS)

    def test_cash_close_fills(self):
        self.check("avail_amount", CLOSE_FILLS)

    def test_cash_next_open_fills(self):
        self.check("avail_amount", NEXT_OPEN_FILLS)

    def test_final_equity_matches_baseline_profit(self):
        for strategy, folder in [(LongOnly, "Long"), (ShortOnly, "Short")]:
            with self.subTest(folder):
                result = self.run_backtest(strategy)
                profit = load_baseline(folder, "portfolio_excl_XOM")["Cum. Profit"].iloc[-1]
                self.assertAlmostEqual(result.portfolio.equity_curve.iloc[-1],
                                       Settings.start_amount + profit, delta=0.01)


if __name__ == "__main__":
    unittest.main()
