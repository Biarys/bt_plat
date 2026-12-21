"""
Checks stops and ATR on the real data in stock_data.

Expected trades are found by jumping from each entry to its first exit, straight from the csv
prices, so they do not share any code with Backtest/processing.py.

Run from the repo root:
    python -m unittest Tests.test_stops
"""
import logging
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import ATR
from Backtest.settings import Settings
from Tests import test_cash_limit
from Tests import test_portfolio_accounting as accounting

STOCKS = ["AA", "AAPL", "DDD", "DY", "JPM", "T"]
CLOSE_FILLS = {}
NEXT_OPEN_FILLS = {
    "buy_on": "Open", "sell_on": "Open", "short_on": "Open", "cover_on": "Open",
    "buy_delay": 1, "sell_delay": 1, "short_delay": 1, "cover_delay": 1,
}
ATR_PERIOD = 10


def rules(data):
    """
    Entries come back on many bars while the position is still open, which must not move the stop.
    """
    average = {n: data["Close"].rolling(n).mean().round(4) for n in (5, 25, 50)}
    return {
        "buy": data["Close"] > average[5],
        "sell": average[5] < average[50],
        "short": data["Close"] < average[25],
        "cover": average[5] > average[50],
    }


def stop_distance(data):
    return 2 * expected_atr(data, ATR_PERIOD)


class Stops(bt.Backtest):
    sides = (C.BUY, C.SHORT)
    trails = (False,)
    rule_exits = True

    def logic(self, data, cond):
        rule = rules(data)
        if C.BUY in self.sides:
            cond.buy = rule["buy"]
            if self.rule_exits:
                cond.sell = rule["sell"]
        if C.SHORT in self.sides:
            cond.short = rule["short"]
            if self.rule_exits:
                cond.cover = rule["cover"]

    def postprocessing(self, data, cond):
        for trail in self.trails:
            # the second stop, if any, is wider
            length = stop_distance(data) * (1 if trail == self.trails[0] else 1.5)
            for side in self.sides:
                cond.apply_stop(side, data, length, trail=trail)


class TwoDollarStop(bt.Backtest):
    """The stop is the only exit."""
    side = C.BUY

    def logic(self, data, cond):
        average = data["Close"].rolling(5).mean()
        if self.side == C.BUY:
            cond.buy = data["Close"] > average
        else:
            cond.short = data["Close"] < average

    def postprocessing(self, data, cond):
        cond.apply_stop(self.side, data, 2)


def read_prices(stock):
    return pd.read_csv(os.path.join("stock_data", stock + ".csv"), index_col="Date",
                       parse_dates=True)


def expected_atr(data, period):
    """Wilder's definition, one bar at a time."""
    high, low, close = (data[c].tolist() for c in ("High", "Low", "Close"))
    ranges = [high[0] - low[0]]
    for i in range(1, len(close)):
        ranges.append(max(high[i], close[i - 1]) - min(low[i], close[i - 1]))
    result = [np.nan] * (period - 1) + [sum(ranges[:period]) / period]
    for value in ranges[period:]:
        result.append((result[-1] * (period - 1) + value) / period)
    return pd.Series(result, index=data.index)


def first_after(mask, start):
    """First bar at or after start where mask is True, or len(mask) if there is none."""
    found = np.flatnonzero(mask[start:])
    return start + found[0] if len(found) else len(mask)


def expected_trades(data, strategy, delay):
    """
    Returns (direction, entry bar, exit bar, exit price, reason) per trade. Delay 0 fills at the
    close, delay 1 at the next open. Exit bar is len(data) if the trade is still open.

    A stop fills on the bar that reaches it: at the stop price, or at the open if that is worse.
    """
    n = len(data)
    close, distance = data["Close"].values, stop_distance(data).values
    fill = data["Open" if delay else "Close"].values

    def fires(name, used):
        if not used:
            return np.zeros(n, dtype=bool)
        rule = rules(data)[name].values
        turned_true = np.r_[False, rule[1:] & ~rule[:-1]]
        return np.r_[np.zeros(delay, dtype=bool), turned_true][:n]

    longs, shorts = C.BUY in strategy.sides, C.SHORT in strategy.sides
    fired = {
        "Long": (fires("buy", longs), fires("sell", longs and strategy.rule_exits)),
        "Short": (fires("short", shorts), fires("cover", shorts and strategy.rule_exits)),
    }

    def find_stop(direction, entry):
        """Bar and price of the stop, for a position that nothing else closes."""
        sign, extreme = (1, data["Low"].values) if direction == "Long" else (-1, data["High"].values)
        # level in force on each bar from the entry bar on, flipped for shorts
        in_force = np.full(n - entry, np.nan)
        for number, trail in enumerate(strategy.trails):
            levels = sign * close - distance * (1 if number == 0 else 1.5)
            level = np.full(n - entry, levels[entry - delay])
            if trail:
                level[1:] = np.fmax.accumulate(np.r_[levels[entry - delay], levels[entry:-1]])[1:]
            in_force = np.fmax(in_force, level)
        hit = sign * extreme[entry:] <= in_force
        # bought at the close: this bar is already over
        hit[0] = hit[0] and delay == 1
        bar = first_after(hit, 0)
        if bar == len(hit):
            return n, None, None
        at_open = sign * data["Open"].values[entry + bar]
        gap = at_open < in_force[bar]
        reason = "same bar" if bar == 0 else "gap" if gap else "stop"
        return entry + bar, sign * (at_open if gap else in_force[bar]), reason

    trades, bar, stopped = [], 0, {}
    while bar < n:
        # flat: take the next entry that isn't cancelled by its own exit or by the other side
        valid = {d: entry & ~out for d, (entry, out) in fired.items()}
        for direction, stop in stopped.items():
            valid[direction][stop] = False
        one_side = valid["Long"] ^ valid["Short"]
        entry = first_after(one_side, bar)
        if entry == n:
            break
        direction = "Long" if valid["Long"][entry] else "Short"
        other = "Short" if direction == "Long" else "Long"
        rule = first_after(fired[direction][1], entry + 1)
        reverse = first_after(fired[other][0] & ~fired[other][1], entry + 1)
        stop, stop_price, stop_reason = find_stop(direction, entry)
        leave = min(rule, reverse, stop, n)
        # on a shared bar, an exit at the open comes before the stop and one at the close after it
        stop_first = stop == leave < n and (delay == 0 or stop < min(rule, reverse))
        if leave == n:
            price, reason = close[-1], "open"
        elif stop_first:
            price, reason = stop_price, stop_reason
        else:
            price, reason = fill[leave], "rule" if leave == rule else "reverse"
        trades.append((direction, entry, leave, price, reason))
        # leaving on a stop also cancels a same-direction entry on that bar
        stopped = {direction: stop} if stop_first else {}
        bar = leave + (leave == entry)
    return trades


class StopsTestCase(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        Settings.backtest_engine = "pandas"

    def check(self, settings, delay, must_see, **options):
        for key, value in settings.items():
            setattr(Settings, key, value)
        strategy = type("Case", (Stops,), options)
        seen, entries_while_open = set(), 0
        for stock in STOCKS:
            with self.subTest(stock):
                data = read_prices(stock)
                result = strategy("stops")
                result.run(ReaderFactory("csv_file", os.path.join("stock_data", stock + ".csv")))
                trades = result.trade_list
                actual = sorted(zip(trades["Date_entry"], trades["Direction"], trades["Date_exit"],
                                    trades["Entry_price"], trades["Exit_price"]))
                expected = expected_trades(data, strategy, delay)
                fill = data["Open" if delay else "Close"]
                self.assertEqual(
                    [(entry, direction, str(leave)) for entry, direction, leave, _, _ in actual],
                    [(data.index[entry], direction,
                      "Open" if reason == "open" else str(data.index[leave])[:len(str(actual[0][2]))])
                     for direction, entry, leave, _, reason in expected])
                np.testing.assert_allclose(
                    [trade[3:] for trade in actual],
                    [(fill.iloc[entry], price) for _, entry, _, price, _ in expected])
                seen |= {reason for *_, reason in expected}
                for direction, entry, leave, _, _ in expected:
                    rule = rules(data)["buy" if direction == "Long" else "short"].values
                    again = rule[entry + 1:leave] & ~rule[entry:leave - 1]
                    entries_while_open += again.sum()
        # make sure the data really exercises these cases
        self.assertLessEqual(must_see, seen)
        self.assertGreater(entries_while_open, 0)


class TestStops(StopsTestCase):
    def test_long_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule"}, sides=(C.BUY,))

    def test_long_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule"}, sides=(C.BUY,), trails=(True,))

    def test_short_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule"}, sides=(C.SHORT,))

    def test_short_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule"}, sides=(C.SHORT,), trails=(True,))

    def test_reversals_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule", "reverse"})

    def test_reversals_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule", "reverse"}, trails=(True,))

    def test_next_open_fixed(self):
        self.check(NEXT_OPEN_FILLS, 1, {"stop", "gap", "same bar", "rule", "reverse"})

    def test_next_open_trailing(self):
        self.check(NEXT_OPEN_FILLS, 1, {"stop", "gap", "same bar", "rule", "reverse"}, trails=(True,))

    def test_two_stops_exit_on_whichever_is_hit_first(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap", "rule"}, sides=(C.BUY,), trails=(False, True))

    def test_stop_as_the_only_exit(self):
        self.check(CLOSE_FILLS, 0, {"stop", "gap"}, sides=(C.BUY,), trails=(True,), rule_exits=False)

    def test_aapl_stops_by_hand(self):
        """2 dollar stops, sold or bought back in the bar at the end of each row."""
        path = os.path.join("stock_data", "AAPL.csv")
        for side, entry_date, entry, exit_date, leave in (
            # bar 47.22 47.38 46.50 46.56: the low goes below 46.55
            (C.BUY, "2011-05-18", 48.55, "2011-06-10", 46.55),
            # bar 50.67 51.14 50.57 51.03: opens above the stop at 50.64
            (C.SHORT, "2011-05-13", 48.64, "2011-07-07", 50.67),
            # bar 52.20 53.52 52.18 53.40: the high goes above 52.57
            (C.SHORT, "2011-07-11", 50.57, "2011-07-18", 52.57),
        ):
            with self.subTest(side, entry_date=entry_date):
                result = type("Case", (TwoDollarStop,), {"side": side})("stops")
                result.run(ReaderFactory("csv_file", path))
                trades = result.trade_list
                trade = trades[trades["Date_entry"] == entry_date].iloc[0]
                self.assertEqual(str(trade["Date_exit"])[:10], exit_date)
                self.assertAlmostEqual(trade["Entry_price"], entry)
                self.assertAlmostEqual(trade["Exit_price"], leave)

    def test_trail_must_be_true_or_false(self):
        strategy = type("Case", (Stops,), {"trails": ("false",)})("stops")
        with self.assertRaises(TypeError):
            strategy.run(ReaderFactory("csv_file", os.path.join("stock_data", "AAPL.csv")))


class CrossingWithStops(test_cash_limit.Crossing):
    """Stops close enough to be hit often, also on the entry bar."""
    def postprocessing(self, data, cond):
        for side in (C.BUY, C.SHORT):
            cond.apply_stop(side, data, 0.5 * expected_atr(data, ATR_PERIOD), trail=True)


class BothWaysWithStops(CrossingWithStops):
    shorts = True


class TestStopsInPortfolio(StopsTestCase):
    def run_all(self, strategy, settings):
        for key, value in settings.items():
            setattr(Settings, key, value)
        result = strategy("stops")
        result.run(ReaderFactory("csv_files", "stock_data"))
        return result

    def check_equity_and_cash(self, strategy, fills):
        result = self.run_all(strategy, fills)
        trades, closes = result.trade_list, accounting.load_closes(STOCKS)
        equity, cash = accounting.rebuild_from_trades(trades, closes, Settings.start_amount)
        np.testing.assert_allclose(result.portfolio.value, equity, rtol=0, atol=1e-4)
        np.testing.assert_allclose(result.portfolio.avail_amount, cash, rtol=0, atol=1e-4)
        same_bar = trades["Date_exit"].str[:10] == trades["Date_entry"].dt.strftime("%Y-%m-%d")
        if fills:
            self.assertGreater((same_bar & (trades["Weight"] > 0)).sum(), 0)
        else:
            self.assertEqual(same_bar.sum(), 0)

    def test_equity_and_cash_long(self):
        self.check_equity_and_cash(CrossingWithStops, CLOSE_FILLS)

    def test_equity_and_cash_long_next_open(self):
        self.check_equity_and_cash(CrossingWithStops, NEXT_OPEN_FILLS)

    def test_equity_and_cash_both_ways(self):
        self.check_equity_and_cash(BothWaysWithStops, CLOSE_FILLS)

    def test_equity_and_cash_both_ways_next_open(self):
        self.check_equity_and_cash(BothWaysWithStops, NEXT_OPEN_FILLS)

    def test_entries_at_the_open_cannot_spend_cash_from_a_later_stop(self):
        result = self.run_all(CrossingWithStops, {**NEXT_OPEN_FILLS, "pct_invest": 0.4})
        trades = result.trade_list
        opens = {stock: read_prices(stock)["Open"] for stock in STOCKS}
        closed = trades[trades["Date_exit"] != "Open"]
        exit_dates = pd.to_datetime(closed["Date_exit"])
        during_the_bar = np.array([price != opens[stock][date] for stock, date, price in
                                   zip(closed["Symbol"], exit_dates, closed["Exit_price"])])
        # a stop on the entry bar itself never pays for that bar's entries either
        same_bar = (exit_dates == closed["Date_entry"]).values
        proceeds = closed["Weight"] * closed["Exit_price"]
        at_open = proceeds[~during_the_bar & ~same_bar].groupby(exit_dates).sum()
        later = proceeds[during_the_bar & ~same_bar].groupby(exit_dates).sum()
        value = result.portfolio.value
        cash, dates = result.portfolio.avail_amount, result.portfolio.close.index

        refused = 0
        for date, entries in trades.groupby("Date_entry"):
            bar = dates.get_loc(date)
            available = (cash[bar - 1] if bar else Settings.start_amount) + at_open.get(date, 0)
            spent = (entries["Weight"] * entries["Entry_price"]).sum()
            self.assertLessEqual(spent, available + 1e-6)
            for price in entries["Entry_price"][entries["Weight"] == 0]:
                wanted = value[bar - 1] * 0.4 // price * price
                refused += available - spent < wanted <= available - spent + later.get(date, 0)
        # make sure the data really has entries that only that cash could have paid for
        self.assertGreater(refused, 0)


class TestATR(unittest.TestCase):
    def test_matches_wilders_definition(self):
        for stock in STOCKS:
            for period in (1, 5, 14, 50):
                with self.subTest(stock=stock, period=period):
                    data = read_prices(stock)
                    np.testing.assert_allclose(ATR(data, period)(), expected_atr(data, period))


if __name__ == "__main__":
    unittest.main()
