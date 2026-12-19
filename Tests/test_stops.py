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
    Returns (direction, entry bar, exit bar, reason) per trade. Delay 0 fills at the close, delay 1
    at the next open. Exit bar is len(data) if the trade is still open.
    """
    n = len(data)
    close, distance = data["Close"].values, stop_distance(data).values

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

    def stop_bar(direction, entry):
        sign, extreme = (1, data["Low"].values) if direction == "Long" else (-1, data["High"].values)
        exits = []
        for number, trail in enumerate(strategy.trails):
            levels = sign * close - distance * (1 if number == 0 else 1.5)
            # level in force on each bar from the entry bar on, flipped for shorts
            in_force = np.full(n - entry, levels[entry - delay])
            if trail:
                in_force[1:] = np.fmax.accumulate(np.r_[levels[entry - delay], levels[entry:-1]])[1:]
            hit = sign * extreme[entry:] < in_force
            hit[0] = hit[0] and delay == 1
            exits.append(max(first_after(hit, 0) + entry + delay, entry + 1))
        return min(exits)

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
        stop = stop_bar(direction, entry)
        leave = min(rule, reverse, stop, n)
        reason = ("open" if leave == n else "rule" if leave == rule
                  else "reverse" if leave == reverse else "stop")
        trades.append((direction, entry, leave, reason))
        # leaving on a stop also cancels a same-direction entry on that bar
        stopped = {direction: stop} if stop == leave < n else {}
        bar = leave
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
                     for direction, entry, leave, reason in expected])
                np.testing.assert_allclose(
                    [trade[3:] for trade in actual],
                    [(fill.iloc[entry], data["Close"].iloc[-1] if reason == "open" else fill.iloc[leave])
                     for _, entry, leave, reason in expected])
                seen |= {reason for *_, reason in expected}
                for direction, entry, leave, _ in expected:
                    rule = rules(data)["buy" if direction == "Long" else "short"].values
                    again = rule[entry + 1:leave] & ~rule[entry:leave - 1]
                    entries_while_open += again.sum()
        # make sure the data really exercises these cases
        self.assertLessEqual(must_see, seen)
        self.assertGreater(entries_while_open, 0)


class TestStops(StopsTestCase):
    def test_long_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule"}, sides=(C.BUY,))

    def test_long_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule"}, sides=(C.BUY,), trails=(True,))

    def test_short_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule"}, sides=(C.SHORT,))

    def test_short_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule"}, sides=(C.SHORT,), trails=(True,))

    def test_reversals_fixed(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule", "reverse"})

    def test_reversals_trailing(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule", "reverse"}, trails=(True,))

    def test_next_open_fixed(self):
        self.check(NEXT_OPEN_FILLS, 1, {"stop", "rule", "reverse"})

    def test_next_open_trailing(self):
        self.check(NEXT_OPEN_FILLS, 1, {"stop", "rule", "reverse"}, trails=(True,))

    def test_two_stops_exit_on_whichever_is_hit_first(self):
        self.check(CLOSE_FILLS, 0, {"stop", "rule"}, sides=(C.BUY,), trails=(False, True))

    def test_stop_as_the_only_exit(self):
        self.check(CLOSE_FILLS, 0, {"stop"}, sides=(C.BUY,), trails=(True,), rule_exits=False)

    def test_trail_must_be_true_or_false(self):
        strategy = type("Case", (Stops,), {"trails": ("false",)})("stops")
        with self.assertRaises(TypeError):
            strategy.run(ReaderFactory("csv_file", os.path.join("stock_data", "AAPL.csv")))


class TestATR(unittest.TestCase):
    def test_matches_wilders_definition(self):
        for stock in STOCKS:
            for period in (1, 5, 14, 50):
                with self.subTest(stock=stock, period=period):
                    data = read_prices(stock)
                    np.testing.assert_allclose(ATR(data, period)(), expected_atr(data, period))


if __name__ == "__main__":
    unittest.main()
