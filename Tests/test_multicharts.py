"""
Compares the backtester with trades exported from MultiCharts, trade by trade. The runs are
described in TESTS.md.

Tests/MultiCharts/data has the prices MultiCharts used and Tests/MultiCharts/trades has its
trades. MultiCharts rounds prices to the cent, so the backtester gets rounded prices here too.

Run from the repo root (takes about half a minute, the backtests run in parallel):
    python -m unittest Tests.test_multicharts
"""
import logging
import os
import sys
import unittest
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import ATR, SMA
from Backtest.settings import Settings

FOLDER = os.path.join("Tests", "MultiCharts")
STOCKS = ("AA", "AAPL", "DDD", "DY", "JPM", "T")
KEY = ["Symbol", "Direction", "Date_entry"]

AT_CLOSE = {"buy_on": "Close", "short_on": "Close", "buy_delay": 0, "short_delay": 0,
            "sell_on": "Close", "cover_on": "Close", "sell_delay": 0, "cover_delay": 0}
AT_NEXT_OPEN = {"buy_on": "Open", "short_on": "Open", "buy_delay": 1, "short_delay": 1,
                "sell_on": "Open", "cover_on": "Open", "sell_delay": 1, "cover_delay": 1}
OPEN_TO_CLOSE = {**AT_NEXT_OPEN, "sell_on": "Close", "sell_delay": 0}
TEN_SHARES = {"position_size_type": "share", "position_size_value": 10}


def percent(size):
    return {"position_size_type": "pct", "pct_invest": size}


class Cross(bt.Backtest):
    """SMA(5) and SMA(25) cross, long and short. Stops and targets are in ATRs."""
    fast, slow = 5, 25
    fixed = trail = target = None

    def logic(self, current_asset, cond):
        fast, slow = SMA(current_asset, C.CLOSE, self.fast)(), SMA(current_asset, C.CLOSE, self.slow)()
        cond.buy = fast > slow
        cond.short = fast < slow
        for size, trail in ((self.fixed, False), (self.trail, True)):
            if size:
                atr = ATR(current_asset, 10)()
                cond.apply_stop(C.BUY, current_asset, size * atr, trail=trail)
                cond.apply_stop(C.SHORT, current_asset, size * atr, trail=trail)
        if self.target:
            atr = ATR(current_asset, 10)()
            cond.apply_target(C.BUY, current_asset, self.target * atr)
            cond.apply_target(C.SHORT, current_asset, self.target * atr)


class FixedStop(Cross):
    fixed = 2


class TrailingStop(Cross):
    trail = 2


class TwoStops(Cross):
    fixed, trail = 2, 3


class StopAndTarget(Cross):
    fixed, target = 2, 3


class LongOnly(bt.Backtest):
    def logic(self, current_asset, cond):
        fast, slow = SMA(current_asset, C.CLOSE, 5)(), SMA(current_asset, C.CLOSE, 25)()
        cond.buy = fast > slow
        cond.sell = fast < slow


class CloseOverSMA(bt.Backtest):
    ranked = False

    def logic(self, current_asset, cond):
        close, sma = current_asset[C.CLOSE], SMA(current_asset, C.CLOSE, 5)()
        cond.buy = close > sma
        cond.sell = close < sma
        if self.ranked:
            cond.rank = close / close.shift(20)


class Ranked(CloseOverSMA):
    ranked = True


# run: strategy, settings, one portfolio of all stocks (otherwise each stock alone)
RUNS = {
    1: (Cross, {**AT_CLOSE, **TEN_SHARES}, False),
    2: (Cross, {**AT_NEXT_OPEN, **TEN_SHARES}, False),
    3: (FixedStop, {**AT_NEXT_OPEN, **TEN_SHARES}, False),
    4: (TrailingStop, {**AT_NEXT_OPEN, **TEN_SHARES}, False),
    5: (Cross, {**AT_NEXT_OPEN, **TEN_SHARES, "commission_per_share": 0.01}, False),
    6: (Cross, {**AT_NEXT_OPEN, **TEN_SHARES, "commission_pct": 0.001}, False),
    7: (Cross, {**AT_NEXT_OPEN, **percent(1)}, False),
    8: (Cross, {**AT_NEXT_OPEN, **percent(0.1)}, True),
    9: (CloseOverSMA, {**AT_NEXT_OPEN, **percent(0.4)}, True),
    10: (Ranked, {**AT_NEXT_OPEN, **percent(0.4)}, True),
    11: (LongOnly, {**OPEN_TO_CLOSE, **TEN_SHARES}, False),
    12: (TwoStops, {**AT_NEXT_OPEN, **TEN_SHARES}, False),
    "13a": (Cross, {**AT_NEXT_OPEN, **TEN_SHARES, "slippage": 0.05}, False),
    "13b": (FixedStop, {**AT_NEXT_OPEN, **TEN_SHARES, "slippage": 0.05}, False),
    15: (LongOnly, {**AT_NEXT_OPEN, **percent(2), "margin": 0.5}, False),
    17: (StopAndTarget, {**AT_NEXT_OPEN, **TEN_SHARES}, True),
}
# runs made with tests4.txt, which makes MultiCharts skip the first bar of each file
SKIP_FIRST_BAR = {15, 17}
# runs exported for some stocks only, one file per stock
ONLY = {15: ("DY", "JPM")}


def load_prices(stock, skip_first_bar=False):
    data = pd.read_csv(os.path.join(FOLDER, "data", stock + ".csv"), index_col="Date", parse_dates=True)
    if skip_first_bar:
        data = data.iloc[1:]
    prices = [C.OPEN, C.HIGH, C.LOW, C.CLOSE]
    # half a cent rounds up, the small number is for halves that floats store slightly too low
    data[prices] = np.floor(data[prices] * 100 + 0.5 + 1e-7) / 100
    return data


def run_backtest(run, stocks):
    """Runs in a worker process."""
    logging.disable(logging.CRITICAL)
    strategy, settings, _ = RUNS[run]
    result = strategy("multicharts", settings=Settings(**settings))
    result = result.run(ReaderFactory("at", {stock: load_prices(stock, run in SKIP_FIRST_BAR) for stock in stocks}))
    trades = result.trade_list
    trades = trades[trades["Weight"] > 0]
    return pd.DataFrame({
        "Symbol": trades["Symbol"].astype(str),
        "Direction": trades["Direction"].astype(str),
        "Date_entry": pd.to_datetime(trades["Date_entry"]).dt.strftime("%Y-%m-%d"),
        "Date_exit": [d if d == "Open" else pd.Timestamp(d).strftime("%Y-%m-%d") for d in trades["Date_exit"]],
        **{c: trades[c].astype(float) for c in ("Entry_price", "Exit_price", "Weight", "Dollar_profit")},
    })


class TestMultiCharts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # all runs are started here, the tests only wait for the ones they need
        cls.pool = ProcessPoolExecutor(max_workers=max(1, min(6, (os.cpu_count() or 2) - 1)))
        cls.addClassCleanup(cls.pool.shutdown, cancel_futures=True)
        cls.results = {
            run: [cls.pool.submit(run_backtest, run, stocks)
                  for stocks in ([STOCKS] if portfolio else [(stock,) for stock in ONLY.get(run, STOCKS)])]
            for run, (_, _, portfolio) in RUNS.items()}

    def compare(self, run, price_error=1e-6, share_error=0, until=None, slippage=0):
        ours = pd.concat([result.result() for result in self.results[run]])
        if run in (7, 15):
            files = [f"run_{run:0>2}_{stock}.csv" for stock in ONLY.get(run, STOCKS)]
        else:
            files = [f"run_{run:0>2}.csv"]
        theirs = pd.concat([pd.read_csv(os.path.join(FOLDER, "trades", file)) for file in files])
        if slippage:
            # MultiCharts takes slippage off the profit and keeps the prices, we fill worse
            side = np.where(theirs["Direction"] == "Long", 1, -1)
            theirs["Entry_price"] += side * slippage
            theirs["Exit_price"] -= np.where(theirs["Date_exit"] == "Open", 0, side * slippage)
        if until:
            ours, theirs = ours[ours["Date_entry"] < until], theirs[theirs["Date_entry"] < until]

        both = ours.merge(theirs, on=KEY, how="outer", suffixes=("", "_mc"), indicator=True,
                          validate="one_to_one")
        missing, extra = both[both["_merge"] == "right_only"], both[both["_merge"] == "left_only"]
        self.assertGreater(len(theirs), 0)
        self.assertEqual((len(missing), len(extra)), (0, 0),
                         f"\n{len(missing)} of {len(theirs)} MultiCharts trades are missing:\n"
                         f"{missing[KEY + ['Date_exit_mc']].head()}"
                         f"\n{len(extra)} trades are not in MultiCharts:\n{extra[KEY + ['Date_exit']].head()}")

        def check(column, allowed):
            wrong = both[~((both[column] - both[column + "_mc"]).abs() <= allowed)]
            self.assertEqual(len(wrong), 0, f"\n{column}:\n{wrong[KEY + [column, column + '_mc']].head()}")

        wrong = both[both["Date_exit"] != both["Date_exit_mc"]]
        self.assertEqual(len(wrong), 0, f"\n{wrong[KEY + ['Date_exit', 'Date_exit_mc']].head()}")
        check("Entry_price", 1e-6)
        check("Exit_price", price_error)
        check("Weight", share_error)
        # includes commission
        check("Dollar_profit", both["Weight"] * price_error
              + share_error * (both["Exit_price"] - both["Entry_price"]).abs() + 1e-4)

    def test_01_close_fills(self):
        self.compare(1)

    def test_02_next_open_fills(self):
        self.compare(2)

    # MultiCharts rounds stop prices to the cent
    def test_03_fixed_stop(self):
        self.compare(3, price_error=0.0100001)

    def test_04_trailing_stop(self):
        self.compare(4, price_error=0.0100001)

    def test_05_commission_per_share(self):
        self.compare(5)

    def test_06_commission_in_percent(self):
        self.compare(6)

    def test_07_all_equity(self):
        """Some sizes are 1 share apart, because MultiCharts rounds differently."""
        self.compare(7, share_error=1)

    def test_08_portfolio(self):
        self.compare(8)

    # When cash runs short MultiCharts buys fewer shares and we skip the entry, so runs 9 and 10
    # can only be compared up to then
    def test_09_portfolio_until_cash_runs_out(self):
        self.compare(9, share_error=1, until="1984-07-30")

    def test_10_ranked_until_cash_runs_out(self):
        self.compare(10, share_error=1, until="1984-07-30")

    def test_11_mixed_timing(self):
        self.compare(11)

    def test_12_two_stops(self):
        self.compare(12, price_error=0.0100001)

    # after these dates cash runs short and MultiCharts makes some trades smaller
    def test_13a_slippage(self):
        self.compare("13a", until="2024-08-12", slippage=0.05)

    def test_13b_slippage_with_stop(self):
        self.compare("13b", price_error=0.0100001, until="2024-08-16", slippage=0.05)

    def test_15_margin(self):
        """
        Long only with 200% of equity and margin 50%. On 1977-06-30 the JPM size is exactly 7602
        shares: MultiCharts adds 0.000001 before rounding down and buys 7602, we get 7601. The
        next size is one share apart the other way, because of the different profit.
        """
        self.compare(15, share_error=1)

    # MultiCharts rounds stops and targets to the cent. On 2025-11-13 it opens a DY trade that
    # we skip, because the cash doesn't cover it
    def test_17_stop_and_target(self):
        self.compare(17, price_error=0.0100001, until="2025-11-13")


if __name__ == "__main__":
    unittest.main()
