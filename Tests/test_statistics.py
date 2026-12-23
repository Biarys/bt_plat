"""
Checks BacktestResult.statistics against the MultiCharts reports of runs 1, 7 (AAPL) and 8, and on small
cases worked out by hand. The files in Tests/MultiCharts/reports are described in TESTS.md.

Run from the repo root:
    python -m unittest Tests.test_statistics
"""
import logging
import os
import sys
import unittest
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
import Backtest.platform_core as bt
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from Backtest.statistics import Statistics
from test_multicharts import AT_CLOSE, AT_NEXT_OPEN, OPEN_TO_CLOSE, RUNS, STOCKS, load_prices

REPORTS = os.path.join("Tests", "MultiCharts", "reports")
# file: run, stocks
REPORT_RUNS = {"run_01": (1, STOCKS), "run_07_AAPL": (7, ("AAPL",)), "run_08": (8, STOCKS)}
# some sizes in run 7 are 1 share apart, because MultiCharts rounds differently
ERROR = {"run_01": 1e-7, "run_07_AAPL": 1e-3, "run_08": 1e-7}
# from here on MultiCharts holds a trade in run 1 that we skip, because the cash doesn't cover it
LAST_DAY = {"run_01": "2026-01-14", "run_07_AAPL": None, "run_08": None}


def settings_for(settings):
    return Settings(**settings)


def run_report(name):
    """Runs in a worker process."""
    logging.disable(logging.CRITICAL)
    run, stocks = REPORT_RUNS[name]
    strategy, settings, _ = RUNS[run]
    s = strategy(name, settings=settings_for(settings))
    s = s.run(ReaderFactory("at", {stock: load_prices(stock) for stock in stocks}))
    return s.trade_list, s.portfolio.equity_curve, s.statistics


def report(name, table, **kwargs):
    return pd.read_csv(os.path.join(REPORTS, f"{name}_{table}.csv"), **kwargs)


class TestReports(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with ProcessPoolExecutor(max_workers=3) as pool:
            cls.results = dict(zip(REPORT_RUNS, pool.map(run_report, REPORT_RUNS)))

    def close(self, ours, theirs, error, message=""):
        np.testing.assert_allclose(np.asarray(ours, float), np.asarray(theirs, float),
                                   rtol=error, atol=1e-6, err_msg=message)

    def test_trades(self):
        names = {
            "Net profit": "Net Profit", "Gross profit": "Gross Profit", "Gross loss": "Gross Loss",
            "Profit factor": "Profit Factor", "Trades": "Total # of Trades",
            "Winning trades": "Number Winning Trades", "Losing trades": "Number Losing Trades",
            "Win rate": "Percent Profitable", "Average trade": "Avg Trade (win & loss)",
            "Average win": "Average Winning Trade", "Average loss": "Average Losing Trade",
            "Win/loss ratio": "Ratio Avg Win / Avg Loss",
        }
        for run, (_, _, stats) in self.results.items():
            theirs = report(run, "statistics").drop_duplicates("Name").set_index("Name")
            for our_name, their_name in names.items():
                with self.subTest(run=run, statistic=our_name):
                    expected = theirs.loc[their_name, ["All", "Long", "Short"]].astype(float)
                    # MultiCharts shows the profit factor with a minus if the result is a loss
                    if our_name == "Profit factor":
                        expected = expected.abs()
                    self.close(stats.summary.loc[our_name, ["All", "Long", "Short"]], expected, ERROR[run])

    def test_symbols(self):
        for run, (_, _, stats) in self.results.items():
            with self.subTest(run=run):
                theirs = report(run, "symbols", index_col="Symbol")
                self.assertEqual(list(stats.by_symbol.index), list(theirs.index))
                ours = stats.by_symbol
                self.close(ours["Trades"], theirs["# Trades"], 0)
                self.close(ours["Net profit"], theirs["Net Profit"], ERROR[run])
                self.close(ours["Win rate"], theirs["Percent Profitable"], ERROR[run])
                self.close(ours["Profit factor"], theirs["Profit Factor"].abs(), ERROR[run])

    def test_equity_and_drawdown(self):
        for run, (_, equity, stats) in self.results.items():
            with self.subTest(run=run):
                daily = report(run, "daily", index_col="Period", parse_dates=True)["Net Profit"]
                theirs = (10000 + daily.cumsum()).loc[:LAST_DAY[run]]
                self.close(equity.reindex(theirs.index, method="ffill"), theirs, ERROR[run])
                peak = theirs.cummax().clip(lower=10000)
                drawdown = stats.drawdown.loc[:LAST_DAY[run]]
                self.close(drawdown["Drawdown"].min(), (theirs - peak).min(), ERROR[run])
                self.close(drawdown["Drawdown_pct"].min(), (theirs / peak - 1).min(), ERROR[run])

    def test_max_drawdown(self):
        """MultiCharts reports a slightly larger one than its own daily profits give."""
        for run, (_, _, stats) in self.results.items():
            theirs = report(run, "statistics").drop_duplicates("Name").set_index("Name")["All"].astype(str)
            for ours, name in (("Max drawdown", "Max Portfolio Drawdown"),
                               ("Max drawdown pct", "Max Portfolio Drawdown (%)")):
                with self.subTest(run=run, statistic=ours):
                    ratio = stats.summary.loc[ours, "All"] / float(theirs[name])
                    self.assertTrue(0.92 < ratio < 1 + ERROR[run], ratio)

    def test_months_and_years(self):
        for run, (_, _, stats) in self.results.items():
            for table, ours in (("monthly", stats.monthly), ("annual", stats.annual)):
                with self.subTest(run=run, table=table):
                    theirs = report(run, table, index_col="Period", parse_dates=True)
                    theirs.index = theirs.index.to_period(ours.index.freq)
                    if run == "run_01":
                        theirs = theirs.loc[:"2025"]
                    self.assertGreater(len(theirs), 40)
                    ours = ours.loc[theirs.index]
                    # a difference in equity shows up in full in a small monthly profit
                    np.testing.assert_allclose(ours["Profit"], theirs["Net Profit"], atol=ERROR[run] * 1e4)
                    np.testing.assert_allclose(ours["Return"], theirs["% Gain"], atol=ERROR[run])

    def test_sharpe(self):
        for run in ("run_07_AAPL", "run_08"):
            with self.subTest(run=run):
                trades, equity, _ = self.results[run]
                # MultiCharts starts counting months at the first trade
                equity = equity.loc[trades[C.DATE_ENTRY].min():]
                ours = Statistics(trades, equity, np.ones(len(equity)), 10000).summary.loc["Sharpe", "All"]
                theirs = report(run, "statistics").set_index("Name").loc["Annualized Sharpe Ratio", "All"]
                self.close(ours, float(theirs), ERROR[run])

    def test_mfe_and_mae(self):
        for run, (trades, _, _) in self.results.items():
            with self.subTest(run=run):
                trades = trades[trades[C.WEIGHT] > 0]
                # MultiCharts counts prices from before the entry if it is at the last close
                trades = trades[trades[C.DATE_ENTRY] < "2026-02-06"]
                theirs = report(run, "trades", parse_dates=["Date_entry"])
                both = trades.merge(theirs, on=["Symbol", "Direction", "Date_entry"], suffixes=("", "_mc"))
                self.assertEqual(len(both), len(trades))
                for ours, name in ((C.MFE, "Run-up ($)"), (C.MAE, "Drawdown ($)")):
                    np.testing.assert_allclose(both[ours] / both["Weight"], both[name] / both["Weight_mc"], atol=1e-6)


def prices(rows, start="2020-01-01"):
    """rows are Open, High, Low, Close"""
    dates = pd.bdate_range(start, periods=len(rows), name="Date")
    data = pd.DataFrame(rows, columns=[C.OPEN, C.HIGH, C.LOW, C.CLOSE], index=dates, dtype=float)
    data[C.VOLUME] = 1000
    return data


def run_signals(data, stop=None, settings=None, **signals):
    """signals: bar numbers for buy, sell, short, cover. Returns the BacktestResult."""
    class Strategy(bt.Backtest):
        def logic(self, current_asset, cond):
            for name, bars in signals.items():
                setattr(cond, name, pd.Series([i in bars for i in range(len(current_asset))], current_asset.index))
            if stop:
                cond.apply_stop(C.BUY if "buy" in signals else C.SHORT, current_asset, stop)

    s = Strategy("small", settings=settings_for(
        {"position_size_type": "share", "position_size_value": 10, **(settings or {})}))
    return s.run(ReaderFactory("at", {"X": data}))


class TestMfeAndMae(unittest.TestCase):
    BARS = prices([
        (50, 60, 40, 50),
        (50, 58, 45, 52),
        (53, 57, 48, 55),
        (54, 70, 30, 51),
        (52, 90, 10, 50),
    ])

    def check(self, s, mfe, mae):
        """Per share."""
        self.assertEqual(len(s.trade_list), 1)
        self.assertAlmostEqual(s.trade_list[C.MFE].iloc[0], mfe * 10)
        self.assertAlmostEqual(s.trade_list[C.MAE].iloc[0], mae * 10)

    def test_close_to_close_leaves_out_the_entry_bar(self):
        self.check(run_signals(self.BARS, buy=[0], sell=[2], settings=AT_CLOSE), 8, -5)

    def test_short(self):
        self.check(run_signals(self.BARS, short=[0], cover=[2], settings=AT_CLOSE), 5, -8)

    def test_open_to_open_leaves_out_the_exit_bar(self):
        self.check(run_signals(self.BARS, buy=[0], sell=[2], settings=AT_NEXT_OPEN), 8, -5)

    def test_open_to_close_on_one_bar(self):
        self.check(run_signals(self.BARS, buy=[0], sell=[1], settings=OPEN_TO_CLOSE), 8, -5)

    def test_stop_ignores_the_rest_of_its_bar(self):
        # bought at 50, stopped at 45 on bar 3 after its open at 54
        data = self.BARS.copy()
        data.loc[data.index[1], C.LOW] = 46
        s = run_signals(data, stop=5, buy=[0], settings=AT_CLOSE)
        self.assertEqual(s.trade_list[C.EXIT_PRICE].iloc[0], 45)
        self.check(s, 8, -5)

    def test_stop_on_the_entry_bar(self):
        s = run_signals(self.BARS, stop=2, buy=[0], settings=AT_NEXT_OPEN)
        self.assertEqual(s.trade_list[C.EXIT_PRICE].iloc[0], 48)
        self.check(s, 0, -2)

    def test_open_trade_counts_to_the_last_bar(self):
        self.check(run_signals(self.BARS, buy=[0], settings=AT_CLOSE), 40, -40)


class TestSmallCases(unittest.TestCase):
    @staticmethod
    def flat(closes, start="2020-01-01"):
        return prices([(c, c, c, c) for c in closes], start)

    def test_trade_statistics(self):
        s = run_signals(self.flat([10, 14, 10, 8, 10, 10, 10, 16, 10, 11]),
                        buy=[0, 2, 4, 6, 8], sell=[1, 3, 5, 7], settings={"commission_min": 1})
        stats = s.statistics.summary["All"]
        # before commission: 40, -20, 0, 60 and an open trade with 10. Each costs 2, the open one 1
        for name, value in {
            "Net profit": 72, "Gross profit": 96, "Gross loss": -24, "Profit factor": 4,
            "Open profit": 9, "Fees": 9, "Trades": 4, "Open trades": 1, "Winning trades": 2,
            "Losing trades": 2, "Win rate": 0.5, "Average trade": 18, "Average win": 48,
            "Average loss": -12, "Win/loss ratio": 4, "Largest win": 58, "Largest loss": -22,
            "Final equity": 10081, "Total return": 0.0081, "Time in market": 0.6,
        }.items():
            with self.subTest(statistic=name):
                self.assertAlmostEqual(stats[name], value)
        self.assertEqual(s.statistics.summary.loc["Trades", "Short"], 0)

    def equity_statistics(self, values, dates, start_amount=100):
        no_trades = run_signals(self.flat([10, 10]), buy=[], sell=[]).trade_list
        equity = pd.Series(values, index=pd.to_datetime(dates), dtype=float)
        return Statistics(no_trades, equity, np.zeros(len(equity)), start_amount)

    def test_returns(self):
        # +10%, -10%, +30%
        stats = self.equity_statistics([100, 110, 99, 128.7], ["2020-01-01", "2020-01-31", "2020-02-28", "2020-03-31"])
        np.testing.assert_allclose(stats.monthly["Return"], [0.1, -0.1, 0.3])
        summary = stats.summary["All"]
        self.assertAlmostEqual(summary["Sharpe"], 0.1 / 0.2 * 12 ** 0.5)
        self.assertAlmostEqual(summary["Sortino"], 0.1 / (0.01 / 3) ** 0.5 * 12 ** 0.5)
        self.assertAlmostEqual(summary["CAGR"], 1.287 ** (365.25 / 90) - 1)
        self.assertAlmostEqual(stats.monthly_table.loc[2020, "Mar"], 0.3)
        self.assertTrue(np.isnan(stats.monthly_table.loc[2020, "Apr"]))
        self.assertAlmostEqual(stats.annual["Return"].iloc[0], 0.287)

    def test_drawdown(self):
        dates = pd.date_range("2020-01-01", periods=8)
        # the largest in $ and the largest in % are different ones
        stats = self.equity_statistics([80, 100, 200, 190, 170, 200, 210, 205], dates).summary["All"]
        self.assertAlmostEqual(stats["Max drawdown"], -30)
        self.assertAlmostEqual(stats["Max drawdown pct"], -0.2)
        self.assertEqual(stats["Longest drawdown days"], 3)

    def test_drawdown_still_open_at_the_end(self):
        stats = self.equity_statistics([100, 90, 95, 99], pd.date_range("2020-01-01", periods=4)).summary["All"]
        self.assertEqual(stats["Longest drawdown days"], 3)

    def test_account_lost(self):
        stats = self.equity_statistics([100, -50, -80], ["2020-01-31", "2020-02-28", "2020-03-31"]).summary["All"]
        self.assertEqual(stats["CAGR"], -1)
        self.assertTrue(np.isnan(stats["Sharpe"]) and np.isnan(stats["Sortino"]))

    def test_no_trades(self):
        s = run_signals(self.flat([10] * 100), buy=[], sell=[])
        stats = s.statistics.summary["All"]
        for name in ("Net profit", "Trades", "Total return", "CAGR", "Max drawdown", "Longest drawdown days", "Time in market"):
            self.assertEqual(stats[name], 0, name)
        for name in ("Win rate", "Profit factor", "Sharpe", "Average trade"):
            self.assertTrue(np.isnan(stats[name]), name)
        self.assertEqual(len(s.statistics.by_symbol), 0)
        self.assertIn("Net profit", repr(s.statistics))

    def test_only_wins(self):
        stats = run_signals(self.flat([10, 12, 12]), buy=[0], sell=[1]).statistics.summary["All"]
        self.assertEqual(stats["Profit factor"], np.inf)

    def test_skipped_trades_do_not_count(self):
        s = run_signals(self.flat([10, 12, 12]), buy=[0], sell=[1], settings={"start_amount": 50})
        self.assertEqual(len(s.trade_list), 1)
        self.assertEqual(s.statistics.summary.loc["Trades", "All"], 0)

    def test_each_run_keeps_its_own_result(self):
        class Strategy(bt.Backtest):
            def logic(self, current_asset, cond):
                cond.buy = pd.Series([True, False, False], current_asset.index)
                cond.sell = pd.Series([False, True, False], current_asset.index)

        s = Strategy("twice", settings=settings_for({"position_size_type": "share", "position_size_value": 10}))
        reader = ReaderFactory("at", {"X": self.flat([10, 12, 12])})
        first = s.run(reader)
        self.assertIs(first.statistics, first.statistics)
        s.settings = settings_for({"position_size_type": "share", "position_size_value": 20})
        second = s.run(reader)
        self.assertEqual(first.statistics.summary.loc["Net profit", "All"], 20)
        self.assertEqual(second.statistics.summary.loc["Net profit", "All"], 40)
        self.assertEqual(first.settings.position_size_value, 10)
        self.assertFalse(hasattr(s, "trade_list"))



class Signals(bt.Backtest):
    """Buys on the first bar and sells on the second, for every asset."""
    def logic(self, current_asset, cond):
        bars = pd.Series(range(len(current_asset)), current_asset.index)
        cond.buy, cond.sell = bars == 0, bars == 1


class TestBenchmark(unittest.TestCase):
    def run_assets(self, assets, start_amount=100):
        s = Signals("benchmark", settings=settings_for(
            {"start_amount": start_amount, "position_size_type": "share", "position_size_value": 1}))
        return s.run(ReaderFactory("at", assets))

    def test_one_asset(self):
        result = self.run_assets({"X": TestSmallCases.flat([10, 12, 9, 15])})
        stats = result.statistics
        np.testing.assert_allclose(stats.benchmark, [100, 120, 90, 150])
        summary = stats.summary
        self.assertAlmostEqual(summary.loc["Total return", "Benchmark"], 0.5)
        self.assertAlmostEqual(summary.loc["Max drawdown", "Benchmark"], -30)
        self.assertAlmostEqual(summary.loc["Time in market", "Benchmark"], 1)
        # one share bought at 10 and sold at 12: All's CAGR minus the benchmark's, per year
        self.assertAlmostEqual(summary.loc["Total return", "All"], 0.02)
        self.assertEqual(summary.loc["Excess CAGR", "All"],
                         summary.loc["CAGR", "All"] - summary.loc["CAGR", "Benchmark"])
        self.assertLess(summary.loc["Excess CAGR", "All"], 0)
        self.assertTrue(summary.loc["Net profit":, "Benchmark"].isna().all())

    def test_an_asset_that_starts_later_waits_as_cash(self):
        x = TestSmallCases.flat([10, 20, 20, 20])
        y = TestSmallCases.flat([5, 10], start=x.index[2])
        stats = self.run_assets({"X": x, "Y": y}).statistics
        # 50 buys 5 X at 10, the other 50 stays cash until it buys 10 Y at 5
        np.testing.assert_allclose(stats.benchmark, [100, 150, 150, 200])
        self.assertAlmostEqual(stats.summary.loc["Total return", "Benchmark"], 1)

    def test_custom_benchmark(self):
        result = self.run_assets({"X": TestSmallCases.flat([10, 12, 9, 15])})
        dates = result.portfolio.close.index
        # the third date is missing and takes the second's price, the first is before the run
        index = pd.Series([1, 40, 50, 60], index=[dates[0] - pd.Timedelta(days=3), dates[0], dates[1], dates[3]])
        stats = result.with_benchmark(index)
        np.testing.assert_allclose(stats.benchmark, [100, 125, 125, 150])
        self.assertAlmostEqual(stats.summary.loc["Total return", "Benchmark"], 0.5)
        # the default stays the run's own assets
        np.testing.assert_allclose(result.statistics.benchmark, [100, 120, 90, 150])


if __name__ == "__main__":
    unittest.main()
