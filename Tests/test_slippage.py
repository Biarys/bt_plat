"""
Checks slippage and spread on the real data in Tests/AmiBroker/data.

Each strategy runs without costs and then with them. The trades have to be the same, with every
fill moved against the trade by the cost worked out here. Equity and cash are rebuilt from the
trade list and csv closes, so they do not share any code with Backtest/portfolio.py.

Run from the repo root:
    python -m unittest Tests.test_slippage
"""
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from Tests import test_portfolio_accounting as accounting
from Tests.test_look_ahead import ReversalWithStops

FIXED = {"slippage": 0.02, "spread": 0.04}
PERCENT = {"slippage_pct": 0.0005, "spread_pct": 0.001}
ALL = {**FIXED, **PERCENT}
NO_COSTS = {"slippage": 0, "slippage_pct": 0, "spread": 0, "spread_pct": 0}
# two of the short files, so the test stays quick. MultiCharts runs 13a and 13b check all six
STOCKS = ["AAPL", "DY"]
STRATEGIES = (accounting.LongOnly, accounting.ShortOnly, accounting.Reversal, ReversalWithStops)


def cost(price, rates):
    """Slippage plus half the spread, per share."""
    return (rates.get("slippage", 0) + rates.get("spread", 0) / 2
            + price * (rates.get("slippage_pct", 0) + rates.get("spread_pct", 0) / 2))


class TestSlippage(accounting.AccountingTestCase):
    def run_with(self, strategy, stocks, settings, rates):
        for key, value in {**settings, **NO_COSTS, **rates}.items():
            setattr(Settings, key, value)
        frames = {stock: pd.read_csv(accounting.data_path(stock), index_col="Date", parse_dates=True)
                  for stock in stocks}
        result = strategy("slippage")
        result.run(ReaderFactory("at", frames))
        return result

    def check(self, rates, settings=accounting.CLOSE_FILLS):
        for strategy in STRATEGIES:
            with self.subTest(strategy.__name__, rates=rates, settings=settings):
                before = self.run_with(strategy, STOCKS, settings, {}).trade_list
                result = self.run_with(strategy, STOCKS, settings, rates)
                after = result.trade_list

                # the same trades, filled worse: longs pay more and get less, shorts the other way
                for column in ("Symbol", "Direction", "Date_entry", "Date_exit"):
                    np.testing.assert_array_equal(after[column], before[column])
                side = np.where(after["Direction"] == "Long", 1, -1)
                entry = before["Entry_price"].to_numpy()
                np.testing.assert_allclose(after["Entry_price"], entry + side * cost(entry, rates), atol=1e-9)
                closed = (after["Date_exit"] != "Open").to_numpy()
                exit_ = before["Exit_price"].to_numpy()
                expected_exit = np.where(closed, exit_ - side * cost(exit_, rates), exit_)
                np.testing.assert_allclose(after["Exit_price"], expected_exit, atol=1e-9)

                # equity and cash follow from the worse prices
                closes = accounting.load_closes(STOCKS)
                equity, cash = accounting.rebuild_from_trades(after, closes, Settings.start_amount)
                np.testing.assert_allclose(result.portfolio.value, equity, rtol=0, atol=1e-4)
                np.testing.assert_allclose(result.portfolio.avail_amount, cash, rtol=0, atol=1e-4)
                gross = side * after["Weight"] * (after["Exit_price"] - after["Entry_price"])
                np.testing.assert_allclose(after["Dollar_profit"], gross, atol=1e-6)

    def test_fixed_close_fills(self):
        self.check(FIXED)

    def test_percent_close_fills(self):
        self.check(PERCENT)

    def test_all_next_open_fills(self):
        self.check(ALL, accounting.NEXT_OPEN_FILLS)

    def test_one_stock_by_hand(self):
        """A long pays 0.02 slippage and 0.02 half spread on each fill, so 0.04 a share each way."""
        before = self.run_with(accounting.LongOnly, ["AAPL"], {}, {}).trade_list.iloc[0]
        after = self.run_with(accounting.LongOnly, ["AAPL"], {}, FIXED).trade_list.iloc[0]
        self.assertAlmostEqual(after["Entry_price"], before["Entry_price"] + 0.04)
        self.assertAlmostEqual(after["Exit_price"], before["Exit_price"] - 0.04)


if __name__ == "__main__":
    unittest.main()
