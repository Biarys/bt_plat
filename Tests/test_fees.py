"""
Checks commissions on the real data in Tests/AmiBroker/data.

Expected values are rebuilt from the trade list and csv closes, with the commission worked out
here, so they do not share any code with Backtest/portfolio.py or Backtest/results.py.

Run from the repo root:
    python -m unittest Tests.test_fees
"""
import logging
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from Tests import test_portfolio_accounting as accounting

PER_SHARE = {"commission_per_share": 0.005, "commission_min": 1}
PERCENT = {"commission_pct": 0.001}
FIXED = {"commission_min": 7}
ALL = {"commission_per_share": 0.01, "commission_pct": 0.0005, "commission_min": 3}


def commission(shares, price, rates):
    if shares == 0:
        return 0
    fee = shares * rates.get("commission_per_share", 0) + shares * price * rates.get("commission_pct", 0)
    return max(fee, rates.get("commission_min", 0))


class TestFees(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        saved = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}
        self.addCleanup(lambda: [setattr(Settings, k, v) for k, v in saved.items()])
        self.saved = saved
        Settings.backtest_engine = "pandas"

    def run_backtest(self, strategy, stock=None, **settings):
        for key, value in {**self.saved, "backtest_engine": "pandas", **settings}.items():
            setattr(Settings, key, value)
        result = strategy("fees")
        result.run(ReaderFactory("csv_file" if stock else "csv_files", accounting.data_path(stock)))
        return result

    def expected_fees(self, trades, rates):
        """Entry and exit commission per trade. A trade that is still open has not paid its exit."""
        entry = [commission(w, p, rates) for w, p in zip(trades["Weight"], trades["Entry_price"])]
        leave = [0 if date == "Open" else commission(w, p, rates)
                 for w, p, date in zip(trades["Weight"], trades["Exit_price"], trades["Date_exit"])]
        return np.array(entry), np.array(leave)

    def check_accounting(self, rates, settings=accounting.CLOSE_FILLS):
        for strategy in (accounting.LongOnly, accounting.ShortOnly, accounting.Reversal):
            with self.subTest(strategy.__name__):
                result = self.run_backtest(strategy, **rates, **settings)
                trades, closes = result.trade_list, accounting.load_closes(accounting.STOCKS)
                entry_fees, exit_fees = self.expected_fees(trades, rates)

                # equity and cash without commission, then take each one out from its own bar on
                equity, cash = accounting.rebuild_from_trades(trades, closes, Settings.start_amount)
                paid = np.zeros(len(closes))
                np.add.at(paid, closes.index.get_indexer(trades["Date_entry"]), entry_fees)
                closed = (trades["Date_exit"] != "Open").values
                np.add.at(paid, closes.index.get_indexer(pd.to_datetime(trades["Date_exit"][closed])),
                          exit_fees[closed])
                portfolio = result.portfolio
                np.testing.assert_allclose(portfolio.fees, paid, rtol=0, atol=1e-6)
                np.testing.assert_allclose(portfolio.value, equity - paid.cumsum(), rtol=0, atol=1e-4)
                np.testing.assert_allclose(portfolio.avail_amount, cash - paid.cumsum(), rtol=0, atol=1e-4)

                # the trade list says the same
                np.testing.assert_allclose(trades["Fees"], entry_fees + exit_fees, atol=1e-9)
                side = np.where(trades["Direction"] == "Long", 1, -1)
                gross = side * trades["Weight"] * (trades["Exit_price"] - trades["Entry_price"])
                np.testing.assert_allclose(trades["Dollar_profit"], gross - trades["Fees"], atol=1e-6)
                self.assertAlmostEqual(portfolio.value[-1],
                                       Settings.start_amount + trades["Dollar_profit"].sum(), delta=1e-4)
                opened = trades[trades["Weight"] > 0]
                np.testing.assert_allclose(
                    opened["Pct_profit"], opened["Dollar_profit"] / opened["Position_value"], atol=1e-9)
                self.assertGreater(paid.sum(), 0)

    def test_per_share_with_minimum(self):
        self.check_accounting(PER_SHARE)

    def test_percent(self):
        self.check_accounting(PERCENT)

    def test_fixed_per_order(self):
        self.check_accounting(FIXED)

    def test_all_together_next_open_fills(self):
        self.check_accounting(ALL, accounting.NEXT_OPEN_FILLS)

    def test_first_aapl_trade_by_hand(self):
        """20 shares at 0.005 is 0.10, so both orders pay the 1 dollar minimum."""
        trade = self.run_backtest(accounting.LongOnly, "AAPL", **PER_SHARE).trade_list.iloc[0]
        self.assertEqual((trade["Weight"], trade["Fees"]), (20, 2))
        self.assertAlmostEqual(trade["Dollar_profit"],
                               20 * (trade["Exit_price"] - trade["Entry_price"]) - 2)

    def test_investing_everything_leaves_room_for_the_commission(self):
        for rates in (PER_SHARE, PERCENT, FIXED):
            for stock in ("AAPL", "DY", "T"):
                with self.subTest(stock, rates=rates):
                    result = self.run_backtest(accounting.LongOnly, stock, pct_invest=1, **rates)
                    trades = result.trade_list
                    # nothing is held before a long only entry, so equity is all cash
                    bars = result.portfolio.close.index.get_indexer(trades["Date_entry"])
                    for weight, price, bar in zip(trades["Weight"], trades["Entry_price"], bars):
                        cash = result.portfolio.value[bar - 1]
                        # the most shares that can be paid for, found by trying
                        expected = cash // price
                        while expected * price + commission(expected, price, rates) > cash:
                            expected -= 1
                        self.assertEqual(weight, expected)
                        self.assertGreater(weight, 0)

    def test_fixed_dollar_amount(self):
        for rates in ({}, PER_SHARE, PERCENT, FIXED):
            with self.subTest(rates=rates):
                amount = {"position_size_type": "amount", "position_size_value": 2000}
                trades = self.run_backtest(accounting.LongOnly, "AAPL", **amount, **rates).trade_list
                np.testing.assert_array_equal(trades["Weight"], trades["Entry_price"].rdiv(2000) // 1)

                # the whole account: only the commission can make it smaller
                amount["position_size_value"] = Settings.start_amount
                trade = self.run_backtest(accounting.LongOnly, "AAPL", **amount, **rates).trade_list.iloc[0]
                price = trade["Entry_price"]
                expected = Settings.start_amount // price
                while expected * price + commission(expected, price, rates) > Settings.start_amount:
                    expected -= 1
                self.assertEqual(trade["Weight"], expected)


if __name__ == "__main__":
    unittest.main()
