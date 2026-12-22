"""
Checks margin on small made-up prices: only settings.margin of an entry's value is paid, the
rest is borrowed. Run 15 in test_multicharts.py checks it against MultiCharts.

Run from the repo root:
    python -m unittest Tests.test_margin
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
from Backtest.settings import Settings


def closes(values, entry_bar):
    """Every price of a bar is its close. The volume marks the bar to enter on."""
    dates = pd.bdate_range("2020-01-01", periods=len(values), name="Date")
    data = pd.DataFrame({column: values for column in (C.OPEN, C.HIGH, C.LOW, C.CLOSE)}, index=dates, dtype=float)
    data[C.VOLUME] = [2 if i == entry_bar else 1 for i in range(len(values))]
    return data


class EnterOnMarkedBar(bt.Backtest):
    side = "buy"

    def logic(self, current_asset, cond):
        setattr(cond, self.side, current_asset[C.VOLUME] == 2)


class ShortOnMarkedBar(EnterOnMarkedBar):
    side = "short"


class TestMargin(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    @staticmethod
    def run_assets(strategy, assets, **settings):
        s = strategy("margin", settings=Settings(**{"position_size_type": "pct", **settings}))
        return s.run(ReaderFactory("at", assets)).portfolio

    def test_half_margin_buys_twice_the_cash(self):
        portfolio = self.run_assets(EnterOnMarkedBar, {"X": closes([10, 12], 0)}, pct_invest=2, margin=0.5)
        self.assertEqual(portfolio.weights[0, 0], 2000)
        # 10,000 paid, 10,000 borrowed. At 12 the shares are worth 24,000
        np.testing.assert_allclose(portfolio.avail_amount, [0, 0])
        np.testing.assert_allclose(portfolio.value, [10000, 14000])

    def test_short_sets_aside_its_margin(self):
        portfolio = self.run_assets(ShortOnMarkedBar, {"X": closes([10, 8], 0)}, pct_invest=1, margin=0.5)
        self.assertEqual(portfolio.weights[0, 0], -1000)
        np.testing.assert_allclose(portfolio.avail_amount, [5000, 5000])
        np.testing.assert_allclose(portfolio.value, [10000, 12000])

    def test_losses_on_borrowed_longs_cannot_be_spent(self):
        """
        A uses half the cash. If A falls 4,000 before B enters, the 5,000 left can't pay
        for B any more, but with margin 1 it still can.
        """
        def b_shares(a_prices, margin, pct_invest):
            assets = {"A": closes(a_prices, 0), "B": closes([10, 10, 10], 2)}
            return self.run_assets(EnterOnMarkedBar, assets, pct_invest=pct_invest, margin=margin).weights[2, 1]

        self.assertEqual(b_shares([10, 10, 10], margin=0.5, pct_invest=1), 1000)
        self.assertEqual(b_shares([10, 6, 6], margin=0.5, pct_invest=1), 0)
        # paid in full, so A's loss leaves the cash as it was
        self.assertEqual(b_shares([10, 6, 6], margin=1, pct_invest=0.5), 400)


if __name__ == "__main__":
    unittest.main()
