"""
Checks that Settings refuses values a run can't use, and that it can't change during a run.

Run from the repo root:
    python -m unittest Tests.test_settings
"""
import dataclasses
import sys
import unittest

sys.path.append(sys.path[0] + "/..")
import Backtest.platform_core as bt
from Backtest.settings import Settings


class TestSettings(unittest.TestCase):
    def test_bad_values_are_refused(self):
        for bad in ({"buy_on": "open"}, {"cover_on": "Volume"}, {"sell_delay": -1}, {"short_delay": 1.5},
                    {"position_size_type": "percent"}, {"backtest_engine": "dask"},
                    {"start_amount": 0}, {"commission_pct": -0.001}, {"slippage": -0.01},
                    {"margin": 0}, {"margin": 1.5}):
            with self.subTest(**bad), self.assertRaises(ValueError):
                Settings(**bad)

    def test_cannot_be_changed(self):
        settings = Settings()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            settings.buy_delay = 1
        variant = dataclasses.replace(settings, buy_delay=1)
        self.assertEqual((settings.buy_delay, variant.buy_delay), (0, 1))

    def test_each_strategy_keeps_its_own(self):
        first, second = bt.Backtest("a", settings=Settings(pct_invest=0.5)), bt.Backtest("b")
        self.assertEqual((first.settings.pct_invest, second.settings.pct_invest), (0.5, 0.1))


if __name__ == "__main__":
    unittest.main()
