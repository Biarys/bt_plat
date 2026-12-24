"""
Checks TA-Lib indicators in a strategy: their values, the sample RSI strategy in a backtest, in the
optimizer's worker processes and in the live preview, the AmiBroker trades with TA-Lib's averages,
and the warning about gaps in the prices.

Run from the repo root:
    python -m unittest Tests.test_talib
"""
import os
import sys
import unittest
from unittest import mock

import numpy as np
import pandas as pd
import talib

sys.path.append(sys.path[0] + "/..")
from Backtest import constants as C
from Backtest import data_reader
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import SMA
from Backtest.optimizer import optimize
from Backtest.settings import Settings
from main import StrategyRSI
from Middleware.preview import preview
from Tests import test_refactored_integration as amibroker

FOLDER = os.path.join("Tests", "MultiCharts", "data")
SETTINGS = {"buy_on": "Open", "buy_delay": 1}


def wilder_rsi(close, period):
    """RSI written out bar by bar from Wilder's definition."""
    change = close.diff().to_numpy()
    gains, losses = np.clip(change, 0, None), np.clip(-change, 0, None)
    gain, loss = gains[1:period + 1].mean(), losses[1:period + 1].mean()
    values = np.full(len(close), np.nan)
    for i in range(period, len(close)):
        if i > period:
            gain = (gain * (period - 1) + gains[i]) / period
            loss = (loss * (period - 1) + losses[i]) / period
        values[i] = 100 * gain / (gain + loss)
    return pd.Series(values, index=close.index)


class TestTalib(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.prices = ReaderFactory("csv_files", FOLDER).read_data("AAPL.csv")[1]
        cls.close = cls.prices[C.CLOSE]

    def test_values(self):
        rsi = talib.RSI(self.close, 14)
        self.assertIsInstance(rsi, pd.Series)
        pd.testing.assert_series_equal(rsi, wilder_rsi(self.close, 14), check_names=False)
        np.testing.assert_allclose(talib.SMA(self.close, 20), SMA(self.prices, C.CLOSE, 20)(), atol=1e-4)

    def test_later_bars_do_not_change_earlier_values(self):
        part = self.close.iloc[:500]
        pd.testing.assert_series_equal(talib.RSI(part, 14), talib.RSI(self.close, 14).iloc[:500])

    def test_backtest(self):
        trades = StrategyRSI("x", settings=Settings(**SETTINGS)).run(
            ReaderFactory("at", {"AAPL": self.prices})).trade_list.sort_values(C.DATE_ENTRY)
        self.assertGreater(len(trades), 1)
        # an entry fills on the bar after the RSI came back above 30
        rsi = wilder_rsi(self.close, 14)
        crossed = ((rsi > 30) & (rsi.shift() <= 30)).shift(1, fill_value=False)
        self.assertTrue(crossed[trades[C.DATE_ENTRY]].all())

    def test_optimizer_workers(self):
        reader = ReaderFactory("at", {"AAPL": self.prices})
        grid = {"period": [7, 14], "oversold": [30, 35]}
        settings = Settings(**SETTINGS)
        pd.testing.assert_frame_equal(optimize(StrategyRSI, reader, grid, settings, workers=2),
                                      optimize(StrategyRSI, reader, grid, settings))

    def test_preview(self):
        result = preview({"strategy": "main:StrategyRSI", "settings": SETTINGS,
                          "data": {"reader": "csv_files", "path": FOLDER}}, "AAPL")
        self.assertNotIn("error", result, result.get("traceback"))
        self.assertGreater(len(result["signals"]), 0)
        plot, = result["plots"]
        self.assertEqual((plot["name"], plot["pane"]), ("RSI", "RSI"))
        np.testing.assert_allclose(np.array(plot["values"], dtype=float), wilder_rsi(self.close, 14))


class TalibSMA:
    """Takes the place of our SMA. Rounded, because float noise would decide between equal averages."""
    def __init__(self, time_series, col, period):
        self.close, self.period = time_series[col], period

    def __call__(self):
        return talib.SMA(self.close, self.period).round(8)


class TestAmiBrokerWithTalib(amibroker.TestRefactoredSMA):
    """The AmiBroker comparison again, with TA-Lib's averages."""
    def setUp(self):
        patch = mock.patch.object(amibroker, "SMA", mock.Mock(side_effect=TalibSMA))
        self.sma = patch.start()
        self.addCleanup(patch.stop)

    def tearDown(self):
        self.sma.assert_called()


class TestGapWarning(unittest.TestCase):
    def setUp(self):
        data_reader._warned.clear()
        self.addCleanup(data_reader._warned.clear)
        dates = pd.date_range("2020-01-01", periods=6, name=C.DATE)
        self.prices = pd.DataFrame({name: np.arange(1.0, 7) for name in (C.OPEN, C.HIGH, C.LOW, C.CLOSE, C.VOLUME)},
                                   index=dates)

    def read(self):
        return ReaderFactory("at", {"A": self.prices}).read_data("A")

    def test_a_gap_warns_once(self):
        self.prices.iloc[[2, 3], 3] = np.nan
        with self.assertLogs(data_reader.logger, "WARNING") as logs:
            name, prices = self.read()
            self.read()
        self.assertEqual(name, "A")
        self.assertIs(prices, self.prices)
        self.assertEqual(len(logs.output), 1)
        self.assertIn("A has no Close on 2 bar(s), the first on 2020-01-03", logs.output[0])

    def test_no_warning_without_a_gap(self):
        with self.assertNoLogs(data_reader.logger, "WARNING"):
            self.read()
            # before the first price and after the last one
            self.prices.iloc[[0, 5]] = np.nan
            self.read()
            self.prices[C.VOLUME] = np.nan
            self.read()


if __name__ == "__main__":
    unittest.main()
