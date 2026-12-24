"""
Checks the chart's live preview: cond.plot, the plots and signals of Middleware/preview.py against a
backtest, and that edited code is used without a restart (Middleware/strategy_code.py).

Run from the repo root:
    python -m unittest Tests.test_preview
"""
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.indicators import SMA
from Backtest.processing import Cond
from Backtest.settings import Settings
from main import StrategySMALong
from Middleware import app
from Middleware.preview import preview
from Middleware.strategy_code import code_hash, load_strategy, version
from Tests.test_universe import TopMomentum

FOLDER = os.path.join("Tests", "MultiCharts", "data")
DATA = {"reader": "csv_files", "path": FOLDER}
SETTINGS = {"buy_on": "Open", "buy_delay": 1}

LIVE = '''
from Backtest.platform_core import Backtest
from Backtest.indicators import SMA

class Live(Backtest):
    fast = {fast}

    def logic(self, current_asset, cond):
        print("printed by the strategy")
        line = SMA(current_asset, "Close", self.fast)()
        cond.buy = current_asset["Close"] > line
        cond.sell = current_asset["Close"] < line
        cond.plot("{name}", line)
'''


class StopAndTarget(StrategySMALong):
    def postprocessing(self, data, cond):
        cond.apply_stop(C.BUY, data, data[C.CLOSE] * 0.05)
        cond.apply_target(C.BUY, data, data[C.CLOSE] * 0.1)


class Hangs(StrategySMALong):
    def logic(self, current_asset, cond):
        while True:
            pass


class TestPlot(unittest.TestCase):
    def setUp(self):
        self.series = pd.Series([1.0, 2.0], index=pd.date_range("2020-01-01", periods=2))

    def test_bad_plots_are_refused(self):
        cond = Cond()
        cond.plot("a", self.series)
        with self.assertRaisesRegex(ValueError, "already"):
            cond.plot("a", self.series)
        with self.assertRaisesRegex(TypeError, "Call the indicator"):
            cond.plot("b", SMA(pd.DataFrame({"Close": self.series}), "Close", 1))
        with self.assertRaisesRegex(TypeError, "numbers"):
            cond.plot("c", self.series.astype(str))
        cond._check(self.series.index)
        with self.assertRaisesRegex(ValueError, "same dates"):
            cond._check(self.series.index[:1])


class TestPreview(unittest.TestCase):
    def check_signals(self, path, strategy):
        """The preview's signals are the entries and exits of a backtest, skipped entries included."""
        result = preview({"strategy": path, "settings": SETTINGS, "data": DATA}, "AAPL")
        self.assertNotIn("error", result, result.get("traceback"))
        trades = strategy("x", settings=Settings(**SETTINGS)).run(ReaderFactory(**{
            "file_type": "csv_files", "path_or_data": FOLDER})).trade_list
        trades = trades[trades[C.SYMBOL] == "AAPL"].sort_values(C.DATE_ENTRY)
        closed = trades[trades[C.DATE_EXIT] != "Open"]
        for side, dates, prices in ((C.BUY, trades[C.DATE_ENTRY], trades[C.ENTRY_PRICE]),
                                    (C.SELL, pd.to_datetime(closed[C.DATE_EXIT]), closed[C.EXIT_PRICE])):
            signals = [signal for signal in result["signals"] if signal["side"] == side]
            self.assertGreater(len(signals), 0)
            self.assertEqual([signal["time"] for signal in signals], dates.dt.strftime("%Y-%m-%d").tolist())
            np.testing.assert_allclose([signal["price"] for signal in signals], prices)
        return result

    def test_signals_and_plots(self):
        result = self.check_signals("main:StrategySMALong", StrategySMALong)
        prices = pd.read_csv(os.path.join(FOLDER, "AAPL.csv"), index_col="Date", parse_dates=True)
        self.assertEqual(result["times"], prices.index.strftime("%Y-%m-%d").tolist())
        self.assertEqual([(plot["name"], plot["pane"]) for plot in result["plots"]],
                         [("SMA fast", "price"), ("SMA slow", "price")])
        for plot, period in zip(result["plots"], (5, 25)):
            np.testing.assert_allclose(np.array(plot["values"], dtype=float), SMA(prices, "Close", period)())

    def test_stops_and_targets(self):
        self.check_signals("Tests.test_preview:StopAndTarget", StopAndTarget)

    def test_a_universe(self):
        self.check_signals("Tests.test_universe:TopMomentum", TopMomentum)

    def test_a_strategy_that_hangs_is_stopped(self):
        result = preview({"strategy": "Tests.test_preview:Hangs", "data": DATA}, "AAPL", timeout=5)
        self.assertIn("more than 5 seconds", result["error"])

    def test_a_backtest_keeps_no_plots(self):
        from Backtest.engines import PandasEngine
        run = StrategySMALong("x")
        asset = ReaderFactory("csv_files", FOLDER).read_data("AAPL.csv")
        result = PandasEngine._processing(asset, run.settings, run.logic, run.postprocessing)
        self.assertEqual(result.plots, [])


class TestEditedCode(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder)
        sys.path.append(self.folder)
        self.addCleanup(sys.path.remove, self.folder)
        environment = mock.patch.dict(os.environ, {"BT_CODE": self.folder})
        environment.start()
        self.addCleanup(environment.stop)
        self.addCleanup(sys.modules.pop, "live_code", None)
        app.config.update(TESTING=True, BT_READER="csv_files", BT_DATA=FOLDER,
                          BT_STRATEGIES={"Live": "live_code:Live"})
        self.client = app.test_client()
        self.write(LIVE.format(fast=5, name="first"))

    def write(self, text):
        with open(os.path.join(self.folder, "live_code.py"), "w") as file:
            file.write(text)

    def preview(self, **values):
        response = self.client.post("/api/preview", json={"strategy": "Live", "symbol": "AAPL", **values})
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True))
        return response.get_json()

    def test_an_edit_is_used_at_once(self):
        path = "live_code:Live"
        self.assertEqual(load_strategy(path).fast, 5)
        before = version(), code_hash(path)
        self.assertEqual(self.preview()["plots"][0]["name"], "first")
        self.write(LIVE.format(fast=100, name="second"))
        self.assertNotEqual(version(), before[0])
        self.assertNotEqual(code_hash(path), before[1])
        self.assertEqual(self.client.get("/api/strategies/Live").get_json()["params"][0]["default"], 100)
        self.assertEqual(self.preview()["plots"][0]["name"], "second")

    def test_broken_code_is_an_answer(self):
        self.write("class Live(\n")
        self.assertIn("SyntaxError", self.preview()["error"])
        self.assertEqual(self.client.get("/api/strategies/Live").status_code, 400)
        # another size than the fixed code: Python takes a file of the same size, saved in the same second, as unchanged
        self.write(LIVE.format(fast=5, name="fixed").replace("self.fast)", "self.nope_nope)"))
        result = self.preview()
        self.assertIn("nope", result["error"])
        self.assertIn("live_code.py", result["traceback"])
        self.write(LIVE.format(fast=5, name="fixed"))
        result = self.preview()
        self.assertNotIn("error", result, result.get("traceback"))
        self.assertEqual(result["plots"][0]["name"], "fixed")

    def test_bad_requests(self):
        self.assertIn("margin", self.preview(settings={"margin": 2})["error"])
        for body, status in (({"strategy": "nope", "symbol": "AAPL"}, 400), ({"strategy": "Live", "symbol": "NO"}, 404)):
            self.assertEqual(self.client.post("/api/preview", json=body).status_code, status)

    def test_code_events(self):
        response = self.client.get("/api/code")
        events = response.response
        text = "".join(chunk if isinstance(chunk, str) else chunk.decode() for chunk in (next(events), next(events)))
        self.assertIn(f"data: {version()}", text)
        self.write(LIVE.format(fast=100, name="second"))
        chunk = next(events)
        self.assertIn(f"data: {version()}", chunk if isinstance(chunk, str) else chunk.decode())
        response.close()

    def test_a_worker_runs_the_edited_code(self):
        from Middleware.runs import RunService
        runs = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, runs)
        with mock.patch.dict(os.environ, {"PYTHONPATH": self.folder}):
            service = RunService(runs, workers=1)
            self.addCleanup(service.close)
            counts = []
            for fast in (5, 100):
                self.write(LIVE.format(fast=fast, name="line"))
                run_id = service.submit({"strategy": "live_code:Live", "data": DATA})
                service._pool.shutdown(wait=True)
                service._pool = None if fast == 100 else service._pool
                self.assertEqual(service.status(run_id)["state"], "done", service.status(run_id).get("error"))
                counts.append(len(service.trades(run_id)))
        self.assertGreater(counts[0], counts[1])


if __name__ == "__main__":
    unittest.main()
