"""
Checks Middleware/runs.py: a run is saved and read back as the strategy gave it, a failing run
keeps its error, bad specs are refused, and runs left by a stopped server are marked failed.

Run from the repo root:
    python -m unittest Tests.test_runs
"""
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from main import StrategySMALong
from Middleware.runs import RunNotDone, RunNotFound, RunService

DATA = {"reader": "csv_files", "path": os.path.join("Tests", "MultiCharts", "data")}
SPEC = {"strategy": "main:StrategySMALong", "settings": {"buy_on": "Open", "buy_delay": 1}, "data": DATA}


class Broken(StrategySMALong):
    def logic(self, current_asset, cond):
        raise RuntimeError("broken on purpose")


class TestRuns(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.mkdtemp()
        cls.service = RunService(cls.folder, workers=0)
        cls.run_id = cls.service.submit(SPEC)
        cls.expected = StrategySMALong("x", settings=Settings(buy_on="Open", buy_delay=1)).run(
            ReaderFactory(DATA["reader"], DATA["path"]))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.folder)

    def test_a_run_is_saved_as_it_ran(self):
        status = self.service.status(self.run_id)
        self.assertEqual(status["state"], "done", status.get("error"))
        trades = self.service.trades(self.run_id)
        expected = self.expected.trade_list
        self.assertEqual(len(trades), len(expected))
        self.assertTrue((trades[C.DATE_ENTRY].values == expected[C.DATE_ENTRY].values).all())
        pd.testing.assert_series_equal(trades[C.ENTRY_PRICE], expected[C.ENTRY_PRICE])
        pd.testing.assert_series_equal(trades[C.DOLLAR_PROFIT], expected[C.DOLLAR_PROFIT])
        self.assertEqual(len(self.service.trades(self.run_id, "AAPL")),
                         (expected[C.SYMBOL] == "AAPL").sum())
        equity = self.service.equity(self.run_id)
        statistics = self.expected.statistics
        for column, expected in (("Equity", self.expected.portfolio.equity_curve),
                                 ("Benchmark", statistics.benchmark),
                                 ("Drawdown_pct", statistics.drawdown["Drawdown_pct"])):
            pd.testing.assert_series_equal(equity[column], expected, check_names=False, check_freq=False,
                                           check_index_type=False, obj=column)
        self.assertAlmostEqual(self.service.statistics(self.run_id)["All"]["Net profit"],
                               self.expected.statistics.summary.loc["Net profit", "All"])
        self.assertIsNone(self.service.universe(self.run_id))

    def test_the_spec_has_every_setting(self):
        settings = self.service.spec(self.run_id)["settings"]
        self.assertEqual(Settings(**settings), Settings(buy_on="Open", buy_delay=1))

    def test_the_code_is_kept(self):
        with open("main.py", "rb") as file:
            content = file.read()
        with open(os.path.join(self.folder, self.run_id, "strategy.txt"), "rb") as file:
            self.assertEqual(file.read(), content)
        self.assertEqual(self.service.code(self.run_id), self.service.code_now(self.run_id))
        self.assertEqual(self.service.status(self.run_id)["code"], hashlib.sha1(content).hexdigest()[:12])

    def test_an_edit_while_the_run_is_queued(self):
        # the run uses the code it finds when it starts, so that is what must be kept
        from Middleware.runs import _check, _execute
        code = tempfile.mkdtemp()
        path = os.path.join(code, "queued_code.py")

        def write(fast):
            with open(path, "w") as file:
                file.write(f"from main import StrategySMALong\n\nclass Queued(StrategySMALong):\n    fast = {fast}\n")
        sys.path.append(code)
        try:
            with mock.patch.dict(os.environ, {"BT_CODE": code}):
                write(5)
                spec = _check({**SPEC, "strategy": "queued_code:Queued"})
                run_id, folder = self.service._create(spec)
                self.assertIn("fast = 5", self.service.code(run_id))
                write(10)
                _execute(spec, folder)
                status = self.service.status(run_id)
                self.assertEqual(status["state"], "done", status.get("error"))
                self.assertIn("fast = 10", self.service.code(run_id))
                ten = self.service.submit({**SPEC, "params": {"fast": 10}})
                self.assertEqual(self.service.statistics(run_id), self.service.statistics(ten))
            os.remove(path)
            self.assertIsNone(self.service.code_now(run_id))
            self.assertIn("fast = 10", self.service.code(run_id))
        finally:
            sys.path.remove(code)
            sys.modules.pop("queued_code", None)
            shutil.rmtree(code)

    def test_a_failing_run_keeps_its_error(self):
        run_id = self.service.submit({**SPEC, "strategy": "Tests.test_runs:Broken"})
        status = self.service.status(run_id)
        self.assertEqual(status["state"], "failed")
        self.assertIn("broken on purpose", status["error"])
        with self.assertRaises(RunNotDone):
            self.service.trades(run_id)

    def test_bad_specs_are_refused(self):
        before = len(os.listdir(self.folder))
        for spec in ({**SPEC, "strategy": "main:Nope"},
                     {**SPEC, "strategy": "nope"},
                     {**SPEC, "settings": {"margin": 2}},
                     {**SPEC, "params": {"logic": 1}},
                     {**SPEC, "params": {"fast": 2.5}},
                     {**SPEC, "params": {"slow": "25"}},
                     {**SPEC, "data": {"reader": "csv_files", "path": "no/such/folder"}}):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                self.service.submit(spec)
        with self.assertRaises(TypeError):
            self.service.submit({**SPEC, "settings": {"no_such_field": 1}})
        self.assertEqual(len(os.listdir(self.folder)), before)

    def test_infinity_is_saved_as_text(self):
        from Middleware.runs import _summary_json
        summary = pd.DataFrame({"All": {"Profit factor": np.inf, "Sharpe": np.nan, "Net profit": 5.0}})
        self.assertEqual(_summary_json(summary),
                         {"All": {"Profit factor": "inf", "Sharpe": None, "Net profit": 5.0}})

    def test_strategy_params(self):
        from Middleware.runs import strategy_params
        from Tests.test_universe import TopMomentum
        self.assertEqual(strategy_params(StrategySMALong), {"fast": 5, "slow": 25})
        # universe_size only with a universe
        self.assertEqual(strategy_params(TopMomentum)["universe_size"], 2)

    def test_unknown_ids_are_refused(self):
        for run_id in ("0123456789ab", "../../etc", ""):
            with self.subTest(run_id=run_id), self.assertRaises(RunNotFound):
                self.service.status(run_id)

    def test_runs_left_by_a_stopped_server_are_failed(self):
        folder = tempfile.mkdtemp()
        try:
            os.makedirs(os.path.join(folder, "aaaaaaaaaaaa"))
            with open(os.path.join(folder, "aaaaaaaaaaaa", "status.json"), "w") as file:
                json.dump({"id": "aaaaaaaaaaaa", "state": "running"}, file)
            status = RunService(folder, workers=0).status("aaaaaaaaaaaa")
            self.assertEqual(status["state"], "failed")
            self.assertIn("interrupted", status["error"])
        finally:
            shutil.rmtree(folder)

    def test_a_run_in_a_worker(self):
        folder = tempfile.mkdtemp()
        service = RunService(folder, workers=1)
        try:
            run_id = service.submit(SPEC)
            for _ in range(300):
                if service.status(run_id)["state"] in ("done", "failed"):
                    break
                time.sleep(0.2)
            self.assertEqual(service.status(run_id)["state"], "done", service.status(run_id).get("error"))
            self.assertEqual(len(service.trades(run_id)), len(self.expected.trade_list))
            self.assertEqual(service.list_runs()[0]["id"], run_id)
        finally:
            service.close()
            shutil.rmtree(folder)


if __name__ == "__main__":
    unittest.main()
