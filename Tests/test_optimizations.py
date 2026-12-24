"""
Checks Middleware/optimizations.py and its endpoints: the rows are what optimize gives, bad grids are
refused before anything runs, a failing combination keeps its error, and an optimization stops when
it is told to or when the server ends.

Run from the repo root:
    python -m unittest Tests.test_optimizations
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.append(sys.path[0] + "/..")
from Backtest.data_reader import ReaderFactory
from Backtest.optimizer import optimize
from Backtest.settings import Settings
from main import StrategySMALong
from Middleware import app
from Middleware.optimizations import MAX_COMBINATIONS, OptimizationService

DATA = {"reader": "csv_files", "path": os.path.join("Tests", "MultiCharts", "data")}
GRID = {"fast": [5, 10], "pct_invest": [0.1, 0.2]}
SPEC = {"strategy": "main:StrategySMALong", "settings": {"buy_on": "Open", "buy_delay": 1}, "params": {"slow": 30},
        "data": DATA, "grid": GRID}
# more than finishes before a test stops it
LONG_GRID = {"fast": list(range(2, 42)), "slow": list(range(50, 60))}

# a server that ends without closing anything, once the first combination is finished
DYING_SERVER = """
import json, os, sys, time
from Middleware.optimizations import OptimizationService
folder, spec = sys.argv[1], json.loads(sys.argv[2])
service = OptimizationService(folder, workers=2)
job_id = service.submit(spec)
while not service.results(job_id):
    time.sleep(0.1)
print(job_id, flush=True)
os._exit(1)
"""


class FailsAtTen(StrategySMALong):
    def logic(self, current_asset, cond):
        if self.fast == 10:
            raise RuntimeError("ten on purpose")
        super().logic(current_asset, cond)


class TestOptimizations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = tempfile.mkdtemp()
        cls.old_config = dict(app.config)
        app.config.update(TESTING=True, BT_READER=DATA["reader"], BT_DATA=DATA["path"], BT_RUNS=cls.runs, BT_WORKERS=0,
                          BT_OPTIMIZE_WORKERS=0, BT_STRATEGIES={"SMA long": "main:StrategySMALong"})
        cls.client = app.test_client()
        StrategySMALong30 = type("StrategySMALong30", (StrategySMALong,), {"slow": 30})
        cls.expected = optimize(StrategySMALong30, ReaderFactory(DATA["reader"], DATA["path"]), GRID,
                                Settings(buy_on="Open", buy_delay=1), sort_by=None)

    @classmethod
    def tearDownClass(cls):
        app.config.clear()
        app.config.update(cls.old_config)
        shutil.rmtree(cls.runs)

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def wait(self, service, job_id, done, seconds=90):
        end = time.monotonic() + seconds
        while not done():
            self.assertLess(time.monotonic(), end, service.status(job_id))
            time.sleep(0.1)

    def check_rows(self, rows, names=None):
        self.assertEqual(len(rows), len(self.expected))
        found = {(row["values"]["fast"], row["values"]["pct_invest"]): row for row in rows}
        for _, expected in self.expected.iterrows():
            row = found[expected["fast"], expected["pct_invest"]]
            self.assertIsNone(row["error"])
            for name in names or expected.index.drop(["fast", "pct_invest"]):
                self.assertAlmostEqual(row["statistics"][name], expected[name], msg=name)

    def test_rows_are_what_optimize_gives(self):
        service = OptimizationService(self.folder, workers=0)
        job_id = service.submit(SPEC)
        status = service.status(job_id)
        self.assertEqual((status["state"], status["total"]), ("done", 4), status.get("error"))
        self.check_rows(service.results(job_id))

    def test_in_a_process_of_its_own(self):
        service = OptimizationService(self.folder, workers=2)
        job_id = service.submit(SPEC)
        self.wait(service, job_id, lambda: service.status(job_id)["state"] not in ("queued", "running"))
        self.assertEqual(service.status(job_id)["state"], "done", service.status(job_id).get("error"))
        self.check_rows(service.results(job_id))

    def test_a_failing_combination_keeps_its_error(self):
        service = OptimizationService(self.folder, workers=0)
        job_id = service.submit({**SPEC, "strategy": "Tests.test_optimizations:FailsAtTen", "grid": {"fast": [5, 10, 15]}})
        self.assertEqual(service.status(job_id)["state"], "done")
        errors = {row["values"]["fast"]: row["error"] for row in service.results(job_id)}
        self.assertEqual(errors, {5: None, 10: "RuntimeError: ten on purpose", 15: None})

    def test_stopping(self):
        service = OptimizationService(self.folder, workers=2)
        running, queued = (service.submit({**SPEC, "params": {}, "grid": LONG_GRID}) for _ in range(2))
        self.wait(service, running, lambda: service.results(running))
        self.assertEqual(service.status(queued)["state"], "queued")
        service.stop(queued)
        self.assertEqual(service.status(queued)["state"], "stopped")
        service.stop(running)
        self.wait(service, running, lambda: service.status(running)["state"] != "running", seconds=20)
        self.assertEqual(service.status(running)["state"], "stopped", service.status(running).get("error"))
        self.assertLess(len(service.results(running)), 400)
        # the queue goes on, past the one that was stopped while it waited
        after = service.submit({**SPEC, "grid": {"fast": [5]}})
        self.wait(service, after, lambda: service.status(after)["state"] == "done")
        self.assertEqual(service.results(queued), [])
        # stopping a finished one changes nothing
        service.stop(after)
        self.assertEqual(service.status(after)["state"], "done")

    def test_it_stops_when_the_server_ends(self):
        environment = {**os.environ, "PYTHONPATH": os.getcwd()}
        server = subprocess.run([sys.executable, "-c", DYING_SERVER, self.folder,
                                 json.dumps({**SPEC, "params": {}, "grid": LONG_GRID})],
                                stdout=subprocess.PIPE, text=True, env=environment, timeout=90)
        job_id = server.stdout.strip()
        path = os.path.join(self.folder, job_id, "status.json")

        def state():
            with open(path) as file:
                return json.load(file)["state"]
        end = time.monotonic() + 20
        while state() == "running" and time.monotonic() < end:
            time.sleep(0.1)
        self.assertEqual(state(), "stopped")

    def test_bad_grids_are_refused(self):
        service = OptimizationService(self.folder, workers=0)
        for grid in (None, {}, [1], {"fast": []}, {"fast": 5}, {"fast": [2.5]}, {"fast": ["5"]}, {"nope": [1]},
                     {"logic": [1]}, {"margin": [0.5, 2]}, {"buy_on": ["Open", "Nope"]},
                     {"fast": list(range(1, MAX_COMBINATIONS + 2))}):
            with self.subTest(grid=str(grid)[:50]), self.assertRaises(ValueError):
                service.submit({**SPEC, "grid": grid})
        self.assertEqual(os.listdir(self.folder), [])

    def test_the_api(self):
        body = {"strategy": "SMA long", "settings": SPEC["settings"], "params": SPEC["params"], "grid": GRID}
        response = self.client.post("/api/optimizations", json=body)
        self.assertEqual(response.status_code, 202, response.get_data(as_text=True))
        job_id = response.get_json()["id"]
        job = self.client.get(f"/api/optimizations/{job_id}").get_json()
        self.assertEqual((job["state"], job["strategy"], job["code_changed"]), ("done", "SMA long", False))
        self.assertEqual(job["grid"], [{"name": "fast", "values": [5, 10]}, {"name": "pct_invest", "values": [0.1, 0.2]}])
        self.check_rows(job["rows"], [statistic["name"] for statistic in job["statistics"]])
        listed = self.client.get("/api/optimizations").get_json()[0]
        self.assertEqual((listed["id"], listed["total"], listed["settings"]), (job_id, 4, SPEC["settings"]))
        # it isn't in the list of runs
        self.assertEqual(self.client.get("/api/runs").get_json(), [])

        self.assertEqual(self.client.post(f"/api/optimizations/{job_id}/stop").status_code, 202)
        response = self.client.post("/api/optimizations", json={**body, "grid": {"margin": [2]}})
        self.assertEqual(response.status_code, 400)
        self.assertIn("margin=2", response.get_json()["error"])
        self.assertEqual(self.client.post("/api/optimizations", json=[1]).status_code, 400)
        for response in (self.client.get("/api/optimizations/0123456789ab"),
                         self.client.post("/api/optimizations/0123456789ab/stop")):
            self.assertEqual(response.status_code, 404)


if __name__ == "__main__":
    unittest.main()
