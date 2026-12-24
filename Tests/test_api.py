"""
Checks the chart's endpoints in Middleware/routes.py with Flask's test client, on the prices in
Tests/MultiCharts/data: prices, strategies and runs. Runs go to a temporary folder and run inside
the request (BT_WORKERS=0).

Run from the repo root:
    python -m unittest Tests.test_api
"""
import dataclasses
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
from Backtest.settings import Settings
from main import StrategySMALong
from Middleware import app

FOLDER = os.path.join("Tests", "MultiCharts", "data")


class Sized(StrategySMALong):
    """Puts 5% of equity into each trade."""
    def __init__(self, name, **kwargs):
        super().__init__(name, **kwargs)
        self.custom_stop_size = pd.Series(0.05, index=pd.date_range("1960-01-01", "2030-01-01"))


class TestApi(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = tempfile.mkdtemp()
        app.config.update(TESTING=True, BT_READER="csv_files", BT_DATA=FOLDER, BT_RUNS=cls.runs, BT_WORKERS=0,
                          BT_STRATEGIES={"SMA long": "main:StrategySMALong"})
        cls.client = app.test_client()
        response = cls.client.post("/api/runs", json={"strategy": "SMA long", "settings": {"buy_on": "Open", "buy_delay": 1}})
        assert response.status_code == 202, response.get_data(as_text=True)
        cls.run_id = response.get_json()["id"]
        cls.result = StrategySMALong("x", settings=Settings(buy_on="Open", buy_delay=1)).run(
            ReaderFactory("csv_files", FOLDER))
        cls.expected = cls.result.trade_list

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.runs)

    def get(self, url, status=200):
        response = self.client.get(url)
        self.assertEqual(response.status_code, status, response.get_data(as_text=True))
        return response.get_json()

    def test_symbols_are_the_files(self):
        expected = sorted(name.split(".csv")[0] for name in os.listdir(FOLDER))
        self.assertEqual(self.get("/api/symbols"), expected)

    def test_bars_are_the_csv(self):
        csv = pd.read_csv(os.path.join(FOLDER, "AAPL.csv"), index_col="Date", parse_dates=True)
        bars = pd.DataFrame(self.get("/api/bars/AAPL"))
        self.assertEqual(len(bars), len(csv))
        self.assertEqual(bars["time"].tolist(), csv.index.strftime("%Y-%m-%d").tolist())
        for name in ("open", "high", "low", "close", "volume"):
            np.testing.assert_allclose(bars[name], csv[name.capitalize()], err_msg=name)

    def test_start_and_end_are_included(self):
        bars = self.get("/api/bars/AAPL?start=2020-01-02&end=2020-01-31")
        self.assertEqual((bars[0]["time"], bars[-1]["time"]), ("2020-01-02", "2020-01-31"))
        self.assertEqual(len(bars), 21)

    def test_unknown_symbol_and_bad_dates(self):
        self.get("/api/bars/NOPE", status=404)
        self.get("/api/bars/AAPL?start=yesterday-ish", status=400)

    def test_chart_page(self):
        page = self.client.get("/chart").get_data(as_text=True)
        self.assertIn("lightweight-charts@5.4.0", page)
        self.assertIn("https://www.tradingview.com/", page)
        self.assertIn('id="strategy"', page)

    def test_strategies(self):
        self.assertEqual(self.get("/api/strategies"), ["SMA long"])

    def test_a_finished_run_has_its_statistics(self):
        run = self.get(f"/api/runs/{self.run_id}")
        self.assertEqual(run["state"], "done", run.get("error"))
        self.assertIn("Net profit", run["statistics"]["All"])
        self.assertIn(self.run_id, [listed["id"] for listed in self.get("/api/runs")])

    def test_the_list_of_runs(self):
        listed = next(run for run in self.get("/api/runs") if run["id"] == self.run_id)
        self.assertEqual((listed["strategy"], listed["params"]), ("SMA long", {}))
        # only the settings that were changed
        self.assertEqual(listed["settings"], {name: value for name, value in {"buy_on": "Open", "buy_delay": 1}.items()
                                              if value != getattr(Settings(), name)})
        summary = self.result.statistics.summary["All"]
        for statistic in listed["statistics"]:
            self.assertAlmostEqual(statistic["value"], summary[statistic["name"]], msg=statistic["name"])
        self.assertEqual((listed["statistics"][0]["name"], listed["statistics"][0]["unit"]), ("Net profit", "money"))

    def test_trades_of_a_symbol_are_the_trade_list(self):
        trades = pd.DataFrame(self.get(f"/api/runs/{self.run_id}/trades?symbol=AAPL"))
        expected = self.expected[(self.expected[C.SYMBOL] == "AAPL") & (self.expected[C.WEIGHT] > 0)]
        expected = expected.sort_values(C.DATE_ENTRY, kind="stable")
        self.assertEqual(len(trades), len(expected))
        self.assertEqual(trades["entry_time"].tolist(), expected[C.DATE_ENTRY].dt.strftime("%Y-%m-%d").tolist())
        np.testing.assert_allclose(trades["entry_price"], expected[C.ENTRY_PRICE])
        np.testing.assert_allclose(trades["shares"], expected[C.WEIGHT])
        np.testing.assert_allclose(trades["profit"], expected[C.DOLLAR_PROFIT])
        np.testing.assert_allclose(trades["return"], expected[C.PCT_PROFIT])
        np.testing.assert_allclose(trades["days"], pd.to_timedelta(expected[C.TRADE_DURATION]) / pd.Timedelta(days=1))
        closed = expected[C.DATE_EXIT] != "Open"
        self.assertEqual(trades.loc[closed.values, "exit_time"].tolist(),
                         pd.to_datetime(expected.loc[closed, C.DATE_EXIT]).dt.strftime("%Y-%m-%d").tolist())

    def test_an_open_trade_has_no_exit_time(self):
        trades = self.get(f"/api/runs/{self.run_id}/trades")
        still_open = [trade for trade in trades if trade["exit_time"] is None]
        self.assertEqual(len(still_open), ((self.expected[C.DATE_EXIT] == "Open") & (self.expected[C.WEIGHT] > 0)).sum())
        self.assertGreater(len(still_open), 0)

    def test_equity(self):
        equity = pd.DataFrame(self.get(f"/api/runs/{self.run_id}/equity"))
        saved = pd.read_csv(os.path.join(self.runs, self.run_id, "equity.csv"))
        self.assertEqual(set(equity), {"time", "value", "benchmark", "drawdown"})
        self.assertEqual(equity["time"].tolist(), saved["Date"].str[:10].tolist())
        for name, column in (("value", "Equity"), ("benchmark", "Benchmark"), ("drawdown", "Drawdown_pct")):
            np.testing.assert_allclose(equity[name], saved[column], err_msg=name)

    def test_statistics(self):
        from Backtest.statistics import UNITS
        statistics = self.get(f"/api/runs/{self.run_id}/statistics")
        summary = self.result.statistics.summary
        self.assertEqual(statistics["columns"], list(summary.columns))
        self.assertEqual([row["name"] for row in statistics["rows"]], list(summary.index))
        # a new statistic needs a unit, so the page can show it
        self.assertEqual(set(summary.index) - set(UNITS), set())
        row = next(row for row in statistics["rows"] if row["name"] == "Net profit")
        self.assertEqual(row["unit"], "money")
        self.assertAlmostEqual(row["values"]["All"], summary.loc["Net profit", "All"])

    def test_results_by_symbol(self):
        result = self.get(f"/api/runs/{self.run_id}/symbols")
        expected = self.result.statistics.by_symbol
        self.assertEqual([row["symbol"] for row in result["rows"]], expected.index.tolist())
        for name in [statistic["name"] for statistic in result["statistics"]]:
            values = [np.nan if row["values"][name] is None else float(row["values"][name]) for row in result["rows"]]
            np.testing.assert_allclose(values, expected[name], err_msg=name)

    def test_settings_are_the_dataclass(self):
        fields = {field["name"]: field for field in self.get("/api/settings")}
        defaults = Settings()
        for name, field in fields.items():
            self.assertEqual(field["default"], getattr(defaults, name), name)
        self.assertEqual(fields["buy_on"]["choices"], ["Open", "High", "Low", "Close"])
        self.assertEqual(fields["buy_delay"]["type"], "int")
        self.assertEqual(list(fields), [field.name for field in dataclasses.fields(Settings)])
        self.assertEqual(fields["position_size_type"]["choices"], ["pct", "share", "amount", "custom"])
        self.assertEqual(fields["backtest_engine"]["choices"], ["pandas", "spark"])
        self.assertIn("live trading", fields["use_complete_candles_only"]["note"])
        self.assertEqual([name for name, field in fields.items() if not field["note"]], [], "settings without a tooltip")

    def post(self, url, **body):
        response = self.client.post(url, json=body)
        return response.status_code, response.get_json()

    def test_custom_sizes(self):
        settings = {"position_size_type": "custom"}
        for url, body in (("/api/runs", {"settings": settings}),
                          ("/api/optimizations", {"grid": {"position_size_type": ["pct", "custom"]}})):
            with self.subTest(url=url):
                status, answer = self.post(url, strategy="SMA long", **body)
                self.assertEqual(status, 400)
                self.assertIn("doesn't set self.custom_stop_size", answer["error"])

        strategies = {"Sized": "Tests.test_api:Sized"}
        with mock.patch.dict(app.config, BT_STRATEGIES=strategies):
            status, answer = self.post("/api/runs", strategy="Sized", settings=settings)
            self.assertEqual(status, 202, answer)
            run = self.get(f"/api/runs/{answer['id']}")
        self.assertEqual(run["state"], "done", run["error"] if run["state"] == "failed" else "")
        expected = Sized("x", settings=Settings(**settings)).run(ReaderFactory("csv_files", FOLDER))
        self.assertAlmostEqual(run["statistics"]["All"]["Net profit"], expected.statistics.summary.loc["Net profit", "All"])
        self.assertNotEqual(run["statistics"]["All"]["Net profit"], 0)

    def test_spark_needs_java(self):
        body = {"strategy": "SMA long", "settings": {"backtest_engine": "spark"}}
        with mock.patch.dict(os.environ), mock.patch("shutil.which", return_value=None):
            os.environ.pop("JAVA_HOME", None)
            status, answer = self.post("/api/runs", **body)
            self.assertEqual(status, 400)
            self.assertIn("needs Java", answer["error"])
        # the preview doesn't use the engine
        spark, pandas = (self.post("/api/preview", symbol="AAPL", strategy="SMA long", settings=settings)[1]
                         for settings in (body["settings"], {}))
        self.assertGreater(len(pandas["signals"]), 0)
        self.assertEqual(spark, pandas)

    def test_strategy_params(self):
        self.assertEqual(self.get("/api/strategies/SMA long"), {"name": "SMA long", "params": [
            {"name": "fast", "type": "int", "default": 5}, {"name": "slow", "type": "int", "default": 25}]})
        self.assertIn("error", self.get("/api/strategies/nope", status=404))

    def test_a_run_with_params(self):
        response = self.client.post("/api/runs", json={"strategy": "SMA long", "params": {"fast": 10},
                                                      "settings": {"buy_on": "Open", "buy_delay": 1}})
        self.assertEqual(response.status_code, 202, response.get_data(as_text=True))
        run = self.get(f"/api/runs/{response.get_json()['id']}")
        self.assertEqual((run["strategy"], run["params"]), ("SMA long", {"fast": 10}))
        self.assertEqual(run["settings"]["buy_on"], "Open")
        strategy = StrategySMALong("x", settings=Settings(buy_on="Open", buy_delay=1))
        strategy.fast = 10
        expected = strategy.run(ReaderFactory("csv_files", FOLDER)).statistics.summary.loc["Net profit", "All"]
        self.assertAlmostEqual(run["statistics"]["All"]["Net profit"], expected)
        self.assertNotAlmostEqual(expected, self.get(f"/api/runs/{self.run_id}")["statistics"]["All"]["Net profit"])

    def test_the_report(self):
        report = self.get(f"/api/runs/{self.run_id}/report")
        statistics = self.result.statistics
        table = statistics.monthly_table
        self.assertEqual(report["monthly"]["months"], list(table.columns))
        self.assertEqual([row["year"] for row in report["monthly"]["rows"]], table.index.tolist())
        np.testing.assert_allclose(np.array([row["values"] for row in report["monthly"]["rows"]], dtype=float), table)
        yearly = pd.DataFrame(report["yearly"])
        np.testing.assert_allclose(yearly["value"], statistics.annual["Return"])
        # the benchmark's years multiply to its whole return
        self.assertAlmostEqual((1 + yearly["benchmark"]).prod() * Settings().start_amount, statistics.benchmark.iloc[-1], 4)

        closed = self.expected[(self.expected[C.WEIGHT] > 0) & (self.expected[C.DATE_EXIT] != "Open")]
        for name, values in (("trade_returns", closed[C.PCT_PROFIT]),
                             ("days_held", closed[C.TRADE_DURATION] / pd.Timedelta(days=1))):
            with self.subTest(name=name):
                self.assertEqual(sum(bin["count"] for bin in report[name]), len(closed))
                for bin in report[name]:
                    low = -np.inf if bin["from"] is None else bin["from"]
                    high = np.inf if bin["to"] is None else bin["to"]
                    self.assertAlmostEqual(((values >= low - 1e-9) & (values < high - 1e-9)).sum(), bin["count"], msg=bin)
        self.get("/api/runs/0123456789ab/report", status=404)

    def test_histogram(self):
        from Middleware.report import histogram
        self.assertEqual(histogram([]), [])
        self.assertEqual(histogram([np.nan, 3, 3]), [{"from": 3.0, "to": 3.1, "count": 2}])
        self.assertEqual(histogram([0, 0]), [{"from": 0.0, "to": 1.0, "count": 2}])
        # round edges with one at 0, and an empty bar between
        self.assertEqual(histogram([-1, 0, 1, 1], bins=3), [{"from": -1.0, "to": 0.0, "count": 1},
                                                           {"from": 0.0, "to": 1.0, "count": 1},
                                                           {"from": 1.0, "to": 2.0, "count": 2}])
        # one far value shares the last bar
        bins = histogram([*range(200), 10000])
        self.assertIsNone(bins[-1]["to"])
        self.assertEqual(sum(bin["count"] for bin in bins), 201)
        self.assertLess(len(bins), 42)

    def test_bad_runs(self):
        self.assertEqual(self.client.post("/api/runs", json={"strategy": "nope"}).status_code, 400)
        self.assertEqual(self.client.post("/api/runs", json={"strategy": "SMA long",
                                                             "settings": {"margin": 2}}).status_code, 400)
        self.assertEqual(self.client.post("/api/runs", json={"strategy": "SMA long",
                                                             "settings": {"nope": 1}}).status_code, 400)
        self.assertEqual(self.client.post("/api/runs", data="not json").status_code, 400)
        for params in ({"fast": 1.5}, {"fast": "10"}, {"fast": True}, {"logic": 1}, {"nope": 1}):
            with self.subTest(params=params):
                response = self.client.post("/api/runs", json={"strategy": "SMA long", "params": params})
                self.assertEqual(response.status_code, 400)
                self.assertIn("error", response.get_json())
        self.get("/api/runs/0123456789ab", status=404)
        self.get("/api/runs/0123456789ab/trades", status=404)


if __name__ == "__main__":
    unittest.main()
