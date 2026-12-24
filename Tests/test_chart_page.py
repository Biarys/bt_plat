"""
Checks the chart page (/chart) in a real browser with Playwright: bars, the Run button, trade
markers, the hover line and the URL. The app runs on a free port in a thread, with runs going to
a temporary folder inside the request (BT_WORKERS=0).

The chart is a canvas, so what it draws is read with the chart's own API through page.evaluate:
candles.data(), markers.markers(), timeToCoordinate and priceToCoordinate.

Needs Playwright's Chromium, and internet, since the page loads Lightweight Charts from unpkg:
    uv sync && uv run playwright install chromium
Run from the repo root:
    python -m unittest Tests.test_chart_page
"""
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.request
from unittest import mock
from urllib.parse import parse_qs, urlparse

import pandas as pd
from werkzeug.serving import WSGIRequestHandler, make_server

sys.path.append(sys.path[0] + "/..")
from Middleware import app
from Tests.test_preview import LIVE

try:
    from playwright.sync_api import Error as PlaywrightError, sync_playwright
except ImportError:
    sync_playwright = None

FOLDER = os.path.join("Tests", "MultiCharts", "data")


class QuietHandler(WSGIRequestHandler):
    def log_request(self, *args):
        pass


def js_number(value):
    """A number as JavaScript prints it in a template string: 30, not 30.0."""
    return str(int(value)) if float(value).is_integer() else repr(float(value))


class TestChartPage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if sync_playwright is None:
            raise unittest.SkipTest("Playwright isn't installed: uv sync")
        cls.playwright = sync_playwright().start()
        try:
            cls.browser = cls.playwright.chromium.launch()
        except PlaywrightError as error:
            cls.playwright.stop()
            raise unittest.SkipTest(f"no browser for Playwright, run: uv run playwright install chromium\n{error}")

        # the watched folder, with a strategy that a test edits
        cls.code = tempfile.mkdtemp()
        cls.write_code(LIVE.format(fast=5, name="first"))
        sys.path.append(cls.code)
        cls.environment = mock.patch.dict(os.environ, {"BT_CODE": cls.code})
        cls.environment.start()
        cls.runs = tempfile.mkdtemp()
        app.config.update(TESTING=True, BT_READER="csv_files", BT_DATA=FOLDER, BT_RUNS=cls.runs, BT_WORKERS=0,
                          BT_STRATEGIES={"SMA long": "main:StrategySMALong", "Broken": "Tests.test_runs:Broken",
                                        "Live": "live_page_code:Live"})
        cls.server = make_server("127.0.0.1", 0, app, threaded=True, request_handler=QuietHandler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

        # a finished run for the tests that don't click Run themselves
        request = urllib.request.Request(f"{cls.base}/api/runs", data=json.dumps({"strategy": "SMA long"}).encode(),
                                         headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request) as response:
            cls.run_id = json.load(response)["id"]

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.browser.close()
        cls.playwright.stop()
        shutil.rmtree(cls.runs)
        cls.environment.stop()
        sys.path.remove(cls.code)
        sys.modules.pop("live_page_code", None)
        shutil.rmtree(cls.code)

    @classmethod
    def write_code(cls, text):
        with open(os.path.join(cls.code, "live_page_code.py"), "w") as file:
            file.write(text)

    def setUp(self):
        self.page = self.browser.new_page(viewport={"width": 1400, "height": 900})
        self.errors = []
        self.page.on("console", lambda message: message.type == "error" and self.errors.append(message.text))
        self.page.on("pageerror", lambda error: self.errors.append(str(error)))

    def tearDown(self):
        self.page.close()
        self.assertEqual(self.errors, [], "errors in the page")

    def api(self, path):
        with urllib.request.urlopen(f"{self.base}{path}") as response:
            return json.load(response)

    def open(self, path="/chart"):
        """Opens the page and waits for the first symbol's bars."""
        self.page.goto(f"{self.base}{path}")
        try:
            self.page.wait_for_function("typeof LightweightCharts !== 'undefined'", timeout=15000)
        except PlaywrightError:
            self.fail("Lightweight Charts didn't load from unpkg. These tests need internet")
        self.wait_for_text("#status", r"\d+ bars")
        # the strategies are listed after the bars
        self.page.wait_for_function("document.getElementById('strategy').options.length > 0")

    def wait_for_text(self, selector, pattern):
        self.page.wait_for_function(
            "([selector, pattern]) => new RegExp(pattern).test(document.querySelector(selector).textContent)",
            arg=[selector, pattern], timeout=15000)

    def text(self, selector):
        return self.page.locator(selector).text_content()

    def query(self):
        return {name: values[0] for name, values in parse_qs(urlparse(self.page.url).query).items()}

    def marker_count(self, symbol, run_id):
        trades = self.api(f"/api/runs/{run_id}/trades?symbol={symbol}")
        return sum(1 if trade["exit_time"] is None else 2 for trade in trades)

    def test_symbols_and_bars(self):
        self.open()
        symbols = self.api("/api/symbols")
        options = self.page.locator("#symbol option").all_text_contents()
        self.assertEqual(options, symbols)
        bars = self.api(f"/api/bars/{symbols[0]}")
        self.assertEqual(self.text("#status"), f"{len(bars)} bars")
        self.assertEqual(self.page.evaluate("candles.data().length"), len(bars))

    def test_changing_symbol(self):
        self.open("/chart?symbol=AAPL")
        self.assertEqual(self.page.locator("#symbol").input_value(), "AAPL")
        bars = self.api("/api/bars/JPM")
        self.page.select_option("#symbol", "JPM")
        self.wait_for_text("#status", f"^{len(bars)} bars$")
        self.assertEqual(self.query()["symbol"], "JPM")
        self.assertEqual(self.page.evaluate("candles.data().length"), len(bars))
        self.assertEqual(self.page.evaluate("candles.data().at(-1).close"), bars[-1]["close"])

    def test_run_button_draws_the_trades(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        run_id = self.query()["run"]
        self.assertEqual(self.api(f"/api/runs/{run_id}")["state"], "done")
        self.assertEqual(self.page.evaluate("markers.markers().length"), self.marker_count("AAPL", run_id))
        self.assertIn("trades on AAPL", self.text("#run-status"))

    def test_hover_shows_the_trade(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        trades = self.api(f"/api/runs/{self.run_id}/trades?symbol=AAPL")
        closed = [trade for trade in trades if trade["exit_time"] is not None]
        trade = closed[len(closed) // 2]

        # zoom in around the trade, so its bars are wide enough to point at
        start = (pd.Timestamp(trade["entry_time"]) - pd.Timedelta(days=30)).strftime("%Y-%m-%d")
        end = (pd.Timestamp(trade["exit_time"]) + pd.Timedelta(days=30)).strftime("%Y-%m-%d")
        self.page.evaluate("([from, to]) => chart.timeScale().setVisibleRange({from, to})", [start, end])
        self.page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))")
        box = self.page.locator("#chart").bounding_box()

        for time, price, expected in (
                (trade["entry_time"], trade["entry_price"],
                 f"Buy {js_number(trade['shares'])} @ {js_number(trade['entry_price'])}"),
                (trade["exit_time"], trade["exit_price"], f"Sell @ {js_number(trade['exit_price'])} (")):
            with self.subTest(time=time):
                x, y = self.page.evaluate("([time, price]) => [chart.timeScale().timeToCoordinate(time), "
                                          "candles.priceToCoordinate(price)]", [time, price])
                self.assertIsNotNone(x, f"{time} isn't on screen")
                self.page.mouse.move(box["x"] + x, box["y"] + y)
                self.wait_for_text("#hover", f"^{time}: ")
                self.assertIn(expected, self.text("#hover"))

    def test_reload_with_a_run(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.assertEqual(self.page.evaluate("markers.markers().length"), self.marker_count("AAPL", self.run_id))
        self.assertEqual(self.query(), {"symbol": "AAPL", "run": self.run_id})

    def test_equity_and_statistics(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        equity = self.api(f"/api/runs/{self.run_id}/equity")
        lengths = "[equitySeries, benchmarkSeries, drawdownSeries].map(series => series.data().length)"
        self.assertEqual(self.page.evaluate(lengths), [len(equity)] * 3)
        self.assertAlmostEqual(self.page.evaluate("drawdownSeries.data().at(-1).value"), equity[-1]["drawdown"] * 100)
        self.assertEqual(self.page.evaluate("chart.panes().length"), 4)

        statistics = {row["name"]: row["values"]["All"] for row in self.api(f"/api/runs/{self.run_id}/statistics")["rows"]}
        net_profit = self.page.locator('#statistics tr[data-name="Net profit"] td').nth(1).text_content()
        self.assertEqual(net_profit, f"${statistics['Net profit']:,.2f}")
        win_rate = self.page.locator('#statistics tr[data-name="Win rate"] td').nth(1).text_content()
        self.assertEqual(win_rate, f"{statistics['Win rate'] * 100:.2f}%")
        self.assertIn("text-danger", self.page.locator('#statistics tr[data-name="Max drawdown"] td').nth(1)
                      .get_attribute("class"))

        # the run's results don't depend on the symbol
        self.page.select_option("#symbol", "JPM")
        self.wait_for_text("#run-status", "trades on JPM")
        self.assertEqual(self.page.evaluate(lengths), [len(equity)] * 3)

    def test_a_new_run_clears_the_old_results(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.page.select_option("#strategy", "Broken")
        self.page.click("#run")
        self.wait_for_text("#run-status", "failed")
        self.assertEqual(self.page.evaluate("[equitySeries, benchmarkSeries, drawdownSeries]"), [None] * 3)
        self.assertEqual(self.page.evaluate("chart.panes().length"), 2)
        self.assertTrue(self.page.locator("#statistics").is_hidden())

    def test_changing_symbol_after_a_run(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.page.select_option("#symbol", "JPM")
        self.wait_for_text("#run-status", "trades on JPM")
        self.assertEqual(self.page.evaluate("markers.markers().length"), self.marker_count("JPM", self.run_id))
        self.assertEqual(self.query(), {"symbol": "JPM", "run": self.run_id})

    def test_the_form_sends_changed_values(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#options summary")
        self.page.fill("#param-fast", "10")
        self.page.select_option("#setting-buy_on", "Open")
        self.page.fill("#setting-buy_delay", "1")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        run = self.api(f"/api/runs/{self.query()['run']}")
        self.assertEqual(run["params"], {"fast": 10})
        self.assertEqual((run["settings"]["buy_on"], run["settings"]["buy_delay"]), ("Open", 1))
        self.assertEqual(run["settings"]["margin"], 1.0)

        # a reload shows the run's values
        self.page.reload()
        self.wait_for_text("#run-status", "net profit")
        self.assertEqual(self.page.locator("#param-fast").input_value(), "10")
        self.assertEqual(self.page.locator("#param-slow").input_value(), "25")
        self.assertEqual(self.page.locator("#setting-buy_on").input_value(), "Open")

    def lines(self):
        return self.page.evaluate("[...plotLines.keys()]")

    def preview(self, symbol, strategy, **values):
        request = urllib.request.Request(f"{self.base}/api/preview", headers={"Content-Type": "application/json"},
                                         data=json.dumps({"strategy": strategy, "symbol": symbol, **values}).encode())
        with urllib.request.urlopen(request) as response:
            return json.load(response)

    def test_preview_without_a_run(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.wait_for_text("#preview-status", "Live preview of AAPL: 2 lines")
        self.assertEqual(self.lines(), ["SMA fast", "SMA slow"])
        expected = self.preview("AAPL", "SMA long")
        self.assertEqual(self.page.evaluate("markers.markers().length"), len(expected["signals"]))
        self.assertEqual(self.page.evaluate("plotLines.get('SMA slow').series.data().at(-1).value"),
                         expected["plots"][1]["values"][-1])
        self.assertNotIn("run", self.query())

        # the values in the form are used
        self.page.click("#options summary")
        self.page.fill("#param-fast", "10")
        self.page.press("#param-fast", "Tab")
        expected = self.preview("AAPL", "SMA long", params={"fast": 10})
        self.page.wait_for_function("count => markers.markers().length === count", arg=len(expected["signals"]))

        self.page.select_option("#symbol", "JPM")
        self.wait_for_text("#preview-status", "Live preview of JPM")

    def test_saving_the_code_updates_the_chart(self):
        self.addCleanup(self.write_code, LIVE.format(fast=5, name="first"))
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "Live")
        self.wait_for_text("#preview-status", "1 lines")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        self.page.evaluate("chart.timeScale().setVisibleRange({from: '2015-01-02', to: '2016-01-04'})")

        # a line in its own pane, above the equity
        self.write_code(LIVE.format(fast=50, name="second").replace("line)\n", 'line, pane="own")\n'))
        self.page.wait_for_function("plotLines.has('second')", timeout=15000)
        self.assertEqual(self.lines(), ["second"])
        self.assertEqual(self.page.locator("#param-fast").input_value(), "50")
        self.assertEqual(self.page.evaluate("markers.markers().length"), len(self.preview("AAPL", "Live")["signals"]))
        # the run no longer matches the code, so it is closed. The zoom stays
        self.assertNotIn("run", self.query())
        self.assertTrue(self.page.locator("#statistics").is_hidden())
        self.assertEqual(self.page.evaluate("chart.panes().length"), 3)
        visible = self.page.evaluate("chart.timeScale().getVisibleRange()")
        # a few days may differ: the price axis is narrower without the equity
        for edge, expected in (("from", "2015-01-02"), ("to", "2016-01-04")):
            self.assertLess(abs(pd.Timestamp(visible[edge]) - pd.Timestamp(expected)), pd.Timedelta(days=10))

        # a run's panes go below it
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        self.assertEqual(self.page.evaluate("[plotLines.get('second').series, equitySeries, drawdownSeries]"
                                            ".map(series => series.getPane().paneIndex())"), [2, 3, 4])

        # an error is shown, and the chart stays as it was
        self.write_code("class Live(\n")
        self.page.locator("#preview-error").wait_for()
        self.assertIn("SyntaxError", self.text("#preview-error"))
        self.assertEqual(self.lines(), ["second"])
        self.write_code(LIVE.format(fast=50, name="third"))
        self.page.wait_for_function("plotLines.has('third')", timeout=15000)
        self.assertTrue(self.page.locator("#preview-error").is_hidden())
        self.errors = [error for error in self.errors if "status of 400" not in error]

    def test_opening_a_past_run(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#options summary")
        self.page.fill("#param-fast", "12")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        new_id = self.query()["run"]
        self.page.click("#past-runs summary")
        new_row = self.page.locator(f'#runs tr[data-id="{new_id}"]')
        new_row.wait_for()
        self.assertIn("fast=12", new_row.text_content())
        self.assertIn("done", new_row.text_content())

        # the older run: its results, and the form back to its values
        old_row = self.page.locator(f'#runs tr[data-id="{self.run_id}"]')
        old_row.locator("button").click()
        self.wait_for_text("#run-status", f"{self.run_id}: net profit")
        self.assertEqual(self.query(), {"symbol": "AAPL", "run": self.run_id})
        self.assertEqual(self.page.locator("#param-fast").input_value(), "5")
        self.assertEqual(self.page.evaluate("markers.markers().length"), self.marker_count("AAPL", self.run_id))
        self.page.wait_for_function("id => document.querySelector('#runs tr.table-active')?.dataset.id === id",
                                    arg=self.run_id)
        self.assertEqual(self.page.locator("#runs tr.table-active").count(), 1)

    def test_a_bad_value_is_not_sent(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#options summary")
        self.page.fill("#param-fast", "2.5")
        self.page.click("#run")
        self.wait_for_text("#run-status", "fast must be a whole number")
        self.page.fill("#param-fast", "5")
        self.page.fill("#setting-margin", "2")
        self.page.click("#run")
        self.wait_for_text("#run-status", "margin must be above 0")
        # the browser logs the 400 it was meant to get
        self.errors = [error for error in self.errors if "status of 400" not in error]

    def test_a_failing_run(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "Broken")
        self.page.click("#run")
        self.wait_for_text("#run-status", "failed")
        self.assertIn("broken on purpose", self.page.locator("#run-status").get_attribute("title"))
        self.assertEqual(self.page.evaluate("markers.markers().length"), 0)


if __name__ == "__main__":
    unittest.main()
