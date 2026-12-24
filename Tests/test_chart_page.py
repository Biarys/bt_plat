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
                          BT_OPTIMIZE_WORKERS=0,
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
            # a backtest is slow on a busy computer
            arg=[selector, pattern], timeout=60000)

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

    def test_report(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        report = self.api(f"/api/runs/{self.run_id}/report")
        # to the right of the statistics
        left, right = (self.page.locator(id).bounding_box() for id in ("#statistics", "#monthly-box"))
        self.assertGreater(right["x"], left["x"] + left["width"])
        self.assertLess(right["y"], left["y"] + left["height"])
        rows = self.page.locator("#monthly tbody tr")
        self.assertEqual(rows.count(), len(report["monthly"]["rows"]))
        # newest first, with the year's return at the end
        newest, year = report["monthly"]["rows"][-1], report["yearly"][-1]
        self.assertEqual(rows.first.locator("th").text_content(), str(newest["year"]))
        self.assertEqual(rows.first.locator("td").first.text_content(), f"{newest['values'][0] * 100:.1f}%")
        self.assertEqual(rows.first.locator("td").last.text_content(), f"{year['value'] * 100:.2f}%")

        data = "id => echarts.getInstanceByDom(document.getElementById(id)).getOption().series.map(series => series.data)"
        self.assertEqual(self.page.evaluate(data, "yearly"), [[row["value"] for row in report["yearly"]],
                                                              [row["benchmark"] for row in report["yearly"]]])
        for id, name in (("trade-returns", "trade_returns"), ("days-held", "days_held")):
            self.assertEqual([bar["value"] for bar in self.page.evaluate(data, id)[0]],
                             [bin["count"] for bin in report[name]])
        self.page.locator("#trade-returns").hover()
        self.page.wait_for_function("/trades, /.test(document.getElementById('trade-returns').textContent)")

    def test_the_trade_list(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        trades = self.api(f"/api/runs/{self.run_id}/trades")
        self.page.click("#tab-trades")
        self.assertEqual(self.text("#trades-count"), f"({len(trades):,})")
        rows = self.page.locator("#trades tbody tr:not(.more)")
        self.assertEqual(rows.count(), 300)
        self.page.click("#trades .more button")
        self.assertEqual(rows.count(), min(600, len(trades)))

        # highest profit first, then lowest
        self.page.click("#trades th button:has-text('Profit')")
        for pick in (max, min):
            profit = pick(trade["profit"] for trade in trades)
            self.assertEqual(rows.first.locator("td").nth(8).text_content().replace("$", ""), f"{profit:,.2f}")
            self.page.click("#trades th button:has-text('Profit')")

        # a click shows the trade, on another symbol too. The run stays
        best = max((trade for trade in trades if trade["exit_time"] and trade["symbol"] != "AAPL"),
                   key=lambda trade: trade["profit"])
        rows.filter(has_text=best["symbol"]).filter(has_text=best["entry_time"]).first.locator("button").click()
        self.wait_for_text("#run-status", f"trades on {best['symbol']}")
        self.page.wait_for_function("bars => { const range = chart.timeScale().getVisibleLogicalRange();"
                                    " return range.to - range.from < bars; }", arg=1000)
        visible = self.page.evaluate("chart.timeScale().getVisibleRange()")
        self.assertLess(visible["from"], best["entry_time"])
        self.assertGreaterEqual(visible["to"], best["exit_time"])
        self.assertEqual(self.query(), {"symbol": best["symbol"], "run": self.run_id})
        self.assertEqual(self.page.locator("#trades tr.table-active").count(), 1)

        self.page.check("#trades-shown-only")
        count = sum(trade["symbol"] == best["symbol"] for trade in trades)
        self.assertEqual(self.text("#trades-count"), f"({count:,})")
        self.page.select_option("#symbol", "AAPL")
        self.wait_for_text("#trades-count", f"^\\({sum(trade['symbol'] == 'AAPL' for trade in trades)}\\)$")

    def test_a_clicked_trade_is_marked(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.wait_for_text("#preview-status", "Live preview of AAPL")
        trades = self.api(f"/api/runs/{self.run_id}/trades")
        self.page.click("#tab-trades")
        self.page.check("#trades-shown-only")
        self.assertIsNone(self.page.evaluate("highlight.marks()"))
        self.assertTrue(self.page.locator("#hide-trade").is_hidden())

        def marks():
            self.page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))")
            return self.page.evaluate("highlight.marks()")

        def click(trade):
            self.page.locator("#trades tbody tr").filter(has_text=trade["entry_time"]).locator("button").click()
            return marks()

        shown = [trade for trade in trades if trade["symbol"] == "AAPL"]
        closed = [trade for trade in shown if trade["exit_time"]]
        for trade in (max(closed, key=lambda trade: trade["profit"]), min(closed, key=lambda trade: trade["profit"])):
            with self.subTest(entry=trade["entry_time"]):
                drawn = click(trade)
                for end in ("entry", "exit"):
                    x, y = self.page.evaluate("([time, price]) => [chart.timeScale().timeToCoordinate(time), "
                                              "candles.priceToCoordinate(price)]",
                                              [trade[f"{end}_time"], trade[f"{end}_price"]])
                    self.assertAlmostEqual(drawn[end]["x"], x)
                    self.assertAlmostEqual(drawn[end]["y"], y)
                    self.assertEqual(drawn[end]["lines"][0], f"{end.title()} {trade[f'{end}_time']}")
                self.assertLess(drawn["entry"]["x"], drawn["exit"]["x"])
                self.assertIn(js_number(trade["entry_price"]), drawn["entry"]["lines"][1])
                self.assertIn(js_number(trade["exit_price"]), drawn["exit"]["lines"][1])
                self.assertEqual(drawn["color"], self.page.evaluate("UP" if trade["profit"] >= 0 else "DOWN"))

        # another symbol doesn't have the trade, coming back shows it again
        self.page.select_option("#symbol", "JPM")
        self.wait_for_text("#run-status", "trades on JPM")
        self.assertIsNone(marks())
        self.page.select_option("#symbol", "AAPL")
        self.wait_for_text("#run-status", "trades on AAPL")
        self.assertIsNotNone(marks())
        self.page.click("#hide-trade")
        self.assertIsNone(marks())
        self.assertTrue(self.page.locator("#hide-trade").is_hidden())

        # an open trade is marked up to the last bar
        still_open = next((trade for trade in trades if trade["exit_time"] is None), None)
        if still_open:
            self.page.evaluate("trade => zoomToTrade(trade)", still_open)
            self.assertEqual(marks()["exit"]["lines"][0], "Still open")
            self.assertAlmostEqual(marks()["exit"]["x"],
                                   self.page.evaluate("chart.timeScale().timeToCoordinate(barTimes.at(-1))"))

        # the marks go with the run
        self.page.evaluate("closeRun()")
        self.assertIsNone(marks())

    def test_results_by_symbol(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        expected = self.api(f"/api/runs/{self.run_id}/symbols")["rows"]
        expected.sort(key=lambda row: -row["values"]["Net profit"])
        self.page.click("#tab-symbols")
        rows = self.page.locator("#by-symbol tbody tr")
        self.assertEqual(rows.locator("button").all_text_contents(), [row["symbol"] for row in expected])
        self.assertIn(f"${expected[0]['values']['Net profit']:,.2f}", rows.first.text_content())
        other = next(row["symbol"] for row in expected if row["symbol"] != "AAPL")
        rows.filter(has_text=other).locator("button").click()
        self.wait_for_text("#run-status", f"trades on {other}")

    def test_tabs_and_panel(self):
        self.page.goto(f"{self.base}/")
        self.assertEqual(urlparse(self.page.url).path, "/chart")
        self.assertEqual(self.page.locator("nav .active").text_content().strip(), "Chart")
        self.open("/chart?symbol=AAPL")
        panels = ["report", "symbols-box", "trades-box", "optimization-box", "past-runs"]
        visible = lambda: [name for name in panels if self.page.locator(f"#{name}").is_visible()]
        self.assertEqual(visible(), ["past-runs"])
        self.assertTrue(self.page.locator("#tab-report").is_disabled())
        chart_top = self.page.locator("#chart").bounding_box()["y"]
        self.page.locator(f'#runs tr[data-id="{self.run_id}"] button').click()
        self.wait_for_text("#run-status", "net profit")
        self.assertEqual(visible(), ["report"])
        self.page.click("#tab-trades")
        self.assertEqual(visible(), ["trades-box"])

        # opening the form's parts doesn't move the chart, hiding the form widens it
        self.page.click("#options summary")
        self.page.click("#optimizer summary")
        self.page.evaluate("scrollTo(0, 0)")
        box = self.page.locator("#chart").bounding_box()
        self.assertEqual(box["y"], chart_top)
        self.page.click("#panel-toggle")
        self.assertFalse(self.page.locator("#panel").is_visible())
        self.assertGreater(self.page.locator("#chart").bounding_box()["width"], box["width"] + 250)
        self.page.reload()
        self.assertFalse(self.page.locator("#panel").is_visible())
        self.page.click("#panel-toggle")
        self.assertTrue(self.page.locator("#panel").is_visible())

        # an edit closes the run, and its tabs with it
        self.wait_for_text("#run-status", "net profit")
        self.page.fill("#param-fast", "9")
        self.page.press("#param-fast", "Tab")
        self.assertEqual(visible(), ["past-runs"])
        self.assertTrue(self.page.locator("#tab-report").is_disabled())

    def test_a_new_run_clears_the_old_results(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.page.select_option("#strategy", "Broken")
        self.page.click("#run")
        self.wait_for_text("#run-status", "failed")
        self.assertEqual(self.page.evaluate("[equitySeries, benchmarkSeries, drawdownSeries]"), [None] * 3)
        self.assertEqual(self.page.evaluate("chart.panes().length"), 2)
        self.assertTrue(self.page.locator("#statistics").is_hidden())
        self.assertTrue(self.page.locator("#report").is_hidden())

    def test_the_arrows_are_drawn_where_they_belong(self):
        # AA's equity starts before AAPL's prices, which moves AAPL's bars to the right
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.wait_for_text("#preview-status", "Live preview of AAPL")
        self.page.evaluate("chart.timeScale().setVisibleRange({from: '2019-01-02', to: '2020-01-02'})")

        def picture():
            self.page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))")
            return self.page.evaluate("chart.takeScreenshot().toDataURL()")
        drawn = picture()
        # placing them again changes nothing, and there are some to see
        self.page.evaluate("markers.setMarkers(markers.markers())")
        self.assertTrue(picture() == drawn, "the arrows were in the wrong place")
        self.page.evaluate("markers.setMarkers([])")
        self.assertFalse(picture() == drawn, "no arrows")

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

    def test_the_code_of_a_run(self):
        self.addCleanup(self.write_code, LIVE.format(fast=5, name="first"))
        code = LIVE.format(fast=5, name="first")
        self.write_code(code)
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "Live")
        self.wait_for_text("#preview-status", "Live preview of AAPL")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        run_id = self.query()["run"]
        self.page.click("#tab-code")
        self.wait_for_text("#code-status", "live_page_code.py as this run used it. It is the same now")
        self.assertEqual(self.text("#code"), code)
        self.assertTrue(self.page.locator("#code-changes-label").is_hidden())

        # broken code still shows what changed, and the run keeps its own
        self.write_code(code.replace("fast = 5", "fast = = 7"))
        self.open(f"/chart?symbol=AAPL&run={run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.page.click("#tab-code")
        self.wait_for_text("#code-status", "It changed since")
        self.assertEqual(self.text("#code"), code)
        self.page.check("#code-changes")
        self.assertEqual([line.strip() for line in self.page.locator("#code .removed").all_text_contents()], ["-    fast = 5"])
        self.assertEqual([line.strip() for line in self.page.locator("#code .added").all_text_contents()], ["+    fast = = 7"])
        # loading broken code is a 400, which the browser logs
        self.errors = [error for error in self.errors if "400" not in error]

    def test_opening_a_past_run(self):
        self.open("/chart?symbol=AAPL")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#options summary")
        self.page.fill("#param-fast", "12")
        self.page.click("#run")
        self.wait_for_text("#run-status", "net profit")
        new_id = self.query()["run"]
        self.page.click("#tab-runs")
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

    def test_comparing_runs(self):
        def submit(**body):
            request = urllib.request.Request(f"{self.base}/api/runs", data=json.dumps({"strategy": "SMA long", **body}).encode(),
                                             headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(request) as response:
                return json.load(response)["id"]
        faster, richer = submit(params={"fast": 3}), submit(settings={"start_amount": 50000})

        self.open("/chart?symbol=AAPL")
        self.page.click("#tab-runs")
        for run_id in (self.run_id, faster):
            self.assertIsNone(self.page.locator("#compare").get_attribute("href"))
            self.page.check(f'#runs tr[data-id="{run_id}"] input')
        self.assertNotIn("run", self.query())   # a checkbox doesn't open the run
        self.page.click("#compare")
        self.page.locator("#compared tbody tr").first.wait_for()
        self.assertEqual(set(self.query()["runs"].split(",")), {self.run_id, faster})

        def check(ids, scales):
            ends = {run_id: self.api(f"/api/runs/{run_id}/equity")[-1]["value"] * scale for run_id, scale in zip(ids, scales)}
            self.page.wait_for_function("count => lines.length === count", arg=len(ids))
            drawn = dict(self.page.evaluate("lines.map(line => [line.run.id, line.equity.data().at(-1).value])"))
            self.assertEqual(set(drawn), set(ids))
            for run_id in ids:
                self.assertAlmostEqual(drawn[run_id], ends[run_id], 4)
            order = self.page.evaluate("shown.map(({ run }) => run.id)")
            profit = self.page.locator('#compared tr[data-name="Net profit"] td').all_text_contents()[1:]
            self.assertEqual(profit, [f"${self.api(f'/api/runs/{id}')['statistics']['All']['Net profit']:,.2f}" for id in order])
        check([self.run_id, faster], [1, 1])
        # the whole run is in view
        self.page.wait_for_function("first => chart.timeScale().getVisibleRange().from === first",
                                    arg=self.api(f"/api/runs/{faster}/equity")[0]["time"])
        colors = "Object.fromEntries(colors)"
        before = self.page.evaluate(colors)

        # another start amount: growth of 100. The others keep their colors
        self.page.locator(f'#runs tr[data-id="{richer}"]').click()
        check([self.run_id, faster, richer], [0.01, 0.01, 0.002])
        self.assertIn("Growth of 100", self.text("#legend"))
        after = self.page.evaluate(colors)
        self.assertEqual({run_id: after[run_id] for run_id in before}, before)
        self.assertEqual(len(set(after.values())), 3)
        self.page.uncheck(f'#runs tr[data-id="{self.run_id}"] input')
        check([faster, richer], [0.01, 0.002])
        self.page.reload()
        check([faster, richer], [0.01, 0.002])

        self.page.goto(f"{self.base}/compare")
        self.wait_for_text("#status", "Check two or more")
        self.assertTrue(self.page.locator("#comparison").is_hidden())

    def grid_row(self, index, name, *values):
        """Fills in a row of the grid: start, stop and step."""
        row = self.page.locator("#grid > div").nth(index)
        row.locator("select").select_option(name)
        for field, value in zip(("start", "stop", "step"), values):
            row.locator(f"input[name={field}]").fill(str(value))
        return row

    def test_optimizing(self):
        self.open(f"/chart?symbol=AAPL&run={self.run_id}")
        self.wait_for_text("#run-status", "net profit")
        self.page.select_option("#strategy", "SMA long")
        self.page.click("#optimizer summary")
        self.grid_row(0, "fast", 5, 10, 5)
        self.grid_row(1, "slow", 30, 90, 30)
        self.assertEqual(self.text("#grid-size"), "6 combinations")
        self.page.click("#optimize")
        self.wait_for_text("#optimize-status", "done, 6 of 6 combinations")

        job = self.api(f"/api/optimizations/{self.page.locator('#optimizations').input_value()}")
        self.assertEqual(job["grid"], [{"name": "fast", "values": [5, 10]}, {"name": "slow", "values": [30, 60, 90]}])
        best = sorted(job["rows"], key=lambda row: -row["statistics"]["Net profit"])
        first = self.page.locator("#results tbody tr").first
        self.assertEqual(first.locator("td").all_text_contents()[:3],
                         [str(best[0]["values"]["fast"]), str(best[0]["values"]["slow"]),
                          f"${best[0]['statistics']['Net profit']:,.2f}"])
        # the heatmap has a cell per pair, the best one the darkest
        self.assertEqual(self.page.locator("#heatmap td").count(), 6)
        cell = self.page.locator("#heatmap tbody tr").nth([5, 10].index(best[0]["values"]["fast"])) \
            .locator("td").nth([30, 60, 90].index(best[0]["values"]["slow"]))
        self.assertEqual(cell.evaluate("cell => cell.style.backgroundColor"), "rgb(14, 61, 126)")

        # another statistic, then lowest first
        self.page.click("#results th button:has-text('Trades')")
        self.assertIn("Trades by fast", self.text("#heatmap caption"))
        self.page.click("#results th button:has-text('Trades')")
        fewest = min(row["statistics"]["Trades"] for row in job["rows"])
        self.assertEqual(first.locator("td").nth(8).text_content(), f"{fewest:,.0f}")

        # a click puts the values in the form and shows their preview
        values = {name: int(first.locator("td").nth(i).text_content()) for i, name in enumerate(("fast", "slow"))}
        first.locator("button").click()
        self.wait_for_text("#run-status", "is in the form")
        self.assertEqual({name: int(self.page.locator(f"#param-{name}").input_value()) for name in values}, values)
        expected = self.preview("AAPL", "SMA long", params=values)
        self.page.wait_for_function("count => markers.markers().length === count", arg=len(expected["signals"]))
        self.assertNotIn("run", self.query())

        # an earlier one opens again after a reload
        self.page.reload()
        self.page.locator(f'#optimizations option[value="{job["id"]}"]').wait_for(state="attached")
        self.page.click("#optimizer summary")
        self.page.select_option("#optimizations", job["id"])
        self.wait_for_text("#optimize-status", "done, 6 of 6")
        self.assertEqual(self.page.locator("#results tbody tr").count(), 6)

    def test_grid_values(self):
        self.open("/chart?symbol=AAPL")
        self.page.click("#optimizer summary")
        self.page.click("#optimize")
        self.wait_for_text("#optimize-error", "Fill in start, stop and step")
        values = "gridValues()"
        for name, fields, expected in (("fast", (5, 20, 5), [5, 10, 15, 20]),
                                       ("fast", (5, 19, 5), [5, 10, 15]),
                                       ("fast", (5, 5, 1), [5]),
                                       ("pct_invest", (0.1, 0.3, 0.1), [0.1, 0.2, 0.3])):
            with self.subTest(fields=fields):
                self.grid_row(0, name, *fields)
                self.assertEqual(self.page.evaluate(values), {name: expected})
        for fields, message in (((5, 20, ""), "fill in start, stop and step"), ((5, 20, 0), "step must be above 0"),
                                ((20, 5, 1), "stop is below start"), ((5, 20, 2.5), "takes whole numbers"),
                                ((1, 5000, 1), "at most 1,000")):
            with self.subTest(fields=fields):
                self.grid_row(0, "fast", *fields)
                self.assertIn(message, self.text("#grid-size"))

        # a setting that isn't a number has a checkbox per choice
        row = self.grid_row(0, "buy_on")
        self.assertEqual(row.locator("input[type=number]").count(), 0)
        row.get_by_label("Open").check()
        row.get_by_label("Close").check()
        self.assertEqual(sorted(self.page.evaluate(values)["buy_on"]), ["Close", "Open"])
        self.assertEqual(self.text("#grid-size"), "2 combinations")

        self.grid_row(0, "fast", 5, 10, 5)
        self.grid_row(1, "fast", 20, 20, 1)
        self.page.click("#optimize")
        self.wait_for_text("#optimize-error", "fast is in two rows")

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
