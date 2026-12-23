"""
Checks the chart's data endpoints in Middleware/routes.py with Flask's test client, on the
prices in Tests/MultiCharts/data.

Run from the repo root:
    python -m unittest Tests.test_api
"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.append(sys.path[0] + "/..")
from Middleware import app

FOLDER = os.path.join("Tests", "MultiCharts", "data")


class TestApi(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        app.config.update(TESTING=True, BT_READER="csv_files", BT_DATA=FOLDER)
        cls.client = app.test_client()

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


if __name__ == "__main__":
    unittest.main()
