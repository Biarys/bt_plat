"""
The chart's live preview: the plots and signals of a strategy on one symbol, from the code on disk
now, without a backtest.

It runs in a new Python process each time. That way it always has the current code, indicators and
other imports included, and a strategy that hangs or crashes can't take the server with it.

Signals come from the same function as in a backtest (PandasEngine._processing), so delays, stops
and fill prices are the same. What needs the portfolio is missing: share counts, profit, and
which entries are skipped for lack of cash.
"""
import json
import os
import subprocess
import sys
import traceback

import numpy as np
import pandas as pd

from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.engines import PandasEngine, _member
from Backtest.settings import Settings
from .runs import _check
from .strategy_code import code_hash, load_strategy

TIMEOUT = 60


def chart_times(index):
    """Times as the chart takes them: YYYY-MM-DD if every one is at midnight, else seconds since 1970."""
    index = pd.DatetimeIndex(index)
    if (index == index.normalize()).all():
        return index.strftime("%Y-%m-%d").tolist()
    return index.as_unit("s").asi8.tolist()


def symbol_keys(reader):
    """Symbol name -> reader key. The csv_files reader's keys are file names."""
    return {key.split(".csv")[0]: key for key in reader.keys}


def preview(spec, symbol, timeout=TIMEOUT):
    """
    Runs calculate(spec, symbol) in a new process. spec is as for RunService.submit. Returns its
    result, or {error, traceback} if the code failed.
    """
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(path for path in sys.path if path)}
    try:
        done = subprocess.run([sys.executable, "-c", "from Middleware.preview import _main; _main()"],
                              input=json.dumps([spec, symbol]), capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=timeout, env=environment)
    except subprocess.TimeoutExpired:
        return {"error": f"stopped, it took more than {timeout} seconds", "traceback": ""}
    if done.returncode != 0:
        return {"error": f"the process stopped with code {done.returncode}", "traceback": done.stderr[-5000:]}
    return json.loads(done.stdout)


def _main():
    # what the strategy prints must not end up in the answer
    answer, sys.stdout = sys.stdout, sys.stderr
    try:
        result = calculate(*json.load(sys.stdin))
    except Exception as error:
        result = {"error": f"{type(error).__name__}: {error}", "traceback": traceback.format_exc()}
    json.dump(result, answer)


def calculate(spec, symbol):
    """
    {code, times, plots, signals}:
        - code:    code_hash of the strategy
        - times:   the symbol's bars, in the format of /api/bars
        - plots:   what logic passed to cond.plot, [{name, pane, color, values}], a value per time,
                   null where there is none
        - signals: [{time, side, price}], oldest first. side is Buy, Sell, Short or Cover, on the
                   bar where the order fills
    """
    # Spark would start a JVM for one symbol, and give the same result
    spec = _check({**spec, "settings": {**(spec.get("settings") or {}), "backtest_engine": "pandas"}})
    strategy = load_strategy(spec["strategy"])
    run = strategy(strategy.__name__, settings=Settings(**spec["settings"]))
    for name, value in spec["params"].items():
        setattr(run, name, value)
    reader = ReaderFactory(spec["data"]["reader"], spec["data"]["path"])
    asset = reader.read_data(symbol_keys(reader)[symbol])
    # a universe compares all assets, so it reads them all. None without one
    members = run._members(reader, None)
    result = PandasEngine._processing(asset, run.settings, run.logic, run.postprocessing,
                                      run.custom_stop_size, _member(members, asset[0]), keep_plots=True)

    index = asset[1].index
    times = chart_times(index)
    time_at = dict(zip(index, times))
    # the chart needs each time once, in order
    shown = pd.Series(range(len(index)), index=index)
    shown = shown[~index.duplicated(keep="last")].sort_index().to_numpy()

    plots = []
    for plot in result.plots:
        values = plot["series"].to_numpy(dtype=float, na_value=np.nan)[shown]
        plots.append({"name": plot["name"], "pane": plot["pane"], "color": plot["color"],
                      "values": [float(value) if np.isfinite(value) else None for value in values]})
    fills = [(date, side, price)
             for side, prices in ((C.SELL, result.sell_price), (C.COVER, result.cover_price),
                                  (C.BUY, result.buy_price), (C.SHORT, result.short_price))
             for date, price in prices.items()]
    fills.sort(key=lambda fill: fill[0])
    signals = [{"time": time_at[date], "side": side, "price": float(price) if np.isfinite(price) else None}
               for date, side, price in fills]
    return {"code": code_hash(spec["strategy"]), "times": [times[i] for i in shown], "plots": plots,
            "signals": signals}
