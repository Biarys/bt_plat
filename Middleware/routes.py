import os

import pandas as pd
from flask import abort, current_app, jsonify, render_template, request

from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from . import app

# where the chart reads prices from: a ReaderFactory type and its path. Set BT_READER and BT_DATA
# in the environment, or app.config before the first request
app.config.setdefault("BT_READER", os.environ.get("BT_READER", "csv_files"))
app.config.setdefault("BT_DATA", os.environ.get("BT_DATA", os.path.join("Tests", "MultiCharts", "data")))


def _reader():
    return ReaderFactory(current_app.config["BT_READER"], current_app.config["BT_DATA"])


def _symbols(reader):
    """Symbol name -> reader key. The csv_files reader's keys are file names."""
    return {key.split(".csv")[0]: key for key in reader.keys}


def _date(value, name):
    try:
        return pd.Timestamp(value) if value else None
    except ValueError:
        abort(400, f"{name} is not a date: {value!r}")


@app.route("/")
@app.route("/index")
def index():
    return render_template("base.html")


@app.route("/chart")
def chart():
    return render_template("chart.html")


@app.route("/debug")
def debug():
    return render_template("debug.html")


@app.route("/api/symbols")
def symbols():
    return jsonify(sorted(_symbols(_reader())))


@app.route("/api/bars/<symbol>")
def bars(symbol):
    """
    Prices of one symbol, oldest first: [{time, open, high, low, close, volume}]. time is
    YYYY-MM-DD for daily bars, or seconds since 1970 (UTC) if any bar has a time of day.
    start and end (dates, both included) cut the range. Bars missing a price are left out.
    """
    reader = _reader()
    key = _symbols(reader).get(symbol)
    if key is None:
        abort(404, f"no prices for {symbol!r}")
    start, end = _date(request.args.get("start"), "start"), _date(request.args.get("end"), "end")

    data = reader.read_data(key)[1].sort_index()
    data = data[~data.index.duplicated(keep="last")].loc[start:end]
    data = data.dropna(subset=[C.OPEN, C.HIGH, C.LOW, C.CLOSE])

    index = pd.DatetimeIndex(data.index)
    if (index == index.normalize()).all():
        times = index.strftime("%Y-%m-%d").tolist()
    else:
        times = (index.as_unit("s").asi8).tolist()
    columns = {"open": C.OPEN, "high": C.HIGH, "low": C.LOW, "close": C.CLOSE}
    values = {name: data[column].astype(float).tolist() for name, column in columns.items()}
    if C.VOLUME in data:
        values["volume"] = data[C.VOLUME].fillna(0).astype(float).tolist()
    return jsonify([{"time": time, **{name: column[i] for name, column in values.items()}}
                    for i, time in enumerate(times)])
