import os

import pandas as pd
from flask import abort, current_app, jsonify, render_template, request

from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from . import app
from .runs import RunNotDone, RunNotFound, RunService

# where the chart reads prices from: a ReaderFactory type and its path. Set BT_READER and BT_DATA
# in the environment, or app.config before the first request
app.config.setdefault("BT_READER", os.environ.get("BT_READER", "csv_files"))
app.config.setdefault("BT_DATA", os.environ.get("BT_DATA", os.path.join("Tests", "MultiCharts", "data")))
# strategies the page can run: name -> module:Class
app.config.setdefault("BT_STRATEGIES", {"SMA long": "main:StrategySMALong"})
# where runs are saved, and how many run at once (0 runs them inside the request, for tests)
app.config.setdefault("BT_RUNS", os.environ.get("BT_RUNS", "runs"))
app.config.setdefault("BT_WORKERS", int(os.environ.get("BT_WORKERS", 2)))


def _reader():
    return ReaderFactory(current_app.config["BT_READER"], current_app.config["BT_DATA"])


def _symbols(reader):
    """Symbol name -> reader key. The csv_files reader's keys are file names."""
    return {key.split(".csv")[0]: key for key in reader.keys}


def _runs():
    """The app's RunService, made on first use from BT_RUNS and BT_WORKERS."""
    config = current_app.config
    service = current_app.extensions.get("bt_runs")
    if service is None or (service.folder, service.workers) != (config["BT_RUNS"], config["BT_WORKERS"]):
        service = current_app.extensions["bt_runs"] = RunService(config["BT_RUNS"], config["BT_WORKERS"])
    return service


@app.errorhandler(RunNotFound)
def _run_not_found(error):
    return jsonify(error=f"no run {error.args[0]!r}"), 404


@app.errorhandler(RunNotDone)
def _run_not_done(error):
    return jsonify(error=str(error)), 409


def _times(index):
    """Times as the chart takes them: YYYY-MM-DD if every one is at midnight, else seconds since 1970."""
    index = pd.DatetimeIndex(index)
    if (index == index.normalize()).all():
        return index.strftime("%Y-%m-%d").tolist()
    return index.as_unit("s").asi8.tolist()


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

    times = _times(data.index)
    columns = {"open": C.OPEN, "high": C.HIGH, "low": C.LOW, "close": C.CLOSE}
    values = {name: data[column].astype(float).tolist() for name, column in columns.items()}
    if C.VOLUME in data:
        values["volume"] = data[C.VOLUME].fillna(0).astype(float).tolist()
    return jsonify([{"time": time, **{name: column[i] for name, column in values.items()}}
                    for i, time in enumerate(times)])


@app.route("/api/strategies")
def strategies():
    return jsonify(sorted(current_app.config["BT_STRATEGIES"]))


@app.route("/api/runs", methods=["POST"])
def submit_run():
    """
    Starts a run: {strategy, settings, params}. strategy is a name from /api/strategies, settings
    are Settings fields and params attributes of the strategy class, both optional. The prices
    are the ones the chart reads. Returns 202 with {id} at once, the run goes on in a worker.
    """
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        abort(400, "send a JSON object")
    path = current_app.config["BT_STRATEGIES"].get(body.get("strategy"))
    if path is None:
        abort(400, f"no strategy {body.get('strategy')!r}")
    spec = {"strategy": path, "settings": body.get("settings"), "params": body.get("params"),
            "data": {"reader": current_app.config["BT_READER"], "path": current_app.config["BT_DATA"]}}
    try:
        run_id = _runs().submit(spec)
    except (TypeError, ValueError) as error:
        abort(400, str(error))
    return jsonify(id=run_id), 202


@app.route("/api/runs")
def list_runs():
    return jsonify(_runs().list_runs())


@app.route("/api/runs/<run_id>")
def run_status(run_id):
    """{id, state, created, started, finished, error}, and the summary statistics once done."""
    service = _runs()
    status = service.status(run_id)
    if status["state"] == "done":
        status["statistics"] = service.statistics(run_id)
    return jsonify(status)


@app.route("/api/runs/<run_id>/trades")
def run_trades(run_id):
    """
    The trades a run made, of one symbol with ?symbol=, oldest entry first:
    [{symbol, direction, shares, entry_time, entry_price, exit_time, exit_price, profit}].
    exit_time is null while a trade is open, and exit_price is then the last close. Times are
    in the format of /api/bars. Entries skipped for lack of cash are left out.
    """
    service = _runs()
    trades = service.trades(run_id, request.args.get("symbol"))
    trades = trades[trades[C.WEIGHT] > 0].sort_values([C.DATE_ENTRY, C.SYMBOL], kind="stable")
    # the run's dates decide the format, so the trades match the bars
    run_times = _times(service.equity(run_id).index)
    daily = not run_times or isinstance(run_times[0], str)

    def times(dates):
        dates = pd.DatetimeIndex(dates)
        return dates.strftime("%Y-%m-%d").tolist() if daily else dates.as_unit("s").asi8.tolist()

    is_open = (trades[C.DATE_EXIT] == "Open").tolist()
    exits = times(pd.to_datetime(trades[C.DATE_EXIT].mask(trades[C.DATE_EXIT] == "Open", None)
                                 ).fillna(trades[C.DATE_ENTRY]))
    # lists, not a DataFrame: pandas would turn the None of open trades into NaN
    columns = {
        "symbol": trades[C.SYMBOL].tolist(),
        "direction": trades[C.DIRECTION].tolist(),
        "shares": trades[C.WEIGHT].astype(float).tolist(),
        "entry_time": times(trades[C.DATE_ENTRY]),
        "entry_price": trades[C.ENTRY_PRICE].astype(float).tolist(),
        "exit_time": [None if still_open else time for still_open, time in zip(is_open, exits)],
        "exit_price": trades[C.EXIT_PRICE].astype(float).tolist(),
        "profit": trades[C.DOLLAR_PROFIT].astype(float).tolist(),
    }
    return jsonify([dict(zip(columns, row)) for row in zip(*columns.values())])


@app.route("/api/runs/<run_id>/equity")
def run_equity(run_id):
    """The run's portfolio value at each bar's close: [{time, value}]."""
    equity = _runs().equity(run_id)
    return jsonify([{"time": time, "value": float(value)} for time, value in zip(_times(equity.index), equity)])
