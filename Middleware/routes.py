import dataclasses
import difflib
import os
import threading
import time

import pandas as pd
from flask import Response, abort, current_app, jsonify, redirect, render_template, request, url_for
from werkzeug.exceptions import HTTPException

from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from . import app
from Backtest.settings import ENGINES, POSITION_SIZE_TYPES, PRICE_COLUMNS, Settings
from Backtest.statistics import UNITS, statistics_by_symbol
from .optimizations import OptimizationService
from .preview import chart_times as _times, preview, symbol_keys as _symbols
from .report import numbers, report
from .runs import RunNotDone, RunNotFound, RunService, _json_number, strategy_params
from .strategy_code import code_hash, load_strategy, version

# where the chart reads prices from: a ReaderFactory type and its path. Set BT_READER and BT_DATA
# in the environment, or app.config before the first request
app.config.setdefault("BT_READER", os.environ.get("BT_READER", "csv_files"))
app.config.setdefault("BT_DATA", os.environ.get("BT_DATA", os.path.join("Tests", "MultiCharts", "data")))
# strategies the page can run: name -> module:Class
app.config.setdefault("BT_STRATEGIES", {"SMA long": "main:StrategySMALong", "TA-Lib RSI": "main:StrategyRSI"})
# where runs are saved, and how many run at once (0 runs them inside the request, for tests)
app.config.setdefault("BT_RUNS", os.environ.get("BT_RUNS", "runs"))
app.config.setdefault("BT_WORKERS", int(os.environ.get("BT_WORKERS", 2)))
# processes one optimization uses, each with a copy of the prices (0 as above). Saved in BT_RUNS/optimizations
app.config.setdefault("BT_OPTIMIZE_WORKERS", int(os.environ.get("BT_OPTIMIZE_WORKERS", min(4, os.cpu_count() or 1))))


# two requests at once must not make two: a new service marks unfinished jobs failed
_making_service = threading.Lock()


def _reader():
    return ReaderFactory(current_app.config["BT_READER"], current_app.config["BT_DATA"])


def _runs():
    """The app's RunService, made on first use from BT_RUNS and BT_WORKERS."""
    config = current_app.config
    with _making_service:
        service = current_app.extensions.get("bt_runs")
        if service is None or (service.folder, service.workers) != (config["BT_RUNS"], config["BT_WORKERS"]):
            service = current_app.extensions["bt_runs"] = RunService(config["BT_RUNS"], config["BT_WORKERS"])
    return service


def _optimizations():
    """The app's OptimizationService, made like _runs."""
    config = current_app.config
    folder, workers = os.path.join(config["BT_RUNS"], "optimizations"), config["BT_OPTIMIZE_WORKERS"]
    with _making_service:
        service = current_app.extensions.get("bt_optimizations")
        if service is None or (service.folder, service.workers) != (folder, workers):
            service = current_app.extensions["bt_optimizations"] = OptimizationService(folder, workers)
    return service


@app.errorhandler(HTTPException)
def _api_error(error):
    # the API answers errors in JSON, {error}, so the page can show the reason
    if request.path.startswith("/api/"):
        return jsonify(error=error.description), error.code
    return error


@app.errorhandler(RunNotFound)
def _run_not_found(error):
    return jsonify(error=f"no run {error.args[0]!r}"), 404


@app.errorhandler(RunNotDone)
def _run_not_done(error):
    return jsonify(error=str(error)), 409


def _date(value, name):
    try:
        return pd.Timestamp(value) if value else None
    except ValueError:
        abort(400, f"{name} is not a date: {value!r}")


@app.route("/")
@app.route("/index")
def index():
    return redirect(url_for("chart"))


@app.route("/chart")
def chart():
    return render_template("chart.html")


@app.route("/compare")
def compare():
    """Runs side by side, /compare?runs=<id>,<id>."""
    return render_template("compare.html")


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


# the allowed values of settings that aren't a price column
_CHOICES = {"position_size_type": list(POSITION_SIZE_TYPES), "backtest_engine": list(ENGINES)}
# the form's tooltip of each setting
_NOTES = {
    "start_amount": "Cash the backtest starts with",
    "buy_on": "Price a buy fills at. Open needs buy_delay 1 or more, or it might look-ahead if signals use High/Low/Close data",
    "sell_on": "Price a sell fills at. Open needs sell_delay 1 or more, or it might look-ahead if signals use High/Low/Close data. Stops and targets have their own price",
    "short_on": "Price a short fills at. Open needs short_delay 1 or more, or it might look-ahead if signals use High/Low/Close data",
    "cover_on": "Price a cover fills at. Open needs cover_delay 1 or more, or it might look-ahead if signals use High/Low/Close data. Stops and targets have their own price",
    "buy_delay": "Bars between the buy signal and the buy. 0 is the signal's own bar, 1 the next one",
    "sell_delay": "Bars between the sell signal and the sell. Stops and targets don't wait",
    "short_delay": "Bars between the short signal and the short. 0 is the signal's own bar, 1 the next one",
    "cover_delay": "Bars between the cover signal and the cover. Stops and targets don't wait",
    "pct_invest": "Share of the equity put in each trade, 0.1 is 10%. Only for position_size_type pct",
    "margin": "Share of a trade paid in cash, the rest is borrowed. 1 borrows nothing, 0.5 buys twice the cash. "
              "There is no margin call",
    "round_to_decimals": "Decimal places in the number of shares, rounded down. 0 buys whole shares. "
                         "Not for position_size_type share",
    "position_size_type": "How trades are sized. pct: pct_invest of the equity. share: position_size_value shares. "
                          "amount: position_size_value dollars. "
                          "custom: needs a strategy that sets self.custom_stop_size",
    "position_size_value": "Shares or dollars per trade. Only for position_size_type share or amount",
    "commission_per_share": "Dollars per share, on every entry and exit. Added to commission_pct",
    "commission_pct": "Share of the order's value, on every entry and exit. 0.001 is 0.1%",
    "commission_min": "Least commission per order, in dollars. Alone, it is a fixed price per order",
    "slippage": "How much worse every fill is, in price units: 0.01 is a cent. Added to slippage_pct",
    "slippage_pct": "How much worse every fill is, as a share of the price. 0.001 is 0.1%",
    "spread": "Gap between bid and ask, in price units. Every fill pays half. Added to spread_pct",
    "spread_pct": "Gap between bid and ask, as a share of the price. Every fill pays half. 0.001 is 0.1%",
    "backtest_engine": "Spark needs Java. Use it with many symbols or slow strategy code. The preview always uses pandas",
    "use_complete_candles_only": "For live trading, a backtest ignores it",
}


@app.route("/api/settings")
def settings_fields():
    """The Settings fields a run can set, in order: [{name, type, default, choices,
    note}]. type is int, float, str or bool; choices lists the allowed values, or is null; note is
    the tooltip."""
    fields = []
    for field in dataclasses.fields(Settings):
        choices = list(PRICE_COLUMNS) if field.name.endswith("_on") else _CHOICES.get(field.name)
        fields.append({"name": field.name, "type": field.type.__name__, "default": field.default,
                       "choices": choices, "note": _NOTES[field.name]})
    return jsonify(fields)


def _strategy_name(path):
    """The name of a strategy in BT_STRATEGIES, from its module:Class."""
    names = {value: name for name, value in current_app.config["BT_STRATEGIES"].items()}
    return names.get(path)


@app.route("/api/strategies/<name>")
def strategy(name):
    """
    {name, params}: params are what a run can change (see strategy_params), as
    [{name, type, default}] like /api/settings. type is null when the default is None.
    """
    path = current_app.config["BT_STRATEGIES"].get(name)
    if path is None:
        abort(404, f"no strategy {name!r}")
    try:
        cls = load_strategy(path)
    except ValueError as error:
        abort(400, str(error))
    params = [{"name": param, "type": None if default is None else type(default).__name__, "default": default}
              for param, default in strategy_params(cls).items()]
    return jsonify(name=name, params=params)


def _spec(body):
    """The spec for RunService and preview, from the JSON a page sent."""
    if not isinstance(body, dict):
        abort(400, "send a JSON object")
    path = current_app.config["BT_STRATEGIES"].get(body.get("strategy"))
    if path is None:
        abort(400, f"no strategy {body.get('strategy')!r}")
    return {"strategy": path, "settings": body.get("settings"), "params": body.get("params"),
            "data": {"reader": current_app.config["BT_READER"], "path": current_app.config["BT_DATA"]}}


@app.route("/api/preview", methods=["POST"])
def run_preview():
    """
    The plots and signals of one symbol from the code on disk now, without a backtest:
    {strategy, symbol, settings, params}, as for POST /api/runs. Returns {code, times, plots,
    signals}, see preview.calculate, or {error, traceback} if the code or a value is wrong. That
    is a 200 too: while code is being edited it is an ordinary answer.
    """
    body = request.get_json(silent=True)
    spec = _spec(body)
    if body.get("symbol") not in _symbols(_reader()):
        abort(404, f"no prices for {body.get('symbol')!r}")
    return jsonify(preview(spec, body["symbol"]))


@app.route("/api/code")
def code_events():
    """
    Server-sent events for a page that follows the code: its version at once, and again each time
    a .py file under BT_CODE is saved.
    """
    def events():
        sent, last = None, 0
        # the browser connects again by itself after this many ms, e.g. when the server restarts
        yield "retry: 1000\n\n"
        while True:
            current = version()
            if current != sent:
                sent, last = current, time.monotonic()
                yield f"data: {current}\n\n"
            elif time.monotonic() - last > 10:
                # a comment. Writing is the only way to notice that the page is gone
                last = time.monotonic()
                yield ": still here\n\n"
            time.sleep(0.5)
    return Response(events(), mimetype="text/event-stream", headers={"Cache-Control": "no-cache"})


@app.route("/api/runs", methods=["POST"])
def submit_run():
    """
    Starts a run: {strategy, settings, params}. strategy is a name from /api/strategies, settings
    are Settings fields and params attributes of the strategy class, both optional. The prices
    are the ones the chart reads. Returns 202 with {id} at once, the run goes on in a worker.
    """
    spec = _spec(request.get_json(silent=True))
    try:
        run_id = _runs().submit(spec)
    except (TypeError, ValueError) as error:
        abort(400, str(error))
    return jsonify(id=run_id), 202


# the statistics shown for each run in the list of runs, from the summary's All column
_LISTED_STATISTICS = ("Net profit", "CAGR", "Max drawdown pct", "Sharpe", "Trades")


def _changed_settings(settings):
    defaults = dataclasses.asdict(Settings())
    return {name: value for name, value in settings.items() if name not in defaults or value != defaults[name]}


@app.route("/api/runs")
def list_runs():
    """
    Every run, newest first: [{id, state, created, started, finished, error, strategy, params,
    settings, statistics}]. Unlike /api/runs/<id>, settings has only the values that differ from
    the defaults, and statistics only a few of All's: [{name, value, unit}], null until the run is
    done.
    """
    service = _runs()
    runs = []
    for run in service.list_runs():
        spec = service.spec(run["id"])
        statistics = None
        if run["state"] == "done":
            summary = service.statistics(run["id"])["All"]
            statistics = [{"name": name, "value": summary.get(name), "unit": UNITS[name]}
                          for name in _LISTED_STATISTICS]
        runs.append({**run, "strategy": _strategy_name(spec["strategy"]), "params": spec["params"],
                     "settings": _changed_settings(spec["settings"]), "statistics": statistics})
    return jsonify(runs)


@app.route("/api/runs/<run_id>")
def run_status(run_id):
    """
    {id, state, created, started, finished, error, code, code_changed, strategy, settings, params},
    and the summary statistics once done. strategy is its name in /api/strategies, or null if it
    isn't listed. code_changed tells whether the strategy's file is different now, null for runs
    saved before this was kept.
    """
    service = _runs()
    status = service.status(run_id)
    spec = service.spec(run_id)
    status.update(strategy=_strategy_name(spec["strategy"]), settings=spec["settings"], params=spec["params"],
                  code_changed=status["code"] != code_hash(spec["strategy"]) if status.get("code") else None)
    if status["state"] == "done":
        status["statistics"] = service.statistics(run_id)
    return jsonify(status)


@app.route("/api/runs/<run_id>/code")
def run_code(run_id):
    """
    The strategy's file as the run used it: {file, code, changes}. changes is a unified diff from it
    to the file as it is now, "" if they are the same, null if the file is gone. code and changes are
    null for runs saved before the code was kept.
    """
    service = _runs()
    code, now = service.code(run_id), service.code_now(run_id)
    file = service.status(run_id).get("code_file")
    changes = None
    if code is not None and now is not None:
        changes = "\n".join(difflib.unified_diff(code.splitlines(), now.splitlines(), "this run", "now", lineterm=""))
    return jsonify(file=file and os.path.basename(file), code=code, changes=changes)


@app.route("/api/runs/<run_id>/trades")
def run_trades(run_id):
    """
    The trades a run made, of one symbol with ?symbol=, oldest entry first:
    [{symbol, direction, shares, entry_time, entry_price, exit_time, exit_price, profit,
    return, days}]. exit_time is null while a trade is open, and exit_price is then the last close.
    return is profit as a fraction of the entry's value, days how long it was held. Times are in
    the format of /api/bars. Entries skipped for lack of cash are left out.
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
        "return": numbers(trades[C.PCT_PROFIT]),
        "days": numbers(pd.to_timedelta(trades[C.TRADE_DURATION]) / pd.Timedelta(days=1)),
    }
    return jsonify([dict(zip(columns, row)) for row in zip(*columns.values())])


@app.route("/api/runs/<run_id>/equity")
def run_equity(run_id):
    """
    The run's portfolio value at each bar's close: [{time, value, benchmark, drawdown}]. benchmark
    is the equity of buying and holding the run's assets, drawdown the fall from the highest
    equity so far as a fraction (-0.2 is 20% down). Runs saved before these were added lack them.
    """
    equity = _runs().equity(run_id)
    columns = {"value": "Equity", "benchmark": "Benchmark", "drawdown": "Drawdown_pct"}
    values = {name: equity[column].astype(float).tolist() for name, column in columns.items() if column in equity}
    return jsonify([{"time": time, **{name: column[i] for name, column in values.items()}}
                    for i, time in enumerate(_times(equity.index))])


@app.route("/api/runs/<run_id>/report")
def run_report(run_id):
    """Monthly and yearly returns, and histograms of the trades: see report.report."""
    service = _runs()
    return jsonify(report(service.equity(run_id), service.trades(run_id),
                          service.spec(run_id)["settings"]["start_amount"]))


@app.route("/api/runs/<run_id>/statistics")
def run_statistics(run_id):
    """
    The summary statistics for a table: {columns, rows: [{name, unit, values: {column: value}}]}
    in the summary's order. unit is money, pct (a fraction), ratio, count or days. A value is
    null when unknown, and "inf" or "-inf" when infinite.
    """
    statistics = _runs().statistics(run_id)
    columns = list(statistics)
    names = list(statistics[columns[0]]) if columns else []
    rows = [{"name": name, "unit": UNITS.get(name), "values": {column: statistics[column].get(name) for column in columns}}
            for name in names]
    return jsonify(columns=columns, rows=rows)


# the statistics shown for each symbol of a run
_SYMBOL_STATISTICS = ("Net profit", "Trades", "Win rate", "Profit factor", "Average trade", "Largest win",
                      "Largest loss", "Average days held", "Open profit", "Fees")


@app.route("/api/runs/<run_id>/symbols")
def run_symbols(run_id):
    """
    The trade statistics of each symbol the run traded, by name: {statistics: [{name, unit}],
    rows: [{symbol, values: {name: value}}]}. Values are as in /statistics.
    """
    trades = _runs().trades(run_id)
    trades = trades[trades[C.WEIGHT] > 0]
    trades = trades.assign(**{C.TRADE_DURATION: pd.to_timedelta(trades[C.TRADE_DURATION])})
    table = statistics_by_symbol(trades)[list(_SYMBOL_STATISTICS)]
    return jsonify(statistics=[{"name": name, "unit": UNITS[name]} for name in _SYMBOL_STATISTICS],
                   rows=[{"symbol": symbol, "values": {name: _json_number(value) for name, value in row.items()}}
                         for symbol, row in table.iterrows()])


# the statistics shown for each combination of an optimization, from the summary's All column
_OPTIMIZED_STATISTICS = ("Net profit", "CAGR", "Max drawdown pct", "Sharpe", "Profit factor", "Win rate", "Trades",
                         "Time in market")


def _grid(spec):
    # a list, since Flask sorts the names of an object
    return [{"name": name, "values": values} for name, values in spec["grid"].items()]


@app.route("/api/optimizations", methods=["POST"])
def submit_optimization():
    """
    Starts a run for every combination of values: {strategy, settings, params, grid}, as for POST
    /api/runs, and grid is {name: [values]}, a name being a param or a setting. Returns 202 with
    {id} at once.
    """
    body = request.get_json(silent=True)
    spec = _spec(body)
    try:
        job_id = _optimizations().submit({**spec, "grid": body.get("grid")})
    except (TypeError, ValueError) as error:
        abort(400, str(error))
    return jsonify(id=job_id), 202


@app.route("/api/optimizations")
def list_optimizations():
    """Every optimization, newest first: [{id, state, created, total, strategy, params, settings, grid}],
    settings being only the values that differ from the defaults."""
    service = _optimizations()
    jobs = []
    for job in service.list_runs():
        spec = service.spec(job["id"])
        jobs.append({**job, "strategy": _strategy_name(spec["strategy"]), "params": spec["params"],
                     "settings": _changed_settings(spec["settings"]), "grid": _grid(spec)})
    return jsonify(jobs)


@app.route("/api/optimizations/<job_id>")
def optimization(job_id):
    """
    {id, state, created, started, finished, error, total, code_changed, strategy, params, settings,
    grid: [{name, values}], statistics: [{name, unit}], rows: [{values, statistics, error}]}. rows
    are the combinations finished so far, in that order.
    """
    service = _optimizations()
    # the state first: once it is done, the rows read after it are complete
    status, spec = service.status(job_id), service.spec(job_id)
    rows = [{**row, "statistics": row["statistics"] and {name: row["statistics"].get(name) for name in _OPTIMIZED_STATISTICS}}
            for row in service.results(job_id)]
    return jsonify({**status, "strategy": _strategy_name(spec["strategy"]), "params": spec["params"],
                    "settings": spec["settings"], "grid": _grid(spec), "rows": rows,
                    "statistics": [{"name": name, "unit": UNITS[name]} for name in _OPTIMIZED_STATISTICS],
                    "code_changed": status["code"] != code_hash(spec["strategy"]) if status.get("code") else None})


@app.route("/api/optimizations/<job_id>/stop", methods=["POST"])
def stop_optimization(job_id):
    """Stops it once the runs going now are finished. Its finished rows are kept."""
    _optimizations().stop(job_id)
    return jsonify(id=job_id), 202
