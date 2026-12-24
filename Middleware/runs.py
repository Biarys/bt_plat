"""
Runs backtests for the web app and keeps their results, so a request never waits for a backtest
and a result outlives the server.

A run is asked for with a spec, plain JSON that is enough to repeat it:

    {"strategy": "main:StrategySMALong",            # module:class
     "settings": {"buy_on": "Open", "margin": 0.5},  # Settings fields, the rest default
     "params": {"fast": 10},                         # see strategy_params
     "data": {"reader": "csv_files", "path": "Tests/MultiCharts/data"}}

Each run gets a folder, runs/<id>/:

    spec.json        the spec, with every Settings field filled in
    status.json      state (queued, running, done, failed), times, the error, code: a hash of
                     the strategy's file, and code_file: where that file is
    strategy.txt     a copy of the strategy's file as the run used it. Not .py, so that it is never
                     taken for code to watch or import. Runs saved before don't have it
    trades.csv       result.trade_list
    equity.csv       Equity, Benchmark (statistics.benchmark) and Drawdown_pct
                     (statistics.drawdown), by date. Runs saved before have only Equity
    statistics.json  statistics.summary, a dict per column (All, Long, Short, Benchmark).
                     Infinity is saved as the text "inf" or "-inf", NaN as null
    universe.csv     the universe, if the run had one

The state is kept on disk, not in memory, so every process of the server sees the same runs.
Runs go to a process pool. RunService assumes it is the only one using its folder: when it
starts, runs left queued or running by a server that stopped are marked failed.
"""
import json
import multiprocessing
import os
import re
import shutil
import time
import traceback
import uuid
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import asdict
from datetime import datetime
from functools import lru_cache

import numpy as np
import pandas as pd

from Backtest import constants as C
from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings
from .strategy_code import load_strategy, source_hash, strategy_source, version

QUEUED, RUNNING, DONE, FAILED = "queued", "running", "done", "failed"
_ID = re.compile(r"[0-9a-f]{12}")


class RunNotFound(KeyError):
    pass


class RunNotDone(RuntimeError):
    pass


class JobFolder:
    """
    Jobs saved in folder, each in <id>/ with a spec.json and a status.json. The base of RunService
    and OptimizationService. Jobs left queued or running by a server that stopped are marked failed.
    """
    def __init__(self, folder):
        self.folder = folder
        os.makedirs(folder, exist_ok=True)
        for job in self.list_runs():
            if job["state"] in (QUEUED, RUNNING):
                _set_status(self._path(job["id"]), FAILED, error="interrupted: the server stopped")

    def _create(self, spec):
        """Saves a checked spec as a new queued job. Returns its id and folder."""
        job_id = uuid.uuid4().hex[:12]
        folder = os.path.join(self.folder, job_id)
        os.makedirs(folder)
        _write_json(os.path.join(folder, "spec.json"), spec)
        _set_status(folder, QUEUED, id=job_id, created=_now(), code=None)
        _save_code(folder, spec["strategy"])
        return job_id, folder

    def status(self, run_id):
        """{id, state, created, started, finished, error}"""
        return _read_json(os.path.join(self._path(run_id), "status.json"))

    def spec(self, run_id):
        return _read_json(os.path.join(self._path(run_id), "spec.json"))

    def code(self, run_id):
        """The strategy's file as the run used it, as text. None if the run was saved without it."""
        return _read_code(os.path.join(self._path(run_id), "strategy.txt"))

    def code_now(self, run_id):
        """The same file as it is now, even if it can't be loaded. None if it is gone or not known."""
        return _read_code(self.status(run_id).get("code_file"))

    def list_runs(self):
        """The status of every run, newest first."""
        runs = []
        for name in os.listdir(self.folder):
            path = os.path.join(self.folder, name, "status.json")
            if _ID.fullmatch(name) and os.path.exists(path):
                runs.append(_read_json(path))
        return sorted(runs, key=lambda run: run.get("created", ""), reverse=True)

    def _path(self, run_id):
        # the id goes into a path, so only ids this service makes are let through
        if not _ID.fullmatch(run_id or "") or not os.path.isdir(os.path.join(self.folder, run_id)):
            raise RunNotFound(run_id)
        return os.path.join(self.folder, run_id)


class RunService(JobFolder):
    """
    - folder:  where the runs are saved
    - workers: processes for running backtests. 0 runs each one in submit, before it returns,
               which is handy for tests and debugging
    """
    def __init__(self, folder, workers=2):
        super().__init__(folder)
        self.workers = workers
        self._pool = None
        self._pool_code = None

    def submit(self, spec):
        """
        Checks the spec, saves it and queues the run. Returns the run id. A spec that can't run
        raises ValueError (or TypeError for an unknown Settings field) before anything is saved.
        """
        spec = _check(spec)
        run_id, folder = self._create(spec)
        if self.workers == 0:
            _execute(spec, folder)
        else:
            try:
                future = self._get_pool().submit(_execute, spec, folder)
            except BrokenProcessPool:
                # a worker died and took the pool with it: start a new one
                self._pool = None
                future = self._get_pool().submit(_execute, spec, folder)
            future.add_done_callback(lambda done: _worker_stopped(done, folder))
        return run_id

    def _get_pool(self):
        code = version()
        if self._pool is not None and code != self._pool_code:
            # its workers keep the code they imported. They finish the runs they were given
            self._pool.shutdown(wait=False)
            self._pool = None
        if self._pool is None:
            # spawn, so a worker imports from disk and doesn't copy the server's modules
            self._pool = ProcessPoolExecutor(self.workers, mp_context=multiprocessing.get_context("spawn"))
            self._pool_code = code
        return self._pool

    def statistics(self, run_id):
        return _read_json(self._done(run_id, "statistics.json"))

    def trades(self, run_id, symbol=None):
        """The trade list, or one symbol's trades."""
        trades = _load_trades(self._done(run_id, "trades.csv"))
        return trades if symbol is None else trades[trades[C.SYMBOL] == symbol]

    def equity(self, run_id):
        """DataFrame by date: Equity, and Benchmark and Drawdown_pct if the run saved them."""
        return _load_frame(self._done(run_id, "equity.csv"))

    def universe(self, run_id):
        """The universe frame, or None if the run had none."""
        path = self._done(run_id, "universe.csv")
        return pd.read_csv(path, index_col=0, parse_dates=True) if os.path.exists(path) else None

    def close(self):
        if self._pool is not None:
            self._pool.shutdown()
            self._pool = None

    def _done(self, run_id, name):
        state = self.status(run_id)["state"]
        if state != DONE:
            raise RunNotDone(f"run {run_id} is {state}")
        return os.path.join(self._path(run_id), name)


PARAM_TYPES = (bool, int, float, str)


def strategy_params(strategy):
    """
    What a run's params can change: the plain values (numbers, text, True or False) that the
    strategy class or its parents set, name -> default. universe_size counts only if the strategy
    has a universe.
    """
    from Backtest.platform_core import Backtest
    params = {}
    for cls in reversed(strategy.__mro__):
        for name, value in vars(cls).items():
            if not name.startswith("_") and (value is None or isinstance(value, PARAM_TYPES)):
                params[name] = value
    if strategy.universe is Backtest.universe:
        params.pop("universe_size", None)
    return params


def _check_param(strategy, name, value, default):
    if default is None:
        fits = isinstance(value, PARAM_TYPES)
    elif isinstance(default, bool):
        fits = isinstance(value, bool)
    elif isinstance(default, int):
        fits = isinstance(value, int) and not isinstance(value, bool)
    elif isinstance(default, float):
        fits = isinstance(value, (int, float)) and not isinstance(value, bool)
    else:
        fits = isinstance(value, str)
    if not fits:
        raise ValueError(f"{strategy.__name__}.{name} is {type(default).__name__}, got {value!r}")


def check_needs(strategy, settings):
    """Raises ValueError if the settings need something that is missing: a strategy with its own sizes, or Java."""
    if settings.position_size_type == "custom" and strategy(strategy.__name__, settings=settings).custom_stop_size is None:
        raise ValueError(f"position_size_type 'custom' needs sizes from the strategy, and {strategy.__name__} "
                         f"doesn't set self.custom_stop_size in __init__")
    # pyspark looks for Java in these two places
    if settings.backtest_engine.lower() == "spark" and not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        raise ValueError("backtest_engine 'spark' needs Java, which isn't installed")


def _check(spec):
    """The spec with defaults and every Settings field filled in, or ValueError."""
    if not isinstance(spec, dict):
        raise ValueError("the spec must be a JSON object")
    strategy = load_strategy(spec.get("strategy"))
    settings = Settings(**(spec.get("settings") or {}))
    params = spec.get("params") or {}
    defaults = strategy_params(strategy)
    for name, value in params.items():
        if name not in defaults:
            raise ValueError(f"'{name}' is not a param of {strategy.__name__}: {sorted(defaults)}")
        _check_param(strategy, name, value, defaults[name])
    check_needs(strategy, settings)
    data = spec.get("data") or {}
    try:
        ReaderFactory(data.get("reader"), data.get("path"))
    except Exception as error:
        raise ValueError(f"can't read the data {data}: {error}") from error
    return {"strategy": spec["strategy"], "settings": asdict(settings), "params": params, "data": data}


def _execute(spec, folder):
    """Runs one spec and saves the result in folder. Runs in a worker process."""
    _set_status(folder, RUNNING, started=_now())
    try:
        strategy = load_strategy(spec["strategy"])
        # again, since the file may have been edited while the run was queued
        _save_code(folder, spec["strategy"])
        run = strategy(strategy.__name__, settings=Settings(**spec["settings"]))
        for name, value in spec["params"].items():
            setattr(run, name, value)
        result = run.run(ReaderFactory(spec["data"]["reader"], spec["data"]["path"]))

        result.trade_list.to_csv(os.path.join(folder, "trades.csv"), index=False)
        statistics = result.statistics
        equity = pd.DataFrame({"Equity": result.portfolio.equity_curve, "Benchmark": statistics.benchmark,
                               "Drawdown_pct": statistics.drawdown["Drawdown_pct"]})
        equity.rename_axis(C.DATE).to_csv(os.path.join(folder, "equity.csv"))
        _write_json(os.path.join(folder, "statistics.json"), _summary_json(statistics.summary))
        if result.universe is not None:
            result.universe.to_csv(os.path.join(folder, "universe.csv"))
        _set_status(folder, DONE, finished=_now())
    except Exception:
        _set_status(folder, FAILED, finished=_now(), error=traceback.format_exc())


def _save_code(folder, strategy):
    """Copies the strategy's file as it is now into the job's folder, and its hash into the status."""
    name, content = strategy_source(strategy)
    if content is None:
        return
    with open(os.path.join(folder, "strategy.txt"), "wb") as file:
        file.write(content)
    _set_status(folder, _read_json(os.path.join(folder, "status.json"))["state"], code=source_hash(content), code_file=name)


def _read_code(path):
    if path is None or not os.path.exists(path):
        return None
    with open(path, encoding="utf-8", errors="replace") as file:
        return file.read()


def _worker_stopped(future, folder):
    # _execute catches its own errors, so this is a worker that died (out of memory, killed)
    if not future.cancelled() and future.exception() is not None:
        _set_status(folder, FAILED, finished=_now(), error=f"the worker stopped: {future.exception()!r}")


# a finished run doesn't change, so what is read from it can be kept
@lru_cache(maxsize=32)
def _load_trades(path):
    return pd.read_csv(path, parse_dates=[C.DATE_ENTRY])


@lru_cache(maxsize=32)
def _load_frame(path):
    return pd.read_csv(path, index_col=0, parse_dates=True)


def _summary_json(summary):
    """summary as {column: {statistic: value}}. JSON has no NaN or infinity: NaN is null and
    infinity "inf" or "-inf", e.g. the profit factor of a run without losses."""
    return {column: {name: _json_number(number) for name, number in summary[column].items()} for column in summary}


def _json_number(number):
    if pd.isna(number):
        return None
    if np.isinf(number):
        return "inf" if number > 0 else "-inf"
    return float(number)


def _set_status(folder, state, **fields):
    path = os.path.join(folder, "status.json")
    status = _read_json(path) if os.path.exists(path) else {}
    _write_json(path, {**status, "state": state, **fields})


def _write_json(path, value):
    # write then rename, so a reader never sees half a file
    temporary = f"{path}.{os.getpid()}.tmp"
    with open(temporary, "w") as file:
        json.dump(value, file, indent=1)
    for attempt in range(10):
        try:
            return os.replace(temporary, path)
        except PermissionError:
            # Windows refuses while another process reads the file
            if attempt == 9:
                raise
            time.sleep(0.05)


def _read_json(path):
    with open(path) as file:
        return json.load(file)


def _now():
    return datetime.now().isoformat(timespec="seconds")
