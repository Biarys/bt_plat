import itertools
import logging
from concurrent.futures import ProcessPoolExecutor
from dataclasses import fields, replace

import pandas as pd

from Backtest.data_reader import ReaderFactory
from Backtest.settings import Settings

logger = logging.getLogger(__name__)

_SETTINGS_FIELDS = {f.name for f in fields(Settings)}
# prices and universe shared by the runs of one worker process
_frames = None
_universe = None


def optimize(strategy, reader, params, settings=None, sort_by="Net profit", workers=None, universe=None):
    """
    Grid search: runs the strategy once for every combination of the parameter values.

    Inputs:
        - strategy: a Backtest subclass
        - reader: a ReaderFactory. The prices are read once and shared by all runs
        - params: dict of name -> list of values. A name is a Settings field or an attribute the
                  strategy class sets, such as `fast = 5`
        - settings: the Settings the parameters change, default Settings()
        - sort_by: statistic of statistics.summary["All"] to sort by, highest first
        - workers: number of processes. None runs the combinations one after another
        - universe: a ready universe for every run, such as result.universe of one run, so it
                    isn't worked out again for each combination. See Backtest.run

    Returns a DataFrame with one row per combination: the parameter values, then the statistics.
    """
    settings = Settings() if settings is None else settings
    _check_params(strategy, params)
    if universe is not None and "universe_size" in params:
        raise ValueError("a given universe doesn't change with universe_size, leave one of them out.")
    frames = dict(reader.read_data(key) for key in reader.keys)
    names = list(params)
    combinations = [dict(zip(names, values)) for values in itertools.product(*params.values())]
    logger.info(f"Optimizing {strategy.__name__} over {len(combinations)} combinations.")

    tasks = [(strategy, settings, combination) for combination in combinations]
    if workers:
        with ProcessPoolExecutor(workers, initializer=_share, initargs=(frames, universe)) as pool:
            summaries = list(pool.map(_run_task, tasks))
    else:
        _share(frames, universe)
        summaries = [_run_task(task) for task in tasks]

    result = pd.concat([pd.DataFrame(combinations), pd.DataFrame(summaries)], axis=1)
    if sort_by is not None:
        result = result.sort_values(sort_by, ascending=False, kind="stable", ignore_index=True)
    return result


def _check_params(strategy, params):
    for name, values in params.items():
        if name not in _SETTINGS_FIELDS and (not hasattr(strategy, name) or callable(getattr(strategy, name))):
            raise ValueError(f"'{name}' is neither a Settings field nor an attribute of {strategy.__name__}.")
        if not len(values):
            raise ValueError(f"'{name}' has no values.")


def _share(frames, universe=None):
    global _frames, _universe
    _frames, _universe = frames, universe


def _run_task(task):
    strategy, settings, combination = task
    return run_combination(strategy, ReaderFactory("at", _frames), settings, combination, _universe)


def run_combination(strategy, reader, settings, combination, universe=None):
    """One run with the given parameter values. Returns the 'All' statistics as a dict."""
    changed = {k: v for k, v in combination.items() if k in _SETTINGS_FIELDS}
    name = ", ".join(f"{k}={v}" for k, v in combination.items())
    run = strategy(name, settings=replace(settings, **changed))
    for k, v in combination.items():
        if k not in _SETTINGS_FIELDS:
            setattr(run, k, v)
    return run.run(reader, universe=universe).statistics.summary["All"].to_dict()
