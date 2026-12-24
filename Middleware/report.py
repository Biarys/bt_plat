"""What the report under a run is drawn from: monthly and yearly returns, and how its trades are spread out."""
import math

import numpy as np
import pandas as pd

from Backtest import constants as C
from Backtest.statistics import _monthly_table, _periods

BINS = 40


def report(equity, trades, start_amount):
    """
    {monthly, yearly, trade_returns, days_held}:
        - monthly:       {months, rows: [{year, values}]}, a return per month, null where there is none
        - yearly:        [{year, value, benchmark}]. benchmark is missing if the run didn't save it
        - trade_returns: histogram of the closed trades' returns, after fees
        - days_held:     histogram of the days they were held
    Returns are fractions. A histogram is described at histogram().

    equity and trades are RunService.equity and RunService.trades.
    """
    table = _monthly_table(_periods(equity["Equity"], start_amount, "M"))
    yearly = pd.DataFrame({"value": _periods(equity["Equity"], start_amount, "Y")["Return"]})
    if "Benchmark" in equity:
        yearly["benchmark"] = _periods(equity["Benchmark"], start_amount, "Y")["Return"]
    closed = trades[(trades[C.WEIGHT] > 0) & (trades[C.DATE_EXIT] != "Open")]
    days = pd.to_timedelta(closed[C.TRADE_DURATION]) / pd.Timedelta(days=1)
    return {
        "monthly": {"months": list(table.columns),
                    "rows": [{"year": int(year), "values": numbers(row)} for year, row in table.iterrows()]},
        "yearly": [{"year": period.year, **dict(zip(yearly.columns, numbers(row)))}
                   for period, row in yearly.iterrows()],
        "trade_returns": histogram(closed[C.PCT_PROFIT]),
        "days_held": histogram(days),
    }


def histogram(values, bins=BINS):
    """
    [{from, to, count}] in order, with from included and to not. The edges are round numbers and one
    is 0, so no bar mixes gains and losses. A few far values would squeeze the rest into one bar, so
    the lowest and highest 1% share the end bars: from is null in the first, or to in the last,
    if it holds values past its edge.
    """
    values = np.asarray(values, dtype=float)
    values = values[np.isfinite(values)]
    if not len(values):
        return []
    low, high = np.percentile(values, [1, 99])
    width = _round_up((high - low) / bins) if high > low else _round_up(abs(high) / bins or 1)
    # the bar each value is in, counted from 0. The small addition is for 0.3 / 0.1 = 2.9999999999999996
    def bar(value):
        return np.floor(value / width + 1e-9).astype(int)
    first, last = int(bar(low)), int(bar(high))
    places = bar(values)
    counts = np.bincount(np.clip(places, first, last) - first, minlength=last - first + 1)
    result = [{"from": _edge(i, width), "to": _edge(i + 1, width), "count": int(count)}
              for i, count in enumerate(counts, first)]
    if places.min() < first:
        result[0]["from"] = None
    if places.max() > last:
        result[-1]["to"] = None
    return result


def _round_up(width):
    """The next of 1, 2, 5, 10, 20, 50... or 0.1, 0.2, 0.5... from width up."""
    power = 10.0 ** math.floor(math.log10(width))
    return next(step * power for step in (1, 2, 5, 10) if step * power >= width * (1 - 1e-9))


def _edge(i, width):
    return float(f"{i * width:.10g}")


def numbers(row):
    """A list for JSON, which has no NaN: it is None."""
    return [None if pd.isna(value) else float(value) for value in row]
