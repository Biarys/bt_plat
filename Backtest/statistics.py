import numpy as np
import pandas as pd

from Backtest import constants as C

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# what each statistic in summary is measured in, for showing it: money ($), pct (a fraction, 0.1 is
# 10%), ratio, count or days. A new statistic needs an entry here
UNITS = {
    "Final equity": "money", "Total return": "pct", "CAGR": "pct", "Sharpe": "ratio", "Sortino": "ratio",
    "Max drawdown": "money", "Max drawdown pct": "pct", "Longest drawdown days": "days",
    "Time in market": "pct", "Net profit": "money", "Gross profit": "money", "Gross loss": "money",
    "Profit factor": "ratio", "Open profit": "money", "Fees": "money", "Trades": "count",
    "Open trades": "count", "Winning trades": "count", "Losing trades": "count", "Win rate": "pct",
    "Average trade": "money", "Average win": "money", "Average loss": "money", "Win/loss ratio": "ratio",
    "Largest win": "money", "Largest loss": "money", "Average days held": "days", "Average MFE": "money",
    "Average MAE": "money", "Excess CAGR": "pct",
}


class Statistics:
    """
    Statistics of a finished backtest. Percentages are fractions: 0.1 is 10%.

    - summary:       one row per statistic, with columns All, Long and Short. Statistics that
                     need the equity curve are only known for All
    - by_symbol:     the trade statistics for each asset
    - monthly:       profit and return per month, from the equity curve
    - annual:        the same per year
    - monthly_table: monthly returns, a row per year and a column per month
    - drawdown:      distance of equity from its highest value so far, in $ and as a fraction
    - benchmark:     equity of buying and holding benchmark_close, see _buy_and_hold. Its
                     equity statistics are the Benchmark column of summary, and "Excess CAGR"
                     is the CAGR of All minus the benchmark's, a yearly difference that stays
                     readable over long runs. None without benchmark_close

    Trades that are still open count in the equity curve, but not in the trade statistics, except
    for "Open trades" and "Open profit". Trades skipped because cash ran short don't count.

    Inputs:
        - trade_list: DataFrame from build_trade_list
        - equity: Series with the portfolio value at each bar's close
        - in_market: boolean array, whether there was a position on each bar
        - start_amount: portfolio value before the first bar
        - benchmark_close: optional DataFrame of closes, a column per asset, on the dates of equity
    """
    def __init__(self, trade_list, equity, in_market, start_amount, benchmark_close=None):
        trades = trade_list[trade_list[C.WEIGHT] > 0]
        self.drawdown = _drawdown(equity, start_amount)
        self.monthly = _periods(equity, start_amount, "M")
        self.annual = _periods(equity, start_amount, "Y")
        self.monthly_table = _monthly_table(self.monthly)
        self.summary = pd.DataFrame({
            "All": {**_equity_statistics(equity, self.drawdown, self.monthly, in_market, start_amount),
                    **_trade_statistics(trades)},
            C.LONG: _trade_statistics(trades[trades[C.DIRECTION] == C.LONG]),
            C.SHORT: _trade_statistics(trades[trades[C.DIRECTION] == C.SHORT]),
        }, dtype=float)
        self.benchmark = None
        if benchmark_close is not None:
            self.benchmark, held = _buy_and_hold(benchmark_close, start_amount)
            drawdown = _drawdown(self.benchmark, start_amount)
            monthly = _periods(self.benchmark, start_amount, "M")
            self.summary["Benchmark"] = pd.Series(
                _equity_statistics(self.benchmark, drawdown, monthly, held, start_amount), dtype=float)
            self.summary.loc["Excess CAGR", "All"] = (
                self.summary.loc["CAGR", "All"] - self.summary.loc["CAGR", "Benchmark"])
        self.by_symbol = statistics_by_symbol(trades)

    def __repr__(self):
        return self.summary.to_string(float_format=lambda x: f"{x:,.4f}", na_rep="")


def statistics_by_symbol(trades):
    """The trade statistics of each asset, a row per asset. trades must not have skipped ones (Weight 0)."""
    by_symbol = {symbol: _trade_statistics(group) for symbol, group in trades.groupby(C.SYMBOL)}
    return pd.DataFrame.from_dict(by_symbol, orient="index", columns=list(_trade_statistics(trades)), dtype=float)


def _divide(a, b):
    """A ratio without a denominator is unknown, not an error."""
    return a / b if b else np.nan


def _buy_and_hold(close, start_amount):
    """
    Equity of start_amount split evenly over the assets in close, each bought at its first close
    and held to the end, never rebalanced. Shares are fractional and there are no costs. The part
    for an asset that starts later stays cash until its first bar. A close of 0 or a missing one
    counts as no data yet. Returns the equity and whether anything is held on each bar.
    """
    close = close.where(close > 0).ffill()
    close = close.loc[:, close.notna().any()]
    if close.empty:
        return pd.Series(float(start_amount), index=close.index, name="Benchmark"), np.zeros(len(close), bool)
    part = start_amount / close.shape[1]
    shares = part / close.bfill().iloc[0]
    value = (close * shares).fillna(part)
    return value.sum(axis=1).rename("Benchmark"), close.notna().any(axis=1).to_numpy()


def _drawdown(equity, start_amount):
    peak = equity.cummax().clip(lower=start_amount)
    return pd.DataFrame({"Drawdown": equity - peak, "Drawdown_pct": equity / peak - 1})


def _periods(equity, start_amount, period):
    last = equity.groupby(equity.index.to_period(period)).last()
    previous = last.shift(fill_value=start_amount)
    profit = last - previous
    # a return on zero or negative equity has no meaning
    return pd.DataFrame({"Profit": profit, "Return": profit / previous.where(previous > 0)})


def _monthly_table(monthly):
    returns = monthly["Return"]
    table = pd.DataFrame({"Year": returns.index.year, "Month": returns.index.month,
                          "Return": returns.to_numpy()})
    table = table.pivot(index="Year", columns="Month", values="Return").reindex(columns=range(1, 13))
    return table.set_axis(MONTHS, axis=1)


def _longest_drawdown(drawdown):
    """Longest time from one equity high to the next, or to the last bar, in calendar days."""
    dates = drawdown.index.to_series()
    # floats can leave equity a tiny bit below its high
    at_high = drawdown["Drawdown_pct"] > -1e-9
    # before the first high the time counts from the first bar
    last_high = dates.where(at_high).ffill().shift().fillna(dates.iloc[0])
    return (dates - last_high)[~at_high | ~at_high.shift(fill_value=True)].max() / pd.Timedelta(days=1)


def _equity_statistics(equity, drawdown, monthly, in_market, start_amount):
    final = equity.iloc[-1]
    years = (equity.index[-1] - equity.index[0]) / pd.Timedelta(days=365.25)
    returns = monthly["Return"]
    # also unknown after the account went to zero or below, and with less than two months
    known = returns.notna().all() and (equity > 0).all() and len(returns) > 1
    mean = returns.mean() if known else np.nan
    downside = np.sqrt((returns.clip(upper=0) ** 2).mean())
    longest = _longest_drawdown(drawdown)
    return {
        "Final equity": final,
        "Total return": final / start_amount - 1,
        "CAGR": (max(final, 0) / start_amount) ** (1 / years) - 1 if years else np.nan,
        "Sharpe": _divide(mean, returns.std()) * np.sqrt(12),
        "Sortino": _divide(mean, downside) * np.sqrt(12),
        "Max drawdown": drawdown["Drawdown"].min(),
        "Max drawdown pct": drawdown["Drawdown_pct"].min(),
        "Longest drawdown days": 0 if pd.isna(longest) else longest,
        "Time in market": np.mean(in_market),
    }


def _trade_statistics(trades):
    still_open = trades[C.DATE_EXIT] == "Open"
    closed = trades[~still_open]
    profit = closed[C.DOLLAR_PROFIT]
    wins, losses = profit[profit > 0], profit[profit < 0]
    avg_win, avg_loss = _divide(wins.sum(), len(wins)), _divide(losses.sum(), len(losses))
    return {
        "Net profit": profit.sum(),
        "Gross profit": wins.sum(),
        "Gross loss": losses.sum(),
        # only wins gives infinity, no trades is unknown
        "Profit factor": np.inf if len(wins) and not len(losses) else _divide(wins.sum(), -losses.sum()),
        "Open profit": trades.loc[still_open, C.DOLLAR_PROFIT].sum(),
        "Fees": trades[C.FEES].sum(),
        "Trades": len(closed),
        "Open trades": still_open.sum(),
        "Winning trades": len(wins),
        "Losing trades": len(losses),
        "Win rate": _divide(len(wins), len(closed)),
        "Average trade": _divide(profit.sum(), len(closed)),
        "Average win": avg_win,
        "Average loss": avg_loss,
        "Win/loss ratio": avg_win / -avg_loss,
        "Largest win": wins.max(),
        "Largest loss": losses.min(),
        "Average days held": closed[C.TRADE_DURATION].mean() / pd.Timedelta(days=1),
        "Average MFE": closed[C.MFE].mean(),
        "Average MAE": closed[C.MAE].mean(),
    }
