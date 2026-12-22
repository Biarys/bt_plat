import logging
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property

import numpy as np
import pandas as pd

from Backtest import constants as C
from Backtest.portfolio import Portfolio
from Backtest.settings import Settings
from Backtest.statistics import Statistics
from Backtest.utils import _commission

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BacktestResult:
    """
    What one run of a strategy produced. Backtest.run returns a new one each time, so a result
    doesn't change when the strategy runs again.

    - name:       the strategy's name
    - settings:   the Settings the run used
    - trade_list: DataFrame from build_trade_list, one row per trade
    - portfolio:  the Portfolio after the run: equity_curve, value, avail_amount (cash), fees,
                  weights (share counts per bar and asset) and close
    - runs_at:    when the run started
    - universe:   the universe the run used (dates x assets, booleans), or None. Save it and give
                  it to the next run, so the universe isn't worked out again:
                  result.universe.to_csv(path), then
                  strategy.run(reader, universe=pd.read_csv(path, index_col=0, parse_dates=True))
    """
    name: str
    settings: Settings
    trade_list: pd.DataFrame
    portfolio: Portfolio
    runs_at: datetime
    universe: pd.DataFrame | None = None

    @cached_property
    def statistics(self):
        """
        Statistics of the run, with a benchmark of the run's own assets bought in equal parts and
        held. Calculated when first used.
        """
        return self._statistics(self.portfolio.close)

    def with_benchmark(self, prices):
        """
        Statistics of the run against buying and holding prices, a Series of closes such as an
        index, with the whole start amount. Missing dates take the last price before them.
        """
        dates = self.portfolio.close.index
        return self._statistics(prices.reindex(dates.union(prices.index)).ffill().reindex(dates).to_frame())

    def _statistics(self, benchmark_close):
        portfolio = self.portfolio
        # a position opened and stopped out on one bar is only in entry_shares
        in_market = ((portfolio.weights != 0) | (portfolio.entry_shares != 0)).any(axis=1)
        return Statistics(self.trade_list, portfolio.equity_curve, in_market, portfolio.start_amount,
                          benchmark_close)


def build_trade_list(trades, idx, keys, entry_shares, settings, last_dates) -> pd.DataFrame:
    """
    Builds the final trade list DataFrame from raw trade data and position sizes.

    Parameters:
        trades:       raw trades DataFrame from Agg_Trades
        idx:          time index of the portfolio
        keys:         list of asset names (must match entry_shares column order)
        entry_shares: 2D numpy array of shares opened on each bar (time x assets)
        settings:     Settings of the run, for the start amount and commission
        last_dates:   Series with the last date each asset has data for

    Returns:
        DataFrame with per-trade entry/exit metrics
    """
    logger.info("Generating trade list.")
    trade_list = trades.copy()
    trade_list[C.DATE_EXIT] = trade_list[C.DATE_EXIT].astype(str)
    trade_list = trade_list.sort_values(by=[C.DATE_EXIT, C.DATE_ENTRY, C.SYMBOL])
    trade_list = trade_list.reset_index(drop=True)

    # ! a work around failing dates, when buy and sell occur on the same candle -> a null row appears for entry stats
    # trade_list.dropna(inplace=True)

    trade_list[C.WEIGHT] = np.nan
    # ! temp putting stop loss value here
    trade_list[C.STOP_LOSS] = np.nan

    for asset in trade_list[C.SYMBOL].unique():
        asset_mask = trade_list[C.SYMBOL] == asset
        dates = trade_list.loc[asset_mask, C.DATE_ENTRY]
        asset_idx = trade_list.loc[asset_mask].index
        dates_locs = np.searchsorted(idx, dates)
        asset_loc = keys.index(asset)
        # ? might have problems with scaling (probably will)
        trade_list.loc[asset_idx, C.WEIGHT] = entry_shares[dates_locs, asset_loc]

    # display positive weight for short trades (instead of negative shares)
    trade_list[C.WEIGHT] = np.where(
        trade_list[C.DIRECTION] == C.LONG,
        trade_list[C.WEIGHT],
        -trade_list[C.WEIGHT],
    )

    # best and worst profit while the trade was open, before commission. Per share until here
    trade_list[C.MFE] *= trade_list[C.WEIGHT]
    trade_list[C.MAE] *= trade_list[C.WEIGHT]

    # $ change
    trade_list[C.DOLLAR_CHANGE] = trade_list[C.EXIT_PRICE] - trade_list[C.ENTRY_PRICE]

    # % change
    trade_list[C.PCT_CHANGE] = (
        trade_list[C.EXIT_PRICE] - trade_list[C.ENTRY_PRICE]
    ) / trade_list[C.ENTRY_PRICE]

    # $ profit
    trade_list[C.DOLLAR_PROFIT] = trade_list[C.WEIGHT] * trade_list[C.DOLLAR_CHANGE]
    trade_list[C.DOLLAR_PROFIT] = np.where(
        trade_list[C.DIRECTION] == C.LONG,
        trade_list[C.DOLLAR_PROFIT],
        -trade_list[C.DOLLAR_PROFIT],
    )

    # commission for the entry, and for the exit if there was one. Profit is after commission
    fees = _commission(trade_list[C.WEIGHT], trade_list[C.ENTRY_PRICE], settings) + np.where(
        trade_list[C.DATE_EXIT] == "Open",
        0,
        _commission(trade_list[C.WEIGHT], trade_list[C.EXIT_PRICE], settings),
    )
    trade_list[C.DOLLAR_PROFIT] -= fees

    # % profit
    trade_list[C.PCT_PROFIT] = np.where(
        trade_list[C.DIRECTION] == C.LONG,
        trade_list[C.PCT_CHANGE],
        -trade_list[C.PCT_CHANGE],
    )
    # trades that were skipped have no size and no commission
    entry_value = trade_list[C.WEIGHT] * trade_list[C.ENTRY_PRICE]
    trade_list[C.PCT_PROFIT] -= np.where(fees > 0, fees / entry_value.where(entry_value > 0, 1), 0)

    cum_profit = trade_list[C.DOLLAR_PROFIT].cumsum()
    trade_list[C.CUM_PROFIT] = cum_profit
    trade_list[C.PORTFOLIO_VALUE] = cum_profit + settings.start_amount

    # position value at entry
    trade_list[C.POSITION_VALUE] = trade_list[C.WEIGHT] * trade_list[C.ENTRY_PRICE]

    # time held. Open trades are measured to the asset's last bar, same as their exit price
    exit_dt = pd.to_datetime(trade_list[C.DATE_EXIT], errors="coerce", format="ISO8601")
    exit_dt = exit_dt.fillna(trade_list[C.SYMBOL].map(last_dates))
    trade_list[C.TRADE_DURATION] = exit_dt - trade_list[C.DATE_ENTRY]
    trade_list[C.FEES] = fees

    return trade_list
