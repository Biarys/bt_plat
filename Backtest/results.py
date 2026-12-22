import numpy as np
import pandas as pd
import logging

from Backtest import constants as C
from Backtest.utils import _commission

logger = logging.getLogger(__name__)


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
