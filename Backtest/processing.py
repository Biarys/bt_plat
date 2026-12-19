import pandas as pd
import numpy as np
from dataclasses import dataclass, field
from Backtest import constants as C
from Backtest.settings import Settings
from Backtest.utils import _find_signals, _remove_dups

def _merge_signals(cond, out, rep, col_name):
    """out is [exit label, entry label]; the exit wins if both happen on one bar."""
    df = np.select(cond, out, default="")
    entries = np.flatnonzero(df == out[1])
    if len(entries) > 0:
        df = pd.DataFrame(df, index=rep.data.index, columns=[col_name])
        df = df.replace("", np.nan)

        # start from the first entry that really happens, so an exit never comes first
        df = df.iloc[entries[0]:]
        df = _remove_dups(df)
    # if there are no position entries, return empty dataframe
    else:
        df = pd.DataFrame([], index=rep.data.index, columns=[col_name])

    return df

def _add_stop_exits(rep, buy, sell, short, cover):
    """
    Adds exits caused by stops to the sell and cover signals.

    Where a stop sits depends on when the position was opened, and the next position depends on
    when the stop closed this one, so the bars are walked in order.

    Inputs:
        - rep: Repeater holding asset data and stops
        - buy, sell, short, cover: boolean Series, already delayed
    Output:
        Returns the sell and cover Series including stop exits
    """
    n = len(rep.data)
    low, high = rep.data[C.LOW].to_numpy(), rep.data[C.HIGH].to_numpy()
    entries = {C.BUY: buy.to_numpy(), C.SHORT: short.to_numpy()}
    exits = {C.BUY: sell.to_numpy(copy=True), C.SHORT: cover.to_numpy(copy=True)}
    entry_delay = {C.BUY: Settings.buy_delay, C.SHORT: Settings.short_delay}
    exit_delay = {C.BUY: Settings.sell_delay, C.SHORT: Settings.cover_delay}
    entry_on = {C.BUY: Settings.buy_on, C.SHORT: Settings.short_on}
    stops = {side: [(level.to_numpy(), trail) for s, level, trail in rep.stops if s == side]
             for side in (C.BUY, C.SHORT)}

    def is_hit(side, i):
        if side == C.BUY:
            return any(low[i] < level for level in levels)
        return any(high[i] > level for level in levels)

    held, levels, exit_bar = None, [], None
    for i in range(n):
        if held and exit_bar is None and is_hit(held, i):
            exit_bar = i + exit_delay[held]
        if held and exit_bar == i:
            exits[held][i] = True

        enter = [side for side in (C.BUY, C.SHORT) if entries[side][i] and not exits[side][i]]
        if held and (exits[held][i] or any(side != held for side in enter)):
            held = None
        if held is None and len(enter) == 1:
            held, exit_bar = enter[0], None
            # the stop is set from the bar that gave the signal, not from the fill bar
            levels = [level[i - entry_delay[held]] for level, _ in stops[held]]
            # filled at the open after the signal, so the rest of this bar can already hit the
            # stop. An asset can't enter and exit on one bar, so leave on the next at the earliest
            if entry_on[held] == C.OPEN and entry_delay[held] > 0 and is_hit(held, i):
                exit_bar = i + max(exit_delay[held], 1)

        if held:
            # a trailing stop only moves in favor of the position. fmax/fmin skip missing values
            tighter = np.fmax if held == C.BUY else np.fmin
            levels = [tighter(now, level[i]) if trail else now
                      for now, (level, trail) in zip(levels, stops[held])]

    return pd.Series(exits[C.BUY], index=sell.index), pd.Series(exits[C.SHORT], index=cover.index)

def generate_trade_signals(rep):
    """
    Find trade signals for current asset.

    An asset holds one position at a time: a short entry also closes an open long, and a buy
    also closes an open short. A buy and a short on the same bar contradict each other, so any
    open position is closed and nothing is opened.

    Output:
        - all_merged: DataFrame containing all long and short merged positions
    """
    
    buy_cond = _find_signals(rep.all_cond[C.BUY])
    short_cond = _find_signals(rep.all_cond[C.SHORT])
    sell_cond = _find_signals(rep.all_cond[C.SELL])
    cover_cond = _find_signals(rep.all_cond[C.COVER])

    # delay implementation
    _buy_shift = buy_cond.shift(Settings.buy_delay)
    _sell_shift = sell_cond.shift(Settings.sell_delay)
    _short_shift = short_cond.shift(Settings.short_delay)
    _cover_shift = cover_cond.shift(Settings.cover_delay)

    sell = _sell_shift == 1
    cover = _cover_shift == 1
    if rep.stops:
        sell, cover = _add_stop_exits(rep, _buy_shift == 1, sell, _short_shift == 1, cover)
    # an entry cancelled by its own exit on the same bar must not close the other side
    buy = (_buy_shift == 1) & ~sell
    short = (_short_shift == 1) & ~cover

    long_df = _merge_signals([sell | short, buy], [C.SELL, C.BUY], rep, C.LONG)
    short_df = _merge_signals([cover | buy, short], [C.COVER, C.SHORT], rep, C.SHORT)

    all_merged = pd.concat([long_df, short_df], axis=1)
    all_merged.index.name = "Date"
    return all_merged

def match_trans_prices(rep, all_merged):
    """
    Looks up transaction price for current asset

    Inputs:
        - rep: Repeater holding asset data
        - all_merged: DataFrame containing all long and short trade signals

    Output:
        Returns a dictionary with 'buy_price', 'sell_price', 'short_price', 'cover_price'
    """
    buy_index = all_merged[all_merged[C.LONG]==C.BUY].index
    sell_index = all_merged[all_merged[C.LONG]==C.SELL].index
    short_index = all_merged[all_merged[C.SHORT]==C.SHORT].index
    cover_index = all_merged[all_merged[C.SHORT]==C.COVER].index

    buy_price = rep.data[Settings.buy_on][buy_index]
    sell_price = rep.data[Settings.sell_on][sell_index]
    short_price = rep.data[Settings.short_on][short_index]
    cover_price = rep.data[Settings.cover_on][cover_index]

    buy_price.name = rep.name
    sell_price.name = rep.name
    short_price.name = rep.name
    cover_price.name = rep.name
    
    return {
        "buy_price": buy_price,
        "sell_price": sell_price,
        "short_price": short_price,
        "cover_price": cover_price
    }

@dataclass
class AggTransPrice:
    """
    Aggregate version of TransPrice that keeps transaction price for all stocks
    """
    buy_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    sell_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    short_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    cover_price: pd.DataFrame = field(default_factory=pd.DataFrame)

def match_entry_ranks(rep, rank, trans_prices_dict):
    """
    Looks up the rank of each entry for current asset

    Inputs:
        - rep: Repeater holding asset data
        - rank: Series set by the strategy, empty if it has no ranking
        - trans_prices_dict: dictionary of transaction prices
    Output:
        Returns a Series with the rank on the bar that gave the signal, indexed by entry bar
    """
    # the fill bar can be later than the signal, and its rank isn't known yet at the fill
    rank = rank.reindex(rep.data.index).astype(float)
    ranks = pd.concat([
        rank.shift(Settings.buy_delay)[trans_prices_dict["buy_price"].index],
        rank.shift(Settings.short_delay)[trans_prices_dict["short_price"].index],
    ])
    return ranks.sort_index().rename(rep.name)

def generate_trades(rep, all_merged, trans_prices_dict):
    """
    Generates DataFrame with trade entries, exits, and transaction prices

    Inputs:
        - rep: Repeater holding asset data
        - all_merged: raw trade signals from generate_trade_signals
        - trans_prices: dictionary of transaction prices
    Outputs:
        dictionary containing:
        - trades: DataFrame with trade entry, exits
        - price_fluctuation_dollar: dollar change
    """
    in_trade = all_merged.ffill()
    in_trade = in_trade[(in_trade[C.LONG] == C.BUY) | (in_trade[C.SHORT] == C.SHORT)]

    long = trans_prices_dict["buy_price"].reset_index()
    sell = trans_prices_dict["sell_price"].reset_index()
    short = trans_prices_dict["short_price"].reset_index()
    cover = trans_prices_dict["cover_price"].reset_index()

    long[C.DIRECTION] = C.LONG
    short[C.DIRECTION] = C.SHORT

    long = long.join(sell, how="outer", lsuffix="_entry", rsuffix="_exit")
    short = short.join(cover, how="outer", lsuffix="_entry", rsuffix="_exit")

    trades = pd.concat([long, short])
    still_open = trades[C.DATE_EXIT].isna()
    trades[C.DATE_EXIT] = trades[C.DATE_EXIT].astype(str).mask(still_open, "Open")

    # hardcoded Close cuz if still in trade, needs latest quote
    trades[rep.name + "_exit"] = trades[rep.name + "_exit"].fillna(rep.data.iloc[-1][C.CLOSE])

    trades[C.SYMBOL] = rep.name

    trades.rename(
        columns={
            rep.name + "_entry": C.ENTRY_PRICE,
            rep.name + "_exit": C.EXIT_PRICE,
        },
        inplace=True)

    # ? use in_trade_price - in_trade_price.shift(1) ?
    price_fluctuation_dollar = rep.data[C.CLOSE] - rep.data[C.CLOSE].shift()
    price_fluctuation_dollar.name = rep.name
    
    return {
        "trades": trades,
        "price_fluctuation_dollar": price_fluctuation_dollar
    }

@dataclass
class AggTrades:
    """
    Aggregate version of Trades. Contains trades, weights, in_trade_price, priceFluctuation in dollars
    """
    trades: pd.DataFrame = field(default_factory=pd.DataFrame)
    weights: pd.DataFrame = field(default_factory=pd.DataFrame)
    price_fluctuation_dollar: pd.DataFrame = field(default_factory=pd.DataFrame)
    in_trade_price_fluc: pd.DataFrame = field(default_factory=pd.DataFrame)

@dataclass
class SingleAssetResult:
    """
    Holds the processed results for a single asset.
    """
    name: str = ""
    buy_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    sell_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    short_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    cover_price: pd.DataFrame = field(default_factory=pd.DataFrame)
    price_fluctuation_dollar: pd.DataFrame = field(default_factory=pd.DataFrame)
    close: pd.DataFrame = field(default_factory=pd.DataFrame)
    trades: pd.DataFrame = field(default_factory=pd.DataFrame)
    custom_stop: pd.DataFrame = field(default_factory=pd.DataFrame)
    stop_length: pd.DataFrame = field(default_factory=pd.DataFrame)
    entry_rank: pd.DataFrame = field(default_factory=pd.DataFrame)

@dataclass
class Repeater:
    """
    Common class to avoid repetition
    """
    data: pd.DataFrame = field(default_factory=pd.DataFrame)
    name: str = ""
    all_cond: pd.DataFrame = field(default_factory=pd.DataFrame)
    stops: list = field(default_factory=list)

@dataclass
class Cond:
    """
    Conditions set by a strategy for one asset.

    rank decides which entries get cash first when several assets enter on one bar: the highest
    goes first, missing values go last, ties go by asset name. It applies to longs and shorts
    together, so a rule for shorts may need the opposite sign.
    """
    buy: pd.DataFrame = field(default_factory=pd.DataFrame)
    sell: pd.DataFrame = field(default_factory=pd.DataFrame)
    short: pd.DataFrame = field(default_factory=pd.DataFrame)
    cover: pd.DataFrame = field(default_factory=pd.DataFrame)
    all_: pd.DataFrame = field(default_factory=pd.DataFrame)
    stops: list = field(default_factory=list)
    rank: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))

    def apply_stop(self, buy_or_short, current_asset, stop_length, trail=False):
        """
        Exits a position when price moves against it by stop_length.

        The stop is set at the close of the entry signal bar, minus stop_length for longs and
        plus stop_length for shorts. It is hit when a later Low (High for shorts) goes past it.
        The exit then fills like any other sell or cover, using Settings.sell_on/cover_on and
        the matching delay, not at the stop level. Can be called more than once.

        Inputs:
            - buy_or_short: C.BUY or C.SHORT
            - stop_length: distance in price, a number or a Series with a value per bar
            - trail: if True, the stop follows each close in favor of the position and never
              moves back. If False, it stays where it was set
        """
        if not isinstance(trail, (bool, np.bool_)):
            raise TypeError(f"trail must be True or False, got {trail!r}")

        if buy_or_short == C.BUY:
            level = current_asset[C.CLOSE] - stop_length
            # the stop can be the only exit
            if self.sell.empty:
                self.sell = pd.Series(False, index=current_asset.index)
        elif buy_or_short == C.SHORT:
            level = current_asset[C.CLOSE] + stop_length
            if self.cover.empty:
                self.cover = pd.Series(False, index=current_asset.index)
        else:
            raise ValueError(f"buy_or_short must be {C.BUY!r} or {C.SHORT!r}, got {buy_or_short!r}")

        self.stops.append((buy_or_short, level, trail))

    def _combine(self):
        conds = [self.buy, self.sell, self.short, self.cover]
        for df in conds:
            if not df.empty:
                self.all_[df.name] = df

        # conditions the strategy didn't set never happen
        for df in conds:
            if df.name not in self.all_.columns:
                self.all_[df.name] = False
