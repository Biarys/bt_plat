import pandas as pd
import numpy as np
from dataclasses import dataclass, field
from Backtest import constants as C
from Backtest.settings import Settings
from Backtest.utils import _fill_price, _find_signals, _remove_dups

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

@dataclass
class BarExit:
    """
    An exit found by walking the bars: closed by a stop or a target, or by a rule on the bar it
    was opened on.
    Holds the bar number, the fill price and whether it is a late exit.
    """
    side: str
    bar: int
    price: float
    # filled during the bar, after entries at its open. The cash can't pay for those entries
    late: bool
    # the position was also opened on this bar
    same_bar: bool
    # closed by a stop or a target, not by a rule
    stop: bool

def _exits_after_entry(settings):
    """For each side, whether a rule exit fills later in the day than an entry on the same bar."""
    return {C.BUY: settings.buy_on == C.OPEN and settings.sell_on != C.OPEN,
            C.SHORT: settings.short_on == C.OPEN and settings.cover_on != C.OPEN}

def _walk_bars(rep, buy, sell, short, cover):
    """
    Finds the exits caused by stops and the trades that open and close on one bar, and adds them
    to the signals.

    Where a stop sits depends on when the position was opened, and the next position depends on
    when the stop closed this one, so the bars are walked in order. Targets work the same way.

    A stop works like an order waiting at the broker: it fills on the bar that reaches it, at the
    stop price, or at the open if the bar opens past it. A target fills the same way when price
    reaches it in favor of the position. If a bar reaches both and doesn't open past either, the
    stop is taken to come first. Settings.sell_on/cover_on and the exit delays don't apply.

    An entry and a rule exit of the same side on one bar are a trade if the entry fills first and
    the side isn't open yet. Otherwise the exit cancels the entry.

    Inputs:
        - rep: Repeater holding asset data and stops
        - buy, sell, short, cover: boolean Series, already delayed
    Output:
        Returns the four Series including these exits, and a list of BarExit. A trade that opens
        and closes on one bar is only in the list, because a bar holds one signal per side
    """
    open_, low, high = (rep.data[col].to_numpy() for col in (C.OPEN, C.LOW, C.HIGH))
    entries = {C.BUY: buy.to_numpy(copy=True), C.SHORT: short.to_numpy(copy=True)}
    exits = {C.BUY: sell.to_numpy(copy=True), C.SHORT: cover.to_numpy(copy=True)}
    entry_delay = {C.BUY: rep.settings.buy_delay, C.SHORT: rep.settings.short_delay}
    entry_on = {C.BUY: rep.settings.buy_on, C.SHORT: rep.settings.short_on}
    exit_on = {C.BUY: rep.settings.sell_on, C.SHORT: rep.settings.cover_on}
    opposite = {C.BUY: C.SHORT, C.SHORT: C.BUY}
    exit_price = {side: rep.data[column].to_numpy() for side, column in exit_on.items()}
    exits_after_entry = _exits_after_entry(rep.settings)
    enters_at_open = C.OPEN in entry_on.values()
    stops = {side: [(level.to_numpy(), trail) for s, level, trail in rep.stops if s == side]
             for side in (C.BUY, C.SHORT)}
    targets = {side: [level.to_numpy() for s, level in rep.targets if s == side]
               for side in (C.BUY, C.SHORT)}

    def stop_fill(side, i):
        """
        Fill price if bar i reaches a stop or a target, else None. The closest one is reached
        first. A bar that opens past a target fills there, otherwise a stop goes before a target.
        """
        if side == C.BUY:
            reached = [level for level in goals if high[i] >= level]
            if reached and open_[i] >= min(reached):
                return open_[i]
            hit = [level for level in levels if low[i] <= level]
            if hit:
                return min(open_[i], max(hit))
            return min(reached) if reached else None
        reached = [level for level in goals if low[i] <= level]
        if reached and open_[i] <= max(reached):
            return open_[i]
        hit = [level for level in levels if high[i] >= level]
        if hit:
            return max(open_[i], min(hit))
        return max(reached) if reached else None

    held, levels, goals, bar_exits = None, [], [], []
    for i in range(len(rep.data)):
        enter = [side for side in (C.BUY, C.SHORT) if entries[side][i] and
                 (not exits[side][i] or (exits_after_entry[side] and side != held))]
        if held:
            other = opposite[held]
            leaves = exits[held][i] or other in enter
            # a rule exit at the open comes before anything that happens during the bar
            price = None if leaves and exit_on[held] == C.OPEN else stop_fill(held, i)
            if price is not None:
                late = enters_at_open and price != open_[i] and other not in enter
                bar_exits.append(BarExit(held, i, price, late, same_bar=False, stop=True))
                exits[held][i] = leaves = True
                enter = [side for side in enter if side != held]
            if leaves:
                held = None

        if len(enter) == 2:
            # they contradict each other, also if one of them would close again on this bar
            for side in enter:
                entries[side][i], exits[side][i] = False, True

        if held is None and len(enter) == 1:
            held = enter[0]
            # the stop is set from the bar that gave the signal, not from the fill bar
            levels = [level[i - entry_delay[held]] for level, _ in stops[held]]
            goals = [level[i - entry_delay[held]] for level in targets[held]]
            price = None
            # filled at the open after the signal, so the rest of this bar can already hit the stop
            if entry_on[held] == C.OPEN and entry_delay[held] > 0:
                price = stop_fill(held, i)
            stopped = price is not None
            if price is None and exits[held][i]:
                price = exit_price[held][i]
            if price is not None:
                bar_exits.append(BarExit(held, i, price, late=True, same_bar=True, stop=stopped))
                entries[held][i] = False
                # the entry still closes an open position on the other side
                exits[opposite[held]][i] = True
                held = None

        if held:
            # a trailing stop only moves in favor of the position. fmax/fmin skip missing values
            tighter = np.fmax if held == C.BUY else np.fmin
            levels = [tighter(now, level[i]) if trail else now
                      for now, (level, trail) in zip(levels, stops[held])]

    signals = (entries[C.BUY], exits[C.BUY], entries[C.SHORT], exits[C.SHORT])
    return [pd.Series(signal, index=rep.data.index) for signal in signals], bar_exits

def generate_trade_signals(rep):
    """
    Find trade signals for current asset.

    An asset holds one position at a time: a short entry also closes an open long, and a buy
    also closes an open short. A buy and a short on the same bar contradict each other, so any
    open position is closed and nothing is opened.

    Output:
        - all_merged: DataFrame containing all long and short merged positions
        - bar_exits: list of BarExit
    """
    
    buy_cond = _find_signals(rep.all_cond[C.BUY])
    short_cond = _find_signals(rep.all_cond[C.SHORT])
    sell_cond = _find_signals(rep.all_cond[C.SELL])
    cover_cond = _find_signals(rep.all_cond[C.COVER])

    # delay implementation
    _buy_shift = buy_cond.shift(rep.settings.buy_delay)
    _sell_shift = sell_cond.shift(rep.settings.sell_delay)
    _short_shift = short_cond.shift(rep.settings.short_delay)
    _cover_shift = cover_cond.shift(rep.settings.cover_delay)

    buy, sell = _buy_shift == 1, _sell_shift == 1
    short, cover = _short_shift == 1, _cover_shift == 1
    bar_exits = []
    exits_after_entry = _exits_after_entry(rep.settings)
    same_bar_trades = ((exits_after_entry[C.BUY] and (buy & sell).any())
                       or (exits_after_entry[C.SHORT] and (short & cover).any()))
    if rep.stops or rep.targets or same_bar_trades:
        (buy, sell, short, cover), bar_exits = _walk_bars(rep, buy, sell, short, cover)
    # an entry cancelled by its own exit on the same bar must not close the other side
    buy = buy & ~sell
    short = short & ~cover

    long_df = _merge_signals([sell | short, buy], [C.SELL, C.BUY], rep, C.LONG)
    short_df = _merge_signals([cover | buy, short], [C.COVER, C.SHORT], rep, C.SHORT)

    all_merged = pd.concat([long_df, short_df], axis=1, sort=True)
    all_merged.index.name = "Date"
    return all_merged, bar_exits

def match_trans_prices(rep, all_merged, bar_exits):
    """
    Looks up transaction price for current asset

    Inputs:
        - rep: Repeater holding asset data
        - all_merged: DataFrame containing all long and short trade signals
        - bar_exits: list of BarExit. These fill at their own price

    Output:
        Returns a dictionary with 'buy_price', 'sell_price', 'short_price', 'cover_price', and
        'late_exit': C.LONG or C.SHORT on bars where that position closes after the entries
    """
    buy_index = all_merged[all_merged[C.LONG]==C.BUY].index
    sell_index = all_merged[all_merged[C.LONG]==C.SELL].index
    short_index = all_merged[all_merged[C.SHORT]==C.SHORT].index
    cover_index = all_merged[all_merged[C.SHORT]==C.COVER].index

    buy_price = rep.data[rep.settings.buy_on][buy_index]
    sell_price = rep.data[rep.settings.sell_on][sell_index]
    short_price = rep.data[rep.settings.short_on][short_index]
    cover_price = rep.data[rep.settings.cover_on][cover_index]

    if bar_exits:
        dates = rep.data.index
        def add(prices, new):
            # an empty Series has no dates, and joining it would turn the index into plain objects
            if len(new) == 0:
                return prices
            new = pd.Series(new, dtype=float)
            return pd.concat([prices.drop(new.index, errors="ignore"), new]).sort_index().rename_axis(dates.name)

        def fills(side):
            return {dates[s.bar]: s.price for s in bar_exits if s.side == side}

        def same_bar_entries(side, column):
            bars = [s.bar for s in bar_exits if s.side == side and s.same_bar]
            return rep.data[column].iloc[bars]

        sell_price = add(sell_price, fills(C.BUY))
        cover_price = add(cover_price, fills(C.SHORT))
        buy_price = add(buy_price, same_bar_entries(C.BUY, rep.settings.buy_on))
        short_price = add(short_price, same_bar_entries(C.SHORT, rep.settings.short_on))

    late_exit = {rep.data.index[s.bar]: C.LONG if s.side == C.BUY else C.SHORT
                 for s in bar_exits if s.late}
    # rule exits after the open can't pay for entries at the open either. In a reversal the old
    # position still has to close first, because an asset holds one position at a time
    if C.OPEN in (rep.settings.buy_on, rep.settings.short_on):
        for side, direction, exit_on, exits, reversals in (
            (C.BUY, C.LONG, rep.settings.sell_on, sell_price, short_price),
            (C.SHORT, C.SHORT, rep.settings.cover_on, cover_price, buy_price),
        ):
            if exit_on != C.OPEN:
                # exits found by walking the bars already know whether they are late
                known = rep.data.index[[s.bar for s in bar_exits if s.side == side]]
                dates = exits.index.difference(reversals.index).difference(known)
                late_exit.update(dict.fromkeys(dates, direction))
    late_exit = pd.Series(late_exit, dtype=object, name=rep.name)

    buy_price, cover_price = _fill_price(buy_price, 1, rep.settings), _fill_price(cover_price, 1, rep.settings)
    sell_price, short_price = _fill_price(sell_price, -1, rep.settings), _fill_price(short_price, -1, rep.settings)

    buy_price.name = rep.name
    sell_price.name = rep.name
    short_price.name = rep.name
    cover_price.name = rep.name
    
    return {
        "buy_price": buy_price,
        "sell_price": sell_price,
        "short_price": short_price,
        "cover_price": cover_price,
        "late_exit": late_exit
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
    late_exit: pd.DataFrame = field(default_factory=pd.DataFrame)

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
        rank.shift(rep.settings.buy_delay)[trans_prices_dict["buy_price"].index],
        rank.shift(rep.settings.short_delay)[trans_prices_dict["short_price"].index],
    ])
    return ranks.sort_index().rename(rep.name)

def _find_excursions(rep, trades, bar_exits):
    """
    Finds how far price moved in favor of each trade and against it while it was open.

    The entry bar counts only if the entry filled at its open, and the exit bar only if the exit
    filled at its close. For other fills it isn't known which prices of the bar came before them,
    so an exit bar adds just its open and the fill price.

    Inputs:
        - trades: DataFrame with trade entries and exits. The exit date is missing if still open
        - bar_exits: list of BarExit
    Output:
        Returns two arrays, $ per share: the best profit (never below 0) and the worst (never above 0)
    """
    open_, high, low = (rep.data[column].to_numpy() for column in (C.OPEN, C.HIGH, C.LOW))
    dates = rep.data.index
    first = dates.searchsorted(trades[C.DATE_ENTRY])
    still_open = trades[C.DATE_EXIT].isna().to_numpy()
    last = np.where(still_open, len(dates) - 1, dates.searchsorted(trades[C.DATE_EXIT]))
    entry_on = {C.LONG: rep.settings.buy_on, C.SHORT: rep.settings.short_on}
    exit_on = {C.LONG: rep.settings.sell_on, C.SHORT: rep.settings.cover_on}
    stopped = {(C.LONG if s.side == C.BUY else C.SHORT, s.bar) for s in bar_exits if s.stop}

    best, worst = np.zeros(len(trades)), np.zeros(len(trades))
    columns = zip(trades[C.DIRECTION], trades[C.ENTRY_PRICE], trades[C.EXIT_PRICE], first, last, still_open)
    for i, (direction, entry, exit_, start, end, is_open) in enumerate(columns):
        enters_at_open = entry_on[direction] == C.OPEN
        whole_exit_bar = is_open or (exit_on[direction] == C.CLOSE and (direction, end) not in stopped)
        bars = slice(start if enters_at_open else start + 1, end + 1 if whole_exit_bar else end)
        prices = [entry, exit_]
        if end > start and not whole_exit_bar:
            prices.append(open_[end])
        # fmax and fmin skip missing values
        highest = np.fmax.reduce(high[bars], initial=np.fmax.reduce(prices))
        lowest = np.fmin.reduce(low[bars], initial=np.fmin.reduce(prices))
        if direction == C.LONG:
            best[i], worst[i] = highest - entry, lowest - entry
        else:
            best[i], worst[i] = entry - lowest, entry - highest
    return best, worst

def generate_trades(rep, all_merged, trans_prices_dict, bar_exits):
    """
    Generates DataFrame with trade entries, exits, and transaction prices

    Inputs:
        - rep: Repeater holding asset data
        - all_merged: raw trade signals from generate_trade_signals
        - trans_prices: dictionary of transaction prices
        - bar_exits: list of BarExit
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

    long = long.join(sell, how="outer", suffixes=("_entry", "_exit"))
    short = short.join(cover, how="outer", suffixes=("_entry", "_exit"))

    trades = pd.concat([long, short])

    # hardcoded Close cuz if still in trade, needs latest quote
    trades[rep.name + "_exit"] = trades[rep.name + "_exit"].fillna(rep.data.iloc[-1][C.CLOSE])

    trades[C.SYMBOL] = rep.name

    trades = trades.rename(columns={
        rep.name + "_entry": C.ENTRY_PRICE,
        rep.name + "_exit": C.EXIT_PRICE,
    })

    trades[C.MFE], trades[C.MAE] = _find_excursions(rep, trades, bar_exits)

    still_open = trades[C.DATE_EXIT].isna()
    trades[C.DATE_EXIT] = trades[C.DATE_EXIT].astype(str).mask(still_open, "Open")

    # ? use in_trade_price - in_trade_price.shift(1) ?
    price_fluctuation_dollar = rep.data[C.CLOSE] - rep.data[C.CLOSE].shift()
    price_fluctuation_dollar.name = rep.name
    
    return {
        "trades": trades,
        "price_fluctuation_dollar": price_fluctuation_dollar
    }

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
    late_exit: pd.DataFrame = field(default_factory=pd.DataFrame)
    price_fluctuation_dollar: pd.DataFrame = field(default_factory=pd.DataFrame)
    close: pd.DataFrame = field(default_factory=pd.DataFrame)
    trades: pd.DataFrame = field(default_factory=pd.DataFrame)
    custom_stop: pd.DataFrame = field(default_factory=pd.DataFrame)
    entry_rank: pd.DataFrame = field(default_factory=pd.DataFrame)
    # what cond.plot was given. Only kept for the chart, a backtest leaves it empty
    plots: list = field(default_factory=list)

@dataclass
class Repeater:
    """
    Common class to avoid repetition
    """
    data: pd.DataFrame = field(default_factory=pd.DataFrame)
    name: str = ""
    all_cond: pd.DataFrame = field(default_factory=pd.DataFrame)
    stops: list = field(default_factory=list)
    targets: list = field(default_factory=list)
    settings: Settings = field(default_factory=Settings)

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
    targets: list = field(default_factory=list)
    rank: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    plots: list = field(default_factory=list)

    def plot(self, name, series, pane="price", color=None):
        """
        Draws a line on the chart page, such as an indicator. It doesn't change the backtest.

        Inputs:
            - name: label of the line, used once per strategy
            - series: Series of numbers or booleans with the asset's dates. Missing values are gaps
            - pane: "price" draws over the candles. Any other name is a pane of its own below
              them, shared by the lines that give the same name
            - color: a CSS color such as "orange" or "#2962ff". None picks one
        """
        if not isinstance(name, str) or not name:
            raise TypeError(f"cond.plot needs a name, got {name!r}.")
        if any(plot["name"] == name for plot in self.plots):
            raise ValueError(f"cond.plot already has a line named {name!r}.")
        if not isinstance(pane, str) or not pane:
            raise TypeError(f"the pane of cond.plot({name!r}) must be a name, got {pane!r}.")
        if color is not None and not isinstance(color, str):
            raise TypeError(f"the color of cond.plot({name!r}) must be text, got {color!r}.")
        if not isinstance(series, pd.Series):
            hint = " Call the indicator: sma(), not sma." if callable(series) else ""
            raise TypeError(f"cond.plot({name!r}) takes a Series, got {type(series).__name__}.{hint}")
        if not (pd.api.types.is_numeric_dtype(series) or pd.api.types.is_bool_dtype(series)):
            raise TypeError(f"cond.plot({name!r}) takes numbers, got dtype {series.dtype}.")
        self.plots.append({"name": name, "series": series, "pane": pane, "color": color})

    def apply_stop(self, buy_or_short, current_asset, stop_length, trail=False):
        """
        Exits a position when price moves against it by stop_length.

        The stop is set at the close of the entry signal bar, minus stop_length for longs and
        plus stop_length for shorts. It is hit when a later Low (High for shorts) reaches it.
        The exit fills on that bar at the stop price, or at the open if the bar opens past it.
        Settings.sell_on/cover_on and the exit delays don't apply. Can be called more than once.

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

    def apply_target(self, buy_or_short, current_asset, target_length):
        """
        Exits a position when price moves in its favor by target_length.

        The target is set at the close of the entry signal bar, plus target_length for longs and
        minus target_length for shorts, and stays there. It is hit when a later High (Low for
        shorts) reaches it, also on the entry bar if the entry fills at the open. The exit fills
        on that bar at the target, or at the open if the bar opens past it. If the bar also
        reaches a stop and opens past neither, the stop fills. Settings.sell_on/cover_on and the
        exit delays don't apply. Can be called more than once.

        Inputs:
            - buy_or_short: C.BUY or C.SHORT
            - target_length: distance in price, a number or a Series with a value per bar
        """
        if buy_or_short == C.BUY:
            level = current_asset[C.CLOSE] + target_length
            # the target can be the only exit
            if self.sell.empty:
                self.sell = pd.Series(False, index=current_asset.index)
        elif buy_or_short == C.SHORT:
            level = current_asset[C.CLOSE] - target_length
            if self.cover.empty:
                self.cover = pd.Series(False, index=current_asset.index)
        else:
            raise ValueError(f"buy_or_short must be {C.BUY!r} or {C.SHORT!r}, got {buy_or_short!r}")

        self.targets.append((buy_or_short, level))

    def _check(self, index):
        """
        Each condition the strategy set must be a boolean Series on the asset's dates. Anything
        else, such as a DataFrame, would be misread without an error.
        """
        for side in ("buy", "sell", "short", "cover"):
            value = getattr(self, side)
            # not set
            if isinstance(value, pd.DataFrame) and value.empty:
                continue
            if not isinstance(value, pd.Series):
                raise TypeError(f"cond.{side} must be a boolean Series, got {type(value).__name__}.")
            if not pd.api.types.is_bool_dtype(value):
                raise TypeError(f"cond.{side} must be a boolean Series, got dtype {value.dtype}.")
            if not value.index.equals(index):
                raise ValueError(f"cond.{side} must have the same dates as the asset's data.")
        for plot in self.plots:
            if not plot["series"].index.equals(index):
                raise ValueError(f"cond.plot({plot['name']!r}) must have the same dates as the asset's data.")

    def _combine(self):
        conds = [self.buy, self.sell, self.short, self.cover]
        for df in conds:
            if not df.empty:
                self.all_[df.name] = df

        # conditions the strategy didn't set never happen
        for df in conds:
            if df.name not in self.all_.columns:
                self.all_[df.name] = False
