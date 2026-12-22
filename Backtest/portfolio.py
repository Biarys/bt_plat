import numpy as np
import pandas as pd
import logging
from Backtest import constants as C
from Backtest.utils import _commission, _roll_prev_value_np

logger = logging.getLogger(__name__)

class Portfolio:
    """
    Simulates the portfolio bar by bar.

    - value:         cash plus open positions at the bar's close
    - avail_amount:  cash not tied up in positions. An entry, long or short, sets aside
                     settings.margin of its entry value, all of it by default; the exit returns
                     that amount plus the trade's profit. The rest of a long is borrowed.
                     Short sale proceeds are never counted as available.
    - fees:          commission paid on each bar, already taken out of avail_amount
    - weights:       shares held at the bar's close (time x assets), negative for shorts
    - entry_shares:  shares opened on each bar, negative for shorts. A position can be stopped
                     out on the bar it was opened on, and then never shows up in weights
    """
    def __init__(self, close, idx, keys, settings):
        self.settings = settings
        self.weights = np.zeros((len(idx), len(keys)))
        self.entry_shares = np.zeros_like(self.weights)
        self.value = np.array([0]*len(idx), dtype=float)
        self.value[0] = self.settings.start_amount
        self.avail_amount = np.array([0]*len(idx), dtype=float)
        self.avail_amount[0] = self.settings.start_amount
        self.fees = np.zeros(len(idx))
        self.equity_curve = pd.DataFrame()
        self.start_amount = self.settings.start_amount
        # bars an asset has no data for are valued at its last known close
        self.close = close.ffill().fillna(0)
        self.entry_price = np.zeros(len(keys))
        self.idx = idx
        self.keys = keys

    def run_portfolio(self, agg_trans_prices, agg_custom_stop, entry_rank):
        self._prepare_arrays(agg_trans_prices, agg_custom_stop, entry_rank)
        close = self._close
        for current_bar_int in range(len(self.idx)):
            if current_bar_int > 0:
                prev_bar = current_bar_int - 1
                # value is still the previous close here, new positions are sized from it
                for rolled in (self.avail_amount, self.value, self.weights):
                    _roll_prev_value_np(rolled, current_bar_int, prev_bar)

            self._execute_trades(current_bar_int)

            self.value[current_bar_int] = (
                self.avail_amount[current_bar_int]
                + self._position_value(self.weights[current_bar_int], close[current_bar_int], self.entry_price)
            )

        self._generate_equity_curve()

    def _prepare_arrays(self, agg_trans_prices, agg_custom_stop, entry_rank):
        """
        Turns the frames into arrays of bars x assets, in the order of self.idx and self.keys.
        A missing value means nothing happens to that asset on that bar.
        """
        dates = pd.DatetimeIndex(self.idx)

        def dense(frame, dtype=float):
            return frame.reindex(index=dates, columns=self.keys).to_numpy(dtype=dtype)

        self._close = self.close.to_numpy(dtype=float)
        self._buy, self._sell = dense(agg_trans_prices.buy_price), dense(agg_trans_prices.sell_price)
        self._short, self._cover = dense(agg_trans_prices.short_price), dense(agg_trans_prices.cover_price)
        late = dense(agg_trans_prices.late_exit, dtype=object)
        self._late = {C.LONG: late == C.LONG, C.SHORT: late == C.SHORT}
        self._rank = dense(entry_rank)
        self._custom = dense(agg_custom_stop) if self.settings.position_size_type == "custom" else None
        self._has_entry = ~(np.isnan(self._buy) & np.isnan(self._short)).all(axis=1)

    def _execute_trades(self, current_bar_int):
        try:
            # exits go first: on a reversal the old position has to be closed before the new one opens
            self._close_positions(current_bar_int, late=False)

            if self._has_entry[current_bar_int]:
                self._open_positions(current_bar_int)

            # exits later in the bar, after entries at its open
            self._close_positions(current_bar_int, late=True)
        except Exception as e:
            e.add_note(f"on bar {self.idx[current_bar_int]}")
            raise

    def _position_value(self, shares, price, entry_price):
        """
        What positions are worth at price: the amount set aside at entry plus the profit
        (shares are negative for shorts). With margin 1 a long is worth shares * price.
        """
        # margin * |shares| * entry_price + shares * (price - entry_price), written so that margin 1
        # gives exactly shares * price for longs
        margin = self.settings.margin
        return np.where(shares < 0, shares * (price - (1 + margin) * entry_price),
                        shares * price - (1 - margin) * shares * entry_price).sum()

    def _open_positions(self, current_bar_int):
        """
        Opens this bar's longs and shorts, highest rank first. An entry that costs more than the
        amount left, commission included, is sized again from the equity left after today's exits
        so that the commission fits too, and skipped if it still doesn't fit. A later one can still open if it fits.
        """
        # entries are sized from the previous close's equity. Today's exits may have left less
        prev_close = self._close[max(current_bar_int - 1, 0)]
        after_exits = self.avail_amount[current_bar_int] + self._position_value(
            self.weights[current_bar_int], prev_close, self.entry_price)
        to_invest = self.value[current_bar_int]
        reduced = min(to_invest, after_exits)
        # nothing left to invest. Sizing from negative equity would also flip the direction
        if reduced <= 0:
            return

        ranks = self._rank[current_bar_int]
        entries = []
        # side is 1 for long, -1 for short
        for side, prices in ((1, self._buy), (-1, self._short)):
            price_row = prices[current_bar_int]
            affected_assets = ~np.isnan(price_row)
            if not affected_assets.any():
                continue
            price = price_row[affected_assets]
            shares = self._position_sizer(to_invest, price, current_bar_int, affected_assets)
            fallback = self._position_sizer(reduced, price, current_bar_int, affected_assets, include_fees=True)
            # a fixed share size is one number for all assets
            shares, fallback = np.broadcast_to(shares, price.shape), np.broadcast_to(fallback, price.shape)
            entries += zip(np.flatnonzero(affected_assets), [side] * len(price), shares, fallback, price)

        # missing ranks go last, ties go by asset name
        entries.sort(key=lambda e: (np.isnan(ranks[e[0]]), -np.nan_to_num(ranks[e[0]]), self.keys[e[0]]))

        margin = self.settings.margin
        avail_amount = self.avail_amount[current_bar_int] - self._open_losses(current_bar_int)
        for asset, side, shares, fallback, price in entries:
            # a 100% entry has no room for commission, or for what its own reversal lost today
            if margin * shares * price + _commission(shares, price, self.settings) > avail_amount:
                shares = fallback
            fee = _commission(shares, price, self.settings)
            cost = margin * shares * price + fee
            if cost > avail_amount:
                continue
            self.weights[current_bar_int][asset] = side * shares
            self.entry_shares[current_bar_int][asset] = side * shares
            self.entry_price[asset] = price
            avail_amount -= cost
            self.avail_amount[current_bar_int] -= cost
            self.fees[current_bar_int] += fee

    def _open_losses(self, current_bar_int):
        """
        Losses at the previous close, which is also what entries are sized from, on positions
        held with borrowed shares or money: shorts, and longs when margin is below 1. Closing them
        gives back that much less than was set aside, so it can't be spent. Longs paid in full
        can't lose more than they cost, so their losses never need more cash.
        """
        if current_bar_int == 0:
            return 0
        shares = self.weights[current_bar_int]
        profit = shares * (self._close[current_bar_int - 1] - self.entry_price)
        borrowed = shares < 0 if self.settings.margin == 1 else shares != 0
        return -profit[borrowed & (profit < 0)].sum()

    def _close_positions(self, current_bar_int, late):
        """Closes this bar's exits: the late ones, or all others."""
        for direction, prices in ((C.LONG, self._sell), (C.SHORT, self._cover)):
            price_row = prices[current_bar_int]
            affected_assets = ~np.isnan(price_row) & (self._late[direction][current_bar_int] == late)
            if not affected_assets.any():
                continue
            price = price_row[affected_assets]

            shares = self.weights[current_bar_int][affected_assets]
            fee = _commission(shares, price, self.settings).sum()
            self.avail_amount[current_bar_int] += self._position_value(
                shares, price, self.entry_price[affected_assets]) - fee
            self.fees[current_bar_int] += fee
            self.weights[current_bar_int][affected_assets] = 0

    def _position_sizer(self, port_value, price, current_bar_int, affected_assets, include_fees=False):
        """
        Returns shares for each entry price. With include_fees the cash set aside for the amount to
        invest has to cover the entry commission too. A fixed share size never changes.
        """
        if self.settings.position_size_type == "share":
            return self.settings.position_size_value

        # $ amount
        if self.settings.position_size_type == "pct":
            to_invest = port_value * self.settings.pct_invest
        elif self.settings.position_size_type == "amount":
            to_invest = self.settings.position_size_value
        elif self.settings.position_size_type == "custom":
            to_invest = self._custom[current_bar_int][affected_assets] * port_value

        shares = to_invest / price
        if include_fees:
            # the commission is the larger of two amounts, so there has to be room for both.
            # It is paid in full, while only margin of the shares' value is
            margin = self.settings.margin
            with_minimum = (to_invest - self.settings.commission_min / margin) / price
            with_rate = to_invest / (price * (1 + self.settings.commission_pct / margin)
                                     + self.settings.commission_per_share / margin)
            shares = np.maximum(np.minimum(with_minimum, with_rate), 0)

        scale = 10**self.settings.round_to_decimals
        return np.floor(shares * scale) / scale

    def _generate_equity_curve(self):
        logger.info("Generating equity curve")
        self.equity_curve = pd.Series(self.value, index=self.close.index, name="Equity")
