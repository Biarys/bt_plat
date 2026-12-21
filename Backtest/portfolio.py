import numpy as np
import pandas as pd
import logging
from Backtest import constants as C
from Backtest.settings import Settings
from Backtest.utils import _commission, _find_affected_assets, _roll_prev_value_np

logger = logging.getLogger(__name__)

class Portfolio:
    """
    Simulates the portfolio bar by bar.

    - value:         cash plus open positions at the bar's close
    - avail_amount:  cash not tied up in positions. An entry, long or short, sets aside its
                     entry value; the exit returns that value plus the trade's profit.
                     Short sale proceeds are never counted as available.
    - fees:          commission paid on each bar, already taken out of avail_amount
    - weights:       shares held at the bar's close (time x assets), negative for shorts
    - entry_shares:  shares opened on each bar, negative for shorts. A position can be stopped
                     out on the bar it was opened on, and then never shows up in weights
    """
    def __init__(self, close, idx, keys):
        self.weights = np.zeros((len(idx), len(keys)))
        self.entry_shares = np.zeros_like(self.weights)
        self.value = np.array([0]*len(idx), dtype=float)
        self.value[0] = Settings.start_amount
        self.avail_amount = np.array([0]*len(idx), dtype=float)
        self.avail_amount[0] = Settings.start_amount
        self.profit = pd.DataFrame()
        self.invested = pd.DataFrame()
        self.fees = np.zeros(len(idx))
        self.cap_used = pd.DataFrame()
        self.equity_curve = pd.DataFrame()
        self.start_amount = Settings.start_amount
        # bars an asset has no data for are valued at its last known close
        self.close = close.ffill().fillna(0)
        self.entry_price = np.zeros(len(keys))
        self.idx = idx
        self.keys = keys

    def run_portfolio(self, agg_trans_prices, agg_custom_stop, entry_rank):
        try:
            close = self.close.values
            for current_bar_int, current_bar in enumerate(self.idx):
                # self.log.info(f"Processing {current_bar} - {current_bar_int+1}/{len(self.idx)}")
                if current_bar_int > 0:
                    prev_bar = current_bar_int - 1
                    # value is still the previous close here, new positions are sized from it
                    for rolled in (self.avail_amount, self.value, self.weights):
                        _roll_prev_value_np(rolled, current_bar_int, prev_bar)

                self._execute_trades(current_bar, current_bar_int, agg_trans_prices, agg_custom_stop, entry_rank)

                self.value[current_bar_int] = (
                    self.avail_amount[current_bar_int]
                    + self._position_value(self.weights[current_bar_int], close[current_bar_int], self.entry_price)
                )

            self._generate_equity_curve()
        except Exception as e:
            logger.exception(f"Error in run_portfolio: {e}")
            raise

    def _execute_trades(self, current_bar, current_bar_int, agg_trans_prices, agg_custom_stop, entry_rank):
        try:
            logger.debug(f"Executing trades for {current_bar}")
            # exits go first: on a reversal the old position has to be closed before the new one opens
            self._close_positions(current_bar, current_bar_int, agg_trans_prices, late=False)

            if (current_bar in entry_rank.index):
                self._open_positions(current_bar, current_bar_int, agg_trans_prices, agg_custom_stop, entry_rank)

            # stops hit during the bar, after entries at its open
            self._close_positions(current_bar, current_bar_int, agg_trans_prices, late=True)
        except Exception as e:
            logger.exception(f"Error in _execute_trades for {current_bar}: {e}")
            raise

    @staticmethod
    def _position_value(shares, price, entry_price):
        """
        What positions are worth at price. A long is worth shares * price. A short is worth
        the entry value set aside for it plus its profit (shares are negative).
        """
        return np.where(shares < 0, shares * (price - 2 * entry_price), shares * price).sum()

    def _open_positions(self, current_bar, current_bar_int, agg_trans_prices, agg_custom_stop, entry_rank):
        """
        Opens this bar's longs and shorts, highest rank first. An entry that costs more than the
        amount left, commission included, is sized again from the equity left after today's exits
        so that the commission fits too, and skipped if it still doesn't fit. A later one can still open if it fits.
        """
        # entries are sized from the previous close's equity. Today's exits may have left less
        prev_close = self.close.values[max(current_bar_int - 1, 0)]
        after_exits = self.avail_amount[current_bar_int] + self._position_value(
            self.weights[current_bar_int], prev_close, self.entry_price)
        to_invest = self.value[current_bar_int]
        reduced = min(to_invest, after_exits)
        # nothing left to invest. Sizing from negative equity would also flip the direction
        if reduced <= 0:
            return

        ranks = entry_rank.loc[current_bar].values
        entries = []
        # side is 1 for long, -1 for short
        for side, trans_prices in ((1, agg_trans_prices.buy_price), (-1, agg_trans_prices.short_price)):
            if current_bar not in trans_prices.index:
                continue
            shares, affected_assets = self._position_sizer(to_invest, trans_prices, current_bar, agg_custom_stop)
            price = trans_prices.loc[current_bar, affected_assets].values
            fallback, _ = self._position_sizer(
                reduced, trans_prices, current_bar, agg_custom_stop, include_fees=True)
            # a fixed share size is one number for all assets
            shares, fallback = np.broadcast_to(shares, price.shape), np.broadcast_to(fallback, price.shape)
            entries += zip(np.flatnonzero(affected_assets), [side] * len(price), shares, fallback, price)

        # missing ranks go last, ties go by asset name
        entries.sort(key=lambda e: (np.isnan(ranks[e[0]]), -np.nan_to_num(ranks[e[0]]), self.keys[e[0]]))

        avail_amount = self.avail_amount[current_bar_int] - self._open_short_losses(current_bar_int)
        for asset, side, shares, fallback, price in entries:
            # a 100% entry has no room for commission, or for what its own reversal lost today
            if shares * price + _commission(shares, price) > avail_amount:
                shares = fallback
            fee = _commission(shares, price)
            cost = shares * price + fee
            if cost > avail_amount:
                continue
            self.weights[current_bar_int][asset] = side * shares
            self.entry_shares[current_bar_int][asset] = side * shares
            self.entry_price[asset] = price
            avail_amount -= cost
            self.avail_amount[current_bar_int] -= cost
            self.fees[current_bar_int] += fee

    def _open_short_losses(self, current_bar_int):
        """
        Losses on open shorts at the previous close, which is also what entries are sized from.
        Buying the shares back costs that much more than was set aside, so it can't be spent.
        Longs are paid in full at entry, so their losses never need more cash.
        """
        if current_bar_int == 0:
            return 0
        shares = self.weights[current_bar_int]
        profit = shares * (self.close.values[current_bar_int - 1] - self.entry_price)
        return -profit[(shares < 0) & (profit < 0)].sum()

    def _close_positions(self, current_bar, current_bar_int, agg_trans_prices, late):
        """Closes this bar's exits: the late ones, or all others."""
        late_exit = agg_trans_prices.late_exit
        has_late = current_bar in late_exit.index
        if late and not has_late:
            return

        for direction, trans_prices in ((C.LONG, agg_trans_prices.sell_price), (C.SHORT, agg_trans_prices.cover_price)):
            if current_bar not in trans_prices.index:
                continue
            affected_assets = _find_affected_assets(trans_prices, current_bar)
            if has_late:
                is_late = late_exit.loc[current_bar].values == direction
                affected_assets = affected_assets & (is_late == late)
            price = trans_prices.loc[current_bar, affected_assets].values

            shares = self.weights[current_bar_int][affected_assets]
            fee = _commission(shares, price).sum()
            self.avail_amount[current_bar_int] += self._position_value(
                shares, price, self.entry_price[affected_assets]) - fee
            self.fees[current_bar_int] += fee
            self.weights[current_bar_int][affected_assets] = 0

    def _position_sizer(self, port_value, trans_prices, current_bar, agg_custom_stop, include_fees=False):
        """
        Returns shares per affected asset and the mask of affected assets. With include_fees the
        amount to invest has to cover the entry commission too. A fixed share size never changes.
        """
        affected_assets = _find_affected_assets(trans_prices, current_bar)
        if Settings.position_size_type == "share":
            return Settings.position_size_value, affected_assets

        # $ amount
        if Settings.position_size_type == "pct":
            to_invest = port_value * Settings.pct_invest
        elif Settings.position_size_type == "amount":
            to_invest = Settings.position_size_value
        elif Settings.position_size_type == "custom":
            to_invest = agg_custom_stop.loc[current_bar, affected_assets] * port_value

        price = trans_prices.loc[current_bar, affected_assets]
        shares = to_invest / price
        if include_fees:
            # the commission is the larger of two amounts, so there has to be room for both
            with_minimum = (to_invest - Settings.commission_min) / price
            with_rate = to_invest / (price * (1 + Settings.commission_pct) + Settings.commission_per_share)
            shares = np.minimum(with_minimum, with_rate).clip(lower=0)

        rounded = shares.mul(10**Settings.round_to_decimals).apply(np.floor).div(
            10**Settings.round_to_decimals)
        return rounded, affected_assets

    def _generate_equity_curve(self):
        logger.info("Generating equity curve")
        self.equity_curve = pd.Series(self.value, index=self.close.index, name="Equity")
