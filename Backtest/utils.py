import pandas as pd
import numpy as np

def _commission(shares, price, settings):
    """Commission for one order per element of shares, long or short. No shares, no commission."""
    shares = np.abs(shares)
    fee = shares * settings.commission_per_share + shares * price * settings.commission_pct
    return np.where(shares > 0, np.maximum(fee, settings.commission_min), 0.0)

def _fill_price(price, side, settings):
    """
    What an order fills at after slippage and half the spread. side is 1 for buys and covers,
    which pay more, and -1 for sells and shorts, which get less.
    """
    cost = (settings.slippage + settings.spread / 2
            + price * (settings.slippage_pct + settings.spread_pct / 2))
    return price + side * cost

def _roll_prev_value(df, current_bar, prev_bar):
    # might wanna return, just to be sure?
    df.loc[current_bar] = df.iloc[prev_bar]
    
def _roll_prev_value_np(df, current_bar, prev_bar):
    # might wanna return, just to be sure?
    df[current_bar] = df[prev_bar]

def _remove_dups(data):
    data = data.ffill()
    data = data.where(data != data.shift(1))
    return data

def _find_signals(df):
    """Keeps only the bars where the condition changes. It counts as False before the first bar."""
    return df.where(df != df.shift(1, fill_value=False))

def _find_affected_assets(df, current_bar):
    return df.loc[current_bar].notna().values

def _aggregate(agg_df, df, ax=1):
    return pd.concat([agg_df, df], axis=ax)  

def _prep_and_agg_custom_stops(agg_df, df, name, ax=1):
    df.name = name
    # replace pos and neg inf that might result if C==L, in which case we dont want to allocate anything
    df.replace(np.inf, 0, inplace=True)
    df.replace(-np.inf, 0, inplace=True)
    
    df2 = _aggregate(agg_df, df, ax)
    return df2

def _find_df(df, name):
    for i in range(len(df)):
        if name == df[i][0]:
            return df[i][1]
