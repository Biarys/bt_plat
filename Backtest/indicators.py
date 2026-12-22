import abc
import numpy as np
import pandas as pd

#############################################
# Indicators
#############################################


class Indicator(metaclass=abc.ABCMeta):
    """
    Abstract class for an indicator. 
    Requires cols (of data) to be used for calculations
    """

    def __init__(self, cols):
        pass

    @abc.abstractmethod
    def __call__(self):
        pass


class SMA(Indicator):
    """Simple moving average of one column, as a Series. Empty until there are `period` bars."""

    def __init__(self, time_series, col, period):
        if not isinstance(col, str):
            raise TypeError(f"SMA takes one column name, such as \"Close\", got {col!r}.")
        self.data = time_series[col]
        self.period = period

    def __call__(self):
        return self.data.rolling(self.period).mean().round(4)

class ATR(Indicator):
    """
    Wilder's Average True Range: starts as the average of the first `period` true ranges, then
    each new bar counts for 1/period. Empty until there are `period` bars.
    """

    def __init__(self, current_asset, period):
        self.data = current_asset
        self.period = period

    def __call__(self):
        temp = pd.DataFrame()
        temp["Method1"] = self.data["High"] - self.data["Low"]
        temp["Method2"] = abs(self.data["High"] - self.data["Close"].shift())
        temp["Method3"] = abs(self.data["Low"] - self.data["Close"].shift())
        temp = temp.max(axis=1) # get max of all 3 methods
        # the first value is a plain average, later ones are smoothed from it
        seeded = temp.where(np.arange(len(temp)) >= self.period, temp.rolling(self.period).mean())
        return seeded.ewm(alpha=1 / self.period, adjust=False).mean()
