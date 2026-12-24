import talib

import Backtest.platform_core as bt
from Backtest.indicators import SMA

class StrategySMALong(bt.Backtest):
        # lengths of the two averages. Runs can change them: optimize params, or the chart's form
        fast = 5
        slow = 25

        def logic(self, current_asset, cond):
            
            sma_fast = SMA(current_asset, "Close", self.fast)()
            sma_slow = SMA(current_asset, "Close", self.slow)()

            cond.buy = sma_fast > sma_slow
            cond.sell = sma_fast < sma_slow

            # lines on the chart page
            cond.plot("SMA fast", sma_fast, color="orange")
            cond.plot("SMA slow", sma_slow, color="blue")
            
            # shortCond = sma_fast < sma_slow
            # coverCond = sma_fast > sma_slow

            # return buyCond, sellCond, shortCond, coverCond


class StrategyRSI(bt.Backtest):
    """Buys when the RSI comes back up from oversold, sells once it is overbought. Uses TA-Lib."""
    period = 14
    oversold = 30
    overbought = 70

    def logic(self, current_asset, cond):
        rsi = talib.RSI(current_asset["Close"], self.period)

        cond.buy = (rsi > self.oversold) & (rsi.shift() <= self.oversold)
        cond.sell = rsi > self.overbought

        cond.plot("RSI", rsi, pane="RSI", color="purple")
