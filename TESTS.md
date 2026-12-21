# MultiCharts tests

Runs to do in MultiCharts and export, so the backtester can be compared with them. Section 1
covers what is built now. Section 2 is for features still in [TODO.md](TODO.md). Section 3 lists
the tests that don't need MultiCharts.

## Setup for every run

- Import the csv files from `Tests/MultiCharts/data`, daily bars. MultiCharts rounds their prices to
  the cent. Set its time zone to Exchange, or dates come out a day early.
- Starting capital $10,000. No commission, slippage or interest unless the run says so.
- All six stocks in one export. Run 7 needs one export per stock, or they share the account.
- Size is 10 shares unless the run says otherwise, so sizing can't hide a price difference.
- One position at a time, no adding to it. An opposite entry reverses the position.
- Export the trade list: symbol, direction, entry date and price, exit date and price, shares,
  profit, commission. Export daily equity too if possible.
- Save the trades as `Tests/MultiCharts/trades/run_<number>.csv`, with `_<symbol>` for one stock.
  `test_multicharts.py` compares them with the backtester. The full Excel reports are too big for
  git, keep them in `other/multicharts_exports`.

## Rules used in the runs

- **SMA cross:** go long when SMA(5) of the close crosses above SMA(25), go short when it crosses
  below. Round both averages to 4 decimals. An entry needs a new cross: after a stop, stay out
  until the next one.
- **ATR:** Wilder's, 10 bars. The first value is the plain average of 10 true ranges.
  `AvgTrueRange` is a simple average, so it can't be used.
- **Fixed stop:** close of the signal bar minus 2 x ATR of that bar (plus for shorts). Not
  measured from the entry price, which is what `SetStopLoss` does.
- **Trailing stop:** starts at the same level. After each close it moves to that close minus
  2 x ATR (plus for shorts), but never away from the price.

## 1. Current features

All 12 are exported and compared in `test_multicharts.py`. A tick means they match.

- [x] **1. Close fills.** SMA cross, filled at the close of the signal bar.
      Checks signals, reversals and the trade still open at the end.
- [x] **2. Next open fills.** SMA cross, filled at the next open. Checks delays.
- [x] **3. Fixed stop.** Run 2 plus the fixed stop.
      Checks the stop price, bars that open past the stop, and stops hit on the entry bar.
- [x] **4. Trailing stop.** Run 2 plus the trailing stop.
- [x] **5. Commission per share.** Run 2 with $0.01 per share on every entry and exit.
- [x] **6. Commission in percent.** Run 2 with 0.1% of the order value on every entry and exit.
- [x] **7. All equity.** Run 2 with 100% of equity per trade, rounded down to whole shares.
      Equity is taken at the close before the entry. Checks sizing and reversals.
- [x] **8. Portfolio, enough cash.** Run 2 on all six stocks, 10% of equity per trade.
      Checks shared equity.
- [x] **9. Portfolio, cash runs out.** Long only: buy when the close crosses above SMA(5), sell
      when it crosses below, both at the next open. 40% of equity per trade. An entry that doesn't
      fit in the cash is skipped, not made smaller. Stocks go in alphabetical order.
      MultiCharts makes the entry smaller instead, so runs 9 and 10 are only compared until cash
      first runs short, in July 1984.
- [x] **10. Portfolio, ranked.** Run 9, but the stock with the highest close / close 20 bars ago
      goes first. Use the value from the signal bar.
- [ ] **11. Mixed timing.** SMA cross, entries at the next open, exits at the close of the signal
      bar. Long only, because a reversal can't do both.
      Fails: the backtester drops the 59 trades that open and close on the same day.
- [x] **12. Two stops.** Run 3 with a fixed stop at 2 x ATR and a trailing stop at 3 x ATR
      together. The closer one has to trigger first.

## 2. Future features

- [ ] **13. Slippage.** Run 2 with $0.05 per share on every entry and exit. Then run 3 with the
      same, to see how it applies to stops.
- [ ] **14. Statistics.** Full performance report for runs 1, 7 and 8: CAGR, Sharpe, Sortino, max
      drawdown and its length, time in the market, win rate, profit factor, monthly returns,
      MAE/MFE. Write down the risk-free rate and whether Sharpe uses daily or monthly returns.
- [ ] **15. Margin.** Run 2, long only, with 200% of equity per trade. Write down the margin
      settings. Checks borrowed money and forced closes.
- [ ] **16. Optimizer.** Run 2 on AAPL for SMA 5, 10, 15 against SMA 20, 25, 30. Export net profit
      and number of trades for each of the 9 pairs.
- [ ] **17. Take profit.** Run 3 plus a profit target at 3 x ATR. Write down which one MultiCharts
      assumes came first when a bar reaches both the stop and the target.
- [ ] **18. Forex or intraday.** Run 2 on one currency pair with fractional sizes. Needs a new data
      file, which has to be imported into both programs.

## Check before exporting everything

Do runs 1-3 on AAPL first. If they don't match, the rest won't either. Likely causes:

- `MaxBarsBack` too high, so the first trades are missing. Too low is also a problem for ATR,
  because it has to start from the first bar of the file.
- The stop isn't active on the entry bar.
- Stop prices rounded to the tick size. Differences up to $0.01 are fine.
- Runs 9 and 10: Portfolio Trader has its own rules for cash and order of entries. If they can't
  be set as above, export anyway and note what was used.

## 3. Our own tests

MultiCharts can't check these. They go in `Tests/`.

Done:

- [x] Spark gives the same result as pandas (`test_spark_engine.py`).
- [x] A buy and a short on the same bar open nothing (`test_portfolio_accounting.py`).
- [x] Cash from a stop hit during the day can't pay for entries at that day's open
      (`test_stops.py`).
- [x] **Look-ahead:** results up to a date don't change when later data is removed
      (`test_look_ahead.py`). Add new strategies and indicators to it.

To do:

- [ ] **Bad data:** missing days, empty prices, duplicate or unsorted dates, zero prices. Each one
      is either handled or gives a clear error.
- [ ] **Weekly signals on daily data:** `time_frame_set` and `time_frame_restore`, including the
      look-ahead check.
- [ ] **Fractional shares:** `round_to_decimals` above 0.
- [ ] **Data readers:** HDF, and `prepare_data` for live trading, which drops the unfinished candle.
- [ ] **Strategy with no trades:** gives an empty trade list instead of an error.
- [ ] **Splits and dividends**, once they are adjusted for. Needs data with known splits, which
      `stock_data` doesn't mark.
- [ ] **Refactoring:** results stay the same after settings per run, the result object and the
      faster portfolio loop. The tests above cover this if they all still pass.
