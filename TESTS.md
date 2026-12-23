# MultiCharts tests

Runs to do in MultiCharts and export, so the backtester can be compared with them. Section 1
covers what is built now. Section 2 is for features still in [TODO.md](TODO.md). Section 3 lists
the tests that don't need MultiCharts.

## Setup for every run

- Import the csv files from `Tests/MultiCharts/data`, daily bars. MultiCharts rounds their prices to
  the cent. Set its time zone to Exchange, or dates come out a day early.
- Starting capital $10,000. No commission, slippage or interest unless the run says so.
- Portfolio Settings: margin 100% of contract cost, max potential loss 0%, exposure and max % of
  equity at risk 100%, interest 0.
- All six stocks in one export. Runs 7, 15 and 19 need one export per stock, or they share the
  account.
- Size is 10 shares unless the run says otherwise, so sizing can't hide a price difference.
- One position at a time, no adding to it. An opposite entry reverses the position.
- Export the trade list: symbol, direction, entry date and price, exit date and price, shares,
  profit, commission. Export daily equity too if possible.
- Save the trades as `Tests/MultiCharts/trades/run_<number>.csv`, with `_<symbol>` for one stock.
  `test_multicharts.py` compares them with the backtester. The full Excel reports are too big for
  git, keep them in `other/multicharts_exports`.

## Scripts

In `Tests/MultiCharts`. Pick the run with the `RunNo` input.

| Script | Runs |
|---|---|
| [tests.txt](Tests/MultiCharts/tests.txt) | 1-6, 11, 12. Also 13a (`RunNo` 2) and 13b (`RunNo` 3), with slippage |
| [tests2.txt](Tests/MultiCharts/tests2.txt) | 7, no `RunNo` |
| [tests3.txt](Tests/MultiCharts/tests3.txt) | 8, 9, 10 |
| [tests4.txt](Tests/MultiCharts/tests4.txt) | 15, 17, 19. 16 with `RunNo` 2. `RunNo` 3 checks it against run 3 |

For run 9 put the stocks in alphabetical order in Portfolio Trader. The script looks for names like
`AA`, but the exports call it `AA.US`, so the order of the list decides.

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

All 16 are exported and compared in `test_multicharts.py`, except run 16, which is in
`test_optimizer.py`. A tick means they match.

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
- [x] **11. Mixed timing.** SMA cross, entries at the next open, exits at the close of the signal
      bar. Long only, because a reversal can't do both.
      59 of the trades open and close on the same day.
- [x] **12. Two stops.** Run 3 with a fixed stop at 2 x ATR and a trailing stop at 3 x ATR
      together. The closer one has to trigger first.
- [x] **13. Slippage.** Runs 2 (13a) and 3 (13b) with $0.05 per share on every entry and exit.
      Compared only for trades entered before 2024-08-12 (13a) and 2024-08-16 (13b): after that cash
      runs short and MultiCharts makes some trades smaller. MultiCharts keeps the prices and takes
      slippage off the profit, while we fill 5 cents worse, so the prices are compared with that added.
- [x] **17. Take profit.** Run 3 on all six stocks plus a profit target at the close of the signal
      bar plus 3 x ATR (minus for shorts). Made with `tests4.txt`, so the first bar of each file is
      dropped. Compared until 2025-11-13, when MultiCharts opens a DY trade that we skip because
      the cash doesn't cover it.
- [x] **15. Margin.** Run 2, long only, on DY alone and JPM alone, with 200% of equity per trade
      and margin 50%. Made with `tests4.txt`, so the first bar is dropped. DY matches exactly. Two
      JPM sizes are one share apart: on 1977-06-30 the size is exactly 7602 shares, MultiCharts adds
      0.000001 before rounding down and we don't, and the next size follows from that profit.
      Runs alone, so it never has two positions open and doesn't check that losses on open longs
      can't be spent. `test_margin.py` does.
- [x] **16. Optimizer.** Run 2 on AAPL with SMA 5, 10, 15 against 20, 25, 30. Made with
      `tests4.txt`, so the first bar is dropped. `optimizer_16_AAPL.csv` has one row per pair
      instead of trades. Net profit, gross profit and loss, profit factor and the numbers of
      trades, wins and losses match for all 9 pairs. Its trade counts leave out the trade still
      open at the end, like ours, and include break-even trades, which are neither wins nor losses.

## 2. Future features

A tick here means the MultiCharts run is done and exported. Except for run 14, the backtester doesn't
have these features yet, so nothing is compared. Move a run to section 1 once its feature is built and matches.

Runs 15, 16, 17 and 19 use `tests4.txt`. With it MultiCharts skips the first bar of each file, so drop
that bar before comparing. A Python copy of the script then gives the same dates and prices for
every trade.

- [x] **14. Statistics.** Built and compared in `test_statistics.py`. The full reports of runs 1, 7
      and 8 have Sharpe, Sortino, max drawdown, time in the market, win rate, profit factor and
      monthly results. Run-up and drawdown in their trade lists are MFE and MAE. Interest rate is 0,
      minimum acceptable return 2%. Saved in `Tests/MultiCharts/reports` for runs 1, 7 (AAPL) and 8,
      see below.
- [ ] **18. Forex or intraday.** Run 2 on one currency pair with fractional sizes. Needs a new data
      file, which has to be imported into both programs.
- [x] **19. Account runs out.** Exported for DY. One short with 100% of equity, never closed.
      MultiCharts doesn't force it closed, so a forced close needs our own rule and our own test.

### Report files for run 14

`Tests/MultiCharts/reports/<run>_<name>.csv`, copied from the Excel reports:

| Name | Content |
|---|---|
| `statistics` | Net profit, drawdown, Sharpe, Sortino, win rate and so on, plus the settings |
| `daily` | Profit per weekday, including open trades. Add it up to get the equity curve |
| `monthly`, `annual` | Profit, profit factor and number of trades per period |
| `calendar_month` | The same for all Januaries, all Februaries and so on |
| `symbols` | Statistics per stock |
| `trades` | The trade list with run-up (MFE) and drawdown (MAE) |

- **Sharpe:** average monthly % gain / its sample standard deviation, no interest rate taken off.
  Annualized is that times the square root of 12. Matches all three runs.
- **Sortino:** formula not found yet, so ours isn't compared. Ours is the average monthly % gain /
  the square root of the average squared loss, times the square root of 12.
- **Drawdown:** larger than the daily files give, up to 8% in dollars. Ours uses closes and matches
  the daily files.
- **Run-up and drawdown per trade:** the entry bar counts only if the entry is at its open, the exit
  bar only if the exit is at its close. A trade opened at the last close is an exception.
- **Run 1** is compared until 2026-01-14. Then MultiCharts opens a DY trade that we skip, because
  the cash doesn't cover it.
- **Profit factor:** has a minus sign when the result is a loss. Ignore the sign.
- **Net profit:** leaves out trades still open at the end. The daily, monthly and annual files
  include them.

## What MultiCharts does

Found by comparing the exports:

- **Not enough cash:** the entry is made smaller, or skipped if nothing fits.
- **Slippage:** taken off the profit on entry and on exit. Fill prices don't change and stops still
  trigger at the same price.
- **Stop prices:** rounded to the cent away from the entry: down for longs, up for shorts.
- **Targets:** also rounded away from the entry: up for longs, down for shorts. They fill when the
  price touches them, at the target or at the open if the bar opens past it. They work on the entry
  bar too.
- **Stop and target on the same bar:** the stop came first, but it happened only once in run 17, so
  the rule isn't known.
- **Margin:** no margin call and no forced close, even when equity is far below zero.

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
- [x] **Strategy with no trades:** gives an empty trade list and a flat equity curve
      (`test_no_trades.py`).
- [x] **Web app:** the API and the run service (`test_api.py`, `test_runs.py`), and the chart
      page in a real browser with Playwright (`test_chart_page.py`).

To do:

- [ ] **Bad data:** missing days, empty prices, duplicate or unsorted dates, zero prices. Each one
      is either handled or gives a clear error.
- [ ] **Weekly signals on daily data:** `time_frame_set` and `time_frame_restore`, including the
      look-ahead check.
- [ ] **Fractional shares:** `round_to_decimals` above 0.
- [ ] **Data readers:** HDF, and `prepare_data` for live trading, which drops the unfinished candle.
- [ ] **Splits and dividends**, once they are adjusted for. Needs data with known splits, which
      `Tests/AmiBroker/data` doesn't mark.
- [ ] **Refactoring:** results stay the same after settings per run, the result object and the
      faster portfolio loop. The tests above cover this if they all still pass.
