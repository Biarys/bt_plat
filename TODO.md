# TODO

Consolidated from architecture review. Ordered roughly by priority within each tier -
earlier items unblock or de-risk later ones.

## Tier 0 - correctness bugs (fix before anything else)

- [x] **No cash constraint on position sizing.** Entries could invest well over 100% of capital.
      Fixed in `Portfolio._open_positions`: an entry has to fit in `avail_amount` minus losses on
      open shorts, or it is skipped. `cond.rank` decides who goes first when cash is short.
- [x] **Spark workers silently diverge from `Settings`.** `Settings` is imported at module
      scope and read live inside `generate_trade_signals` / `match_trans_prices`
      ([Backtest/processing.py](Backtest/processing.py#L5)), which run on Spark workers.
      Workers re-import fresh and get class defaults, not the driver's mutated values (e.g.
      `buy_delay`, `buy_on`). Pandas and Spark engines can produce different results with no
      warning. Fixed: the run's `Settings` instance is pickled with the map function.
- [x] **`buy_on`/`sell_on`/etc. + `*_delay` can express look-ahead.** E.g. `buy_on="Open"`
      with `buy_delay=0` fills at the open of the same bar whose close generated the signal.
      Kept as a valid setting (rules that only use that bar's open), but `Backtest.run` now
      logs a warning for it, and `Tests/test_look_ahead.py` catches a strategy that misuses it.
- [x] **No slippage or spread.** Fixed: `Settings.slippage`, `slippage_pct`, `spread` and
      `spread_pct` make every fill worse, stops included. Commission is
      `commission_per_share`, `commission_pct` and `commission_min`. All 0 by default.
- [ ] **No split/dividend adjustment** on raw OHLCV data - a split reads as a fake price crash.
- [x] **Two independent computations of portfolio value** (`self.value` maintained in the bar
      loop vs. `_generate_equity_curve` recomputing from weights × fluctuation) with nothing
      asserting they agree. Fixed: `self.value` is the only calculation, and
      `Tests/test_portfolio_accounting.py` rebuilds it from the trade list.
- [x] **Stops fill at the close, not at the stop price.** Fixed: a stop fills on the bar that
      reaches it, at the stop price, or at the open if the bar opens past it.
- [ ] **No forced close when the account runs out.** Postponed for now. No new positions open
      at zero equity or below, but open ones stay open and can keep losing. MultiCharts does the
      same: run 19 matches it exactly (DY short, -164,208.15), so a forced close would be our own
      rule, off by default.

## Tier 1 - structural refactors

- [x] **Replace global `Settings` with a per-run config object.** Done: `Settings` is a frozen
      dataclass, checked when made and passed to the strategy, and from there through every
      step. Prerequisite for running several configs at once and for the optimizer.
  - [x] Dropped the dead keys `generate_ranks`, `rank_file_name`, `order_ranks_desc`,
        `save_temp_parquet`, `log_name`, and `read_from`, `read_from_csv_path`, `log_folder`,
        `path_to_mapping`, which aren't run options. `setup_log(folder)` takes the log folder.
- [x] **Introduce a `BacktestResult` object.** `run()` returns one
      ([Backtest/results.py](Backtest/results.py)) with the trade list, portfolio, settings and
      statistics. The strategy no longer stores `trade_list`, `portfolio`, `agg_*`, `idx` or
      `keys`, so running it twice doesn't mix results.
- [x] **De-duplicate the aggregation block** copy-pasted between `PandasEngine.run` and
      `SparkEngine.run`, which also called `pd.concat` in a loop (O(n²) copying). Fixed: both
      call `_aggregate_results` in [Backtest/engines.py](Backtest/engines.py), which joins each
      field once.
- [x] **Vectorize the portfolio bar loop.** `Portfolio.run_portfolio`
      ([Backtest/portfolio.py](Backtest/portfolio.py)) did pandas label lookups per bar
      (`current_bar in ...index`, `.loc[current_bar, ...]`) inside the Python loop. Fixed: the
      frames are turned into numpy arrays of bars x assets once, before the loop. A six-stock
      run went from 2.2 s to 0.33 s and the test suite from about 9 to 2.5 minutes. The loop
      stays a loop, cash depends on every earlier trade. Numba isn't needed for now.
- [x] **Delete unused hooks/state:** `preprocessing()`, `stop_length`, `universe_ranking`,
      `Backtest.data`, `invested`, `cap_used`, `profit` and unused helpers in `utils.py`.
      `custom_stop_size` stays: it is the per-bar size for `position_size_type="custom"`, one
      Series for all assets, so it still can't vary per asset.
- [x] **Fix the `Indicator` return-type ambiguity.** `SMA` takes one column name and returns a
      Series. The engine checks that `cond.buy`/`sell`/`short`/`cover` are boolean Series on the
      asset's dates and raises otherwise.
- [x] **Trim the try/except/log/reraise boilerplate.** Only `run()` logs an error now. The engine
      adds the asset's name to it and the portfolio loop the bar's date, as exception notes.

## Tier 2 - missing features (build in this order)

- [x] **Statistics**: CAGR, Sharpe/Sortino, max drawdown + duration, time in market, win rate,
      profit factor, MAE/MFE, monthly returns table. In `Backtest/statistics.py`.
- [x] **Benchmark comparison**: buy and hold of the run's assets in the `Benchmark` column of
      the summary, or of any price Series with `result.with_benchmark(prices)`.
- [ ] **Cost model**: short borrow, interest on idle cash, maximum commission per order.
      Per-share, percentage and minimum commission, slippage and spread are done.
- [x] **Margin**: `Settings.margin` is the share of an entry's value paid in cash, the rest is
      borrowed. Losses on open borrowed longs can't be spent, like losses on shorts
      (`Portfolio._open_losses`). Checked against MultiCharts run 15. No margin call yet, that
      belongs with the forced close in Tier 0.
- [x] **Universe selection / ranking**: `universe()` scores each asset, `select()` picks the
      members across all assets (top `universe_size` by default), and `logic` reads them in the
      `C.IN_UNIVERSE` column. `result.universe` can be saved and given to the next run, which then
      reads each asset once instead of twice. Ranking entries when cash is short is `cond.rank`.
- [x] **Optimizer**: grid search in [Backtest/optimizer.py](Backtest/optimizer.py), checked against
      MultiCharts run 16.
  - [ ] Random search.
  - [ ] Walk-forward.
  - [ ] Preloaded vs direct reading: `optimize` reads every asset up front and sends the prices
        to each worker, so memory holds workers + 1 copies of the universe. A `preload=False`
        option would pass the file reader instead, so each run reads one asset at a time, like
        `run()`. Only helps the file readers (`hdf`, `csv_file`, `csv_files`), not `"at"`.
- [ ] **Persistence layer**: runs from the page are saved in `runs/<id>/` with their spec, results and
      a copy of the strategy's file. Left: recognizing a repeated run (strategy, `Backtest` code and
      prices all the same), saving runs made from Python, naming and deleting runs.
- [x] **Testing**: signals, position sizing, cash, equity, stops and Spark vs pandas are now
      tested on the real data in `Tests/AmiBroker/data`, next to the Excel baselines
      (`Tests/AmiBroker/trades/{Long,Short,Both}`). So are the cash limit and ranking, including
      that cash never goes negative without shorts. So are commissions, which are 0 in the baselines.

## Charting feature

- [x] **Delete vendored Highcharts**: removed with its demo page `GLOBAL/test.html`. Still in
      git history.
- [x] **Price chart**: `/chart` shows candlesticks and volume for a chosen symbol with
      Lightweight Charts 5.4.0, from `/api/symbols` and `/api/bars/<symbol>`.
- [x] **Report charts** under a run (`Middleware/report.py`): monthly returns, yearly returns with the
      benchmark, and histograms of the trades by return and by days held. Drawn with Apache ECharts.
- [x] **Plot registry on `Cond`**: `cond.plot(name, series, pane=..., color=...)`. The lines come
      back in `SingleAssetResult.plots` for the live preview only; runs don't save them.
  - [x] **TA-Lib for indicators** (`talib.RSI(...)` in `logic`, sample `StrategyRSI` in `main.py`), and a
        warning in the log when an asset's prices have gaps.
  - [ ] Show the gap warnings on the chart page, not only in the log.
  - [ ] Memoize `Indicator.__call__` - `sma5()` is calculated again on every call.
- [x] **Server computes, client only renders.** Do not use KLineChart's/any chart library's
      built-in indicator engine for strategy indicators - feed precomputed series in as
      overlays so the chart can never disagree with the backtest.
- [x] **Signal markers from `build_trade_list`**: the chart's Run button starts a run, and its
      trades for the shown symbol are drawn as arrows. The trade under the cursor is written
      above the chart, since labels on the chart pile up.
- [x] **Run service** (`Middleware/runs.py`): `POST /api/runs` queues a run in a process pool and
      returns its id at once; status, statistics, trades and equity are read from `runs/<id>/`.
- [x] **Settings and params form** on the chart page, from `/api/settings` and
      `/api/strategies/<name>`. A run in the URL fills it with that run's values.
- [x] **Equity pane and statistics table**: equity with the benchmark on a log scale, drawdown %,
      and the summary statistics under the chart.
- [x] **List of past runs** on the chart page, from `/api/runs`: strategy, changed values, state
      and a few statistics. Clicking one opens it.
- [x] **Optimizer runs from the page** (`Middleware/optimizations.py`): values to vary in the form,
      progress, a sortable table, a heatmap for two values, and a click puts a combination in the form.
- [x] **Trade list** under a run: every trade, sortable. A click shows it on the chart, zoomed in, with its
      entry and exit marked.
- [x] **Results by symbol** under a run, from `/api/runs/<id>/symbols`.
- [x] **Compare runs** (`/compare`): equity, drawdown and statistics of up to 8 runs, checked under Past runs.
- [x] **Page layout**: a top bar, the form in a side panel that can be hidden, and tabs under the chart.
- [x] **Every setting in the form**: complete candles only, custom sizing and the Spark engine too.
- [ ] **More of the API**: `/ws/stream` for live push. Flask + polling won't do live push - either Flask-SocketIO or start
      new work on FastAPI. Redis (removed because nothing used it, `uv add redis`) is the
      natural pub/sub bus between the live-trading process and web workers.
- [ ] **"Live update" - build the code-edit loop first, live-market-data loop second** (they
      share little):
  - [x] Live preview: saving a strategy in any editor recalculates the shown symbol's lines and
        signals (`Middleware/preview.py`), with no backtest and no restart.
  - [ ] Editor in the page (Monaco/CodeMirror).
  - [ ] Live IB bar close -> recompute -> push over websocket. Depends on repairing
        `auto_trading` (see below) and on the broker-adapter split.
- [ ] **Sandbox the strategy runner before any multi-user use.** Running user-submitted
      strategy code is remote code execution by design. Needs a process boundary (not an
      in-process call from a request handler), container isolation, no network, CPU/memory/
      wall-clock caps.

## Licensing / packaging

- [ ] **Add a LICENSE file** (none currently exists) and decide AGPL-3.0 vs. Apache-2.0 vs.
      source-available before taking any external contributions.
- [ ] **Get a CLA in place before the first external PR** - trivial now (sole author), painful
      to retrofit later.
- [ ] **Split the IB broker adapter into its own optional module** so the core never imports
      `ibapi`:
  - [ ] Define a broker-agnostic `BrokerAdapter` interface
        (`get_positions`, `get_account_value`, `submit_order`, `stream_bars`) in core, no IB
        imports.
  - [ ] Move `auto_trading/automated_trading.py`'s `IBApp`/`EWrapper`/`EClient` code behind
        that interface, into a `brokers/ib/` (or similar) package that depends on `Backtest`,
        not the other way around. (Verified: today `Backtest/` does not import `ibapi` or
        `auto_trading` except one path string in `Backtest/settings.py:34`
        (`path_to_mapping = r"auto_trading/mapping.json"`) - move that default into the IB
        package itself.)
  - [ ] Move `ibapi` from the core dependencies in `pyproject.toml` to an optional `ib`
        extra, so a plain install never pulls in IB's non-commercial-licensed code path unless
        explicitly requested.
  - [ ] Separate the SMTP/email-alerting code (`auto_trading/other.py`,
        `Backtest/config.py` credentials) from the IB-specific code - unrelated concerns
        currently bundled together.
- [ ] Confirm `ibapi==9.81.1.post1` is the official IBG LLC package, not one of the unofficial PyPI
      mirrors (`ibapi-latest`, `ibapi-stable`) - and consider updating the pin (current IB API
      is on the 10.x line). PyPI lists IBG LLC as the author, but uploaders fill that in
      themselves, so it is not proof.
- [ ] Revisit market-data redistribution rights (IB, Quandl, or any other vendor) before any
      feature displays vendor-sourced data to a second person's account, not just the
      developer's own - this applies to charting more than anything else. (Deferred while no
      website/subscriptions are planned, but re-check before adding one.)

## Housekeeping (small, low-risk)

- [x] Remove `Backtest/database_stuff.py` (unused, held a database password in a comment).
- [x] Fix `Settings.read_from` default of `"csvFiles"`. Gone with the field.
- [x] Fix the stale `__main__` block in [Backtest/platform_core.py](Backtest/platform_core.py).
- [ ] `auto_trading/automated_trading.py` imports `DataReader` (renamed to `ReaderFactory`) and
      reads `settings.account_number`, `settings.account_stop_use`, `settings.send_email` -
      none of which exist on `Settings`. It also has to pass a `Settings` to the strategy, and
      `path_to_mapping` now belongs to it. Needs a pass to resync with the
      recent `Backtest` refactor regardless of the broker-adapter split above.
