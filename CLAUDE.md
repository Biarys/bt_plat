# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Vectorized backtesting platform for equity/forex strategies, with an Interactive Brokers
live-trading module that reuses the same strategy code. Strategies are Python classes that
subclass `Backtest` and override `logic()`; signals are boolean pandas Series over the whole
price history, not an event loop.

## Commands

Dependencies are managed with uv (`pyproject.toml` + `uv.lock`, Python 3.12+, 3.14 by default).
Add or remove packages with `uv add` / `uv remove`:

```bash
uv sync
```

Run a backtest: write a strategy subclass, give it `Settings`, build a reader, call `run()`.
`main.py` holds a sample strategy but has no entry point of its own - drive it from your own
script or a REPL:

```python
from Backtest.log import setup_log
from Backtest.settings import Settings
from Backtest.data_reader import ReaderFactory
from main import StrategySMALong

setup_log("LOGS")                                # optional: console + LOGS/file.log
s = StrategySMALong("MyRun", settings=Settings(buy_on="Open", buy_delay=1))
result = s.run(ReaderFactory("csv_files", "Tests/AmiBroker/data"))   # hdf | csv_file | csv_files | at
print(result.trade_list)
print(result.statistics)
```

Tests (must run from the repo root - baseline paths are built from `os.getcwd()`):

```bash
uv run python -m unittest Tests.test_refactored_integration -v      # all, pandas engine
uv run python -m unittest Tests.test_refactored_integration.TestRefactoredSMA.test_portfolio_strategies
uv run python Tests/test_refactored_integration.py                  # NOTE: runs it with backtest_engine="spark"
```

`Tests/` has no `__init__.py`, so `unittest discover -s Tests` fails; use the dotted module
path above. The two test methods use `subTest` internally, so per-symbol cases cannot be
selected from the command line - filter by editing `cls.stock_list` in `setUpClass`.

Flask UI: `/chart` shows candlesticks and volume for one symbol with TradingView Lightweight
Charts 5.4.0 (pinned from unpkg with an integrity hash; its license requires the TradingView credit
and link under the chart). Data comes from `/api/symbols` and `/api/bars/<symbol>?start=&end=` in
[Middleware/routes.py](Middleware/routes.py), read with `ReaderFactory(BT_READER, BT_DATA)`
(environment variables, default `csv_files` and `Tests/MultiCharts/data`):

```bash
uv run flask --app Middleware run            # --debug, or Middleware/start_flask.ps1, to work on the app itself
uv run python -m unittest Tests.test_api Tests.test_runs Tests.test_preview Tests.test_optimizations
uv run playwright install chromium            # once, for the browser tests below
uv run python -m unittest Tests.test_chart_page
```

`test_chart_page` drives `/chart` in headless Chromium with Playwright (a dev dependency): bars,
the Run button, markers, the hover line, the URL. It reads the canvas through the page's own
`chart`, `candles` and `markers` objects, so renaming them breaks it. It needs internet for unpkg,
and skips if Playwright's browser isn't installed.

Runs from the page go through [Middleware/runs.py](Middleware/runs.py) (`RunService`), not
`Backtest.run` in the request: `POST /api/runs` `{strategy, settings, params}` saves a spec and
queues it in a process pool (`BT_WORKERS`, default 2; 0 runs inside the request), and returns
the id at once. The worker writes `runs/<id>/` (gitignored, `BT_RUNS`): `spec.json`,
`status.json` (queued, running, done or failed with the traceback), `trades.csv`, `equity.csv`
(Equity, Benchmark, Drawdown_pct), `statistics.json` (infinity as "inf"). `strategy.txt` is a copy of the strategy's file as the run used it (`/code`, the Code tab, with a diff to the file now). `GET /api/runs/<id>`
gives the status and statistics, `/trades?symbol=`, `/equity` and `/statistics` (rows with a unit
from `UNITS` in [Backtest/statistics.py](Backtest/statistics.py), which a new statistic needs) the
rest. The chart adds equity and benchmark (log scale) and drawdown panes, a statistics table and, from `/report` ([Middleware/report.py](Middleware/report.py)),
monthly and yearly returns and trade histograms, drawn with Apache ECharts 6.1.0 (pinned the same way). Strategies the page can run are `BT_STRATEGIES`, name -> `module:Class`.
State is on disk so every server process sees it; on start, runs left queued or running are
marked failed. `/chart?symbol=&run=` draws a run's trades as markers. `GET /api/runs` lists every run with its
changed settings and a few statistics, shown in the "Past runs" tab, where a click opens a run.
The form and the optimizer are in a side panel; results are in tabs under the chart (`showTab`), the first four for the run shown.
The trade list under a run is sortable, and a click zooms the chart to a trade and marks its entry and exit
([Middleware/static/trade_highlight.js](Middleware/static/trade_highlight.js)).
`/symbols` gives the trade statistics of each symbol. Tables like it come from `sortableTable`
in [Middleware/static/common.js](Middleware/static/common.js), which holds what pages share.
`/compare?runs=<id>,<id>` draws the equity and drawdown of runs together, with their statistics side by side.
**Optimizer on the page**: `POST /api/optimizations` takes a run's body plus `grid` `{name: [values]}` (params
or settings, at most 1000 combinations) and saves it in `runs/optimizations/<id>/`
([Middleware/optimizations.py](Middleware/optimizations.py)). One runs at a time, in a process of its own that uses
`BT_OPTIMIZE_WORKERS` workers (default 4, 0 runs inside the request) and adds a line to `results.jsonl` per
combination. It stops when the server closes its pipe, so `/stop` and a server that ends both stop it. The page
shows a table, a heatmap when two values vary, and a click puts a combination in the form.
**Live preview**: the chart draws the shown symbol's `cond.plot` lines and its signals from the code on
disk, without a backtest. `POST /api/preview` runs [Middleware/preview.py](Middleware/preview.py) in a
new Python process (about 1 s), which calls `PandasEngine._processing(keep_plots=True)`; a code error
is a 200 with `{error, traceback}`. `GET /api/code` (server-sent events) tells the page when a `.py`
file under `BT_CODE` (default the working folder) is saved. The arrows are signals until a run is
done, then its trades; an edit or a changed form value closes the run. Load strategies only with
`load_strategy` ([Middleware/strategy_code.py](Middleware/strategy_code.py)), which imports them again after an
edit. Changes to `Backtest` or `Middleware` still need a server restart (`--debug` does it, and stops
running backtests).
The web app is a local, one-user interface to the backtester, so the page should in time offer
whatever the Python API does. The chart's form lists `/api/settings` (every Settings field, each with a tooltip in `_NOTES`, which a new setting needs; `check_needs` in
`runs.py` refuses `custom` sizing for a strategy without `custom_stop_size`, and `spark` without Java) and `/api/strategies/<name>` params, and sends only
changed values. Params are `strategy_params`: plain values (numbers, text, bools) the strategy class
sets, like `fast = 5`; a value must have its default's type. API errors are JSON, `{error}`.

## Architecture

### Backtest pipeline

`Backtest.run(reader)` -> `_run_portfolio` -> (universe) -> `engine.run` -> per-asset `_processing` ->
aggregate -> `Portfolio` -> `build_trade_list` -> `BacktestResult`.

1. **Read** ([Backtest/data_reader.py](Backtest/data_reader.py)) - `ReaderFactory` picks a
   `BaseReader` subclass by its first argument. Every reader exposes `.keys` (asset names)
   and `.read_data(key) -> (name, DataFrame)` with a `Date` DatetimeIndex and OHLCV columns.
   `run()` expects the `ReaderFactory` object itself, not a dict of frames.
2. **Per-asset processing** ([Backtest/engines.py](Backtest/engines.py)) -
   `PandasEngine._processing` is a **pure static function**: it takes the asset tuple plus the
   `logic`/`postprocessing` callables and returns a `SingleAssetResult`. `SparkEngine` reuses
   that same function inside an RDD `map`, extracting the callables off `self.bt` first so the
   whole `Backtest` object is never serialized. Any new per-asset state must be threaded
   through as an argument, not stashed on `self`, or Spark mode breaks.
3. **Signals** ([Backtest/processing.py](Backtest/processing.py)) - `generate_trade_signals`
   turns raw boolean conditions into edge-triggered signals, applies the `*_delay` shifts, and
   merges long and short legs into `all_merged` (a `Long` and a `Short` column holding
   Buy/Sell/Short/Cover strings). `match_trans_prices` looks up the fill price on the
   `settings.*_on` column at each signal date; `generate_trades` pairs entries with exits and
   computes `price_fluctuation_dollar`.
4. **Aggregation** - each engine concatenates the per-asset results column-wise into DataFrames
   indexed by date with one column per asset, returned as a plain dict.
   `Backtest._run_portfolio` reads that dict into local variables; nothing is stored on `self`.
5. **Portfolio** ([Backtest/portfolio.py](Backtest/portfolio.py)) - the only bar-by-bar loop.
   Rolls weights/cash/value forward, executes buy/sell/short/cover on dates present in the
   transaction-price indexes, sizes positions via `_position_sizer`
   (`settings.position_size_type`: `pct` | `share` | `amount` | `custom`), and builds the
   equity curve. Weights are a numpy array of **share counts** (negative for shorts).
   An entry sets aside `settings.margin` of its value (1 by default, 0.5 buys twice the cash),
   and losses on open shorts and on borrowed longs can't be spent (`_open_losses`). There is no
   margin call.
6. **Results** ([Backtest/results.py](Backtest/results.py)) - `build_trade_list` joins trades
   to portfolio weights and produces the final per-trade P&L DataFrame.
7. **Result** ([Backtest/results.py](Backtest/results.py)) - `run()` returns a frozen
   `BacktestResult` with `name`, `settings`, `trade_list`, `portfolio` (`equity_curve`, `value`,
   `avail_amount`, `fees`, `weights`, `close`), `runs_at` and `universe`. The strategy keeps no run state, so
   running it again gives a new result and leaves the old one as it was.
8. **Statistics** ([Backtest/statistics.py](Backtest/statistics.py)) - `result.statistics` is
   calculated from the trade list and the equity curve when first used: `summary` (All, Long,
   Short), `by_symbol`, `monthly`, `annual`, `monthly_table`, `drawdown`. `print(result.statistics)`
   shows the summary. Its `Benchmark` column buys the run's assets in equal parts on their first
   close and holds them (fractional shares, no costs), and `Excess CAGR` is All's CAGR
   minus the benchmark's; `statistics.benchmark` is its equity curve. `result.with_benchmark(prices)`
   gives the same statistics against one price Series, such as an index. Per-trade `MFE` and `MAE` are found in `_find_excursions`
   ([Backtest/processing.py](Backtest/processing.py)), because they need each asset's prices.

**Optimizer** ([Backtest/optimizer.py](Backtest/optimizer.py)) - `optimize(Strategy, reader,
{"fast": [5, 10], "pct_invest": [0.1, 0.2]}, settings=..., sort_by="Net profit", workers=None)`
runs every combination and returns one row per combination with the `summary["All"]` statistics.
A parameter is a `Settings` field (changed with `replace`) or an attribute the strategy class
sets, such as `fast = 5`, which `logic` reads as `self.fast`. The prices are read once; with
`workers` the runs go to a process pool, so the strategy class must be importable.
`universe=result.universe` gives every run the same universe, so it isn't scored again for each
combination; `universe_size` can't be a parameter then. `run_grid` is the same search as a generator, a result
as each combination finishes, which the web app uses.

### Writing a strategy

Override `logic(self, current_asset, cond)` and assign boolean Series to the `Cond` dataclass
([Backtest/processing.py](Backtest/processing.py)); nothing is returned. Optional hook:
`postprocessing(data, cond)` (runs right after `logic`, for stops/take-profits). `Cond` also
carries `apply_stop(C.BUY | C.SHORT, current_asset, stop_length, trail=False)`, which registers a
fixed or trailing stop. Stops are evaluated later, in `generate_trade_signals`, because they
depend on when the position was opened; they do not change `cond.sell` / `cond.cover`. A stop
fills on the bar that reaches it, at the stop price or at the open if the bar opens past it;
`sell_on`/`cover_on` and the exit delays don't apply to stops.
`apply_target(C.BUY | C.SHORT, current_asset, target_length)` registers a fixed profit target the
same way: it fills when price reaches it in favor of the position, at the target or at the open if
the bar opens past it. If a bar reaches a stop and a target and opens past neither, the stop fills.
An entry and its own exit on one bar are a trade if the entry fills at the open and the exit later;
otherwise the exit cancels the entry.
**Universe** (optional): `universe(self, current_asset)` returns a numeric or boolean Series
with the asset's dates. `run()` scores every asset with it first (`engine.score`, one read per
asset), then `select(scores)` picks the members on each date from all assets: boolean scores are
the members, numbers keep the `universe_size` (class attribute) highest, ties by name; for the
lowest, return the score negated. Each
asset's column is added to its prices as `C.IN_UNIVERSE` before `logic`, which decides what it
means, e.g. `cond.buy = cross & member`, `cond.sell = cross_down | ~member`. `result.universe`
holds the frame used; `run(reader, universe=frame)` takes a saved one or index members and skips
the scoring. The frame has dates as its index (DatetimeIndex), one column per asset named as the
reader names it (`"AAPL"`, the trade list's Symbol) and `bool` values with no NaN. Assets or bars
it lacks are not members, with a warning. Save with `result.universe.to_csv(path)`, read with
`pd.read_csv(path, index_col=0, parse_dates=True)` (parquet needs `pyarrow`, not installed).

`cond.rank` (optional numeric Series, highest first) decides which entries get cash first when
several assets enter on one bar; an entry that costs more than the cash left is skipped. Long-only and short-only are both fine - `Cond._combine()` fills
missing legs with `False`.

`cond.plot(name, series, pane="price", color=None)` draws a line on the chart page, over the candles or
in a pane of its own. Backtests ignore it.

Indicators ([Backtest/indicators.py](Backtest/indicators.py)) subclass `Indicator` and do their
work in `__call__`, so strategy code reads `sma5()` rather than `sma5`. They return a Series; `SMA` takes
one column name. Everything else comes from TA-Lib (`talib.RSI(current_asset["Close"], 14)`, see `StrategyRSI` in
[main.py](main.py)), whose functions take Series and return Series with the same dates. Keep our `SMA` and `ATR`:
the AmiBroker and MultiCharts comparisons use them, and TA-Lib's `ATR` starts a bar later. Don't use TA-Lib's
global settings (`set_unstable_period`), which worker processes don't get. Round two averages before comparing them
(`talib.SMA(close, 5).round(8)`): when they are equal, float noise decides which is higher and trades move by a day.
Our `SMA` rounds to 4 decimals. Many TA-Lib functions stay empty after
a gap in the prices, so `ReaderFactory.read_data` warns about gaps, once per process. Each condition set on `cond` must be a boolean Series with the asset's dates, or
`_processing` raises (`Cond._check`). Timeframe helpers
(`time_frame_set` / `time_frame_restore`) live in [Backtest/algos.py](Backtest/algos.py).

Column and trade-list names are centralized in [Backtest/constants.py](Backtest/constants.py) -
use `C.CLOSE`, `C.BUY`, `C.ENTRY_PRICE` etc. rather than string literals in new code (older
code still has literals).

### Settings

[Backtest/settings.py](Backtest/settings.py) is a frozen dataclass, one instance per run:
`Strategy("name", settings=Settings(...))`, default `Settings()`. It is checked when it is made,
and can't change afterwards; use `dataclasses.replace` for a variant. It reaches every step as
an argument: `rep.settings` in `processing.py`, `Portfolio(..., settings)`,
`build_trade_list(..., settings, ...)`, `_commission` / `_fill_price`, and as an argument of
`PandasEngine._processing`, which also sends it to Spark workers inside the pickled map function.
Nothing reads a global, so new code must pass it along too. A strategy subclass with its own
`__init__` must accept `**kwargs` and pass them to `super().__init__`.

Logging is not set up by `Backtest`: call `setup_log(folder)` from
[Backtest/log.py](Backtest/log.py) once in a script. Without it only warnings and errors show.

### Live trading

[auto_trading/automated_trading.py](auto_trading/automated_trading.py) composes `EWrapper` +
`EClient` into `IBApp`, which runs an IB scanner, streams historical bars into `self.data`,
then in `run_strategy` re-instantiates the strategy each cycle with `real_time=True` and
diffs the resulting open trades against live IB positions/orders to place market orders.
`real_time=True` routes data through `prepare_data()`, which aggregates intraday bars into
daily candles and drops the incomplete last bar when
`settings.use_complete_candles_only`. `auto_trading/mapping.json` maps `SYMBOL.CURRENCY` keys
to IB contract fields.

## Gotchas

- **`auto_trading` is stale** relative to the recent backtest refactor: it imports
  `DataReader` (now `ReaderFactory`) and reads `settings.account_number`,
  `settings.account_stop_use`, `settings.send_email` as module-level attributes that no longer
  exist on `Settings`. Expect to fix these before that module runs.
- **`Backtest/config.py` is gitignored** and must be created locally - it supplies
  `sender_email` / `receiver_email` / `password` for the email alerts in `auto_trading`.
- **Python 3.12+** is required by the pinned pandas 3.1.2 / numpy 2.5.5.
- Tests validate against Excel baselines under `Tests/AmiBroker/trades/{Long,Short,Both}` exported
  from AmiBroker-style results; `Tests/AmiBroker/trades/Unused` holds retired baselines. The price
  files they use are in `Tests/AmiBroker/data`. Any change to signal timing, fill price, or position
  sizing will show up as a full-trade-list diff printed by `compdf`.
