# powershell -ExecutionPolicy Bypass -File Middleware\start_flask.ps1
# Starts the web app for working on the app itself: it restarts when Middleware or Backtest change.
# Not for main.py: the chart follows strategies without a restart, which would stop running backtests
Set-Location (Split-Path $PSScriptRoot)
uv run flask --app Middleware run --debug --exclude-patterns "*main.py"