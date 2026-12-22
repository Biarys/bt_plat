class Settings:
    # run options
    read_from = "csvFiles"
    read_from_csv_path = ""
    log_folder = "LOGS"
    log_name = "test.log"
    save_temp_parquet = "parq/temp"

    # simulation options
    start_amount = 10000

    # which col to use for calc buy/sell price
    buy_on = "Close"
    sell_on = "Close"
    short_on = "Close"
    cover_on = "Close"

    # number of bars to delay entry/exit
    buy_delay = 0
    sell_delay = 0
    short_delay = 0
    cover_delay = 0

    pct_invest = 0.1
    round_to_decimals = 0

    position_size_type = "pct"
    position_size_value = 0.1 # placeholder, will be used for "share" or "amount"

    # commission per order, charged on every entry and every exit:
    # max(commission_min, shares * commission_per_share + order value * commission_pct)
    # for a fixed amount per order, set only commission_min
    commission_per_share = 0
    commission_pct = 0 # 0.001 is 0.1%
    commission_min = 0

    # slippage and spread make every fill worse, stops included: buys and covers pay more,
    # sells and shorts get less. Slippage is paid in full on each fill, spread is the whole
    # bid-ask width, so each fill pays half of it. Both can be in price units (0.01 is a cent,
    # 0.0001 a pip) and as a share of the price (0.001 is 0.1%), and are added together.
    # Positions are still valued at the close
    slippage = 0
    slippage_pct = 0
    spread = 0
    spread_pct = 0

    generate_ranks = False
    rank_file_name = "rank.csv"
    order_ranks_desc = False

    path_to_mapping = r"auto_trading/mapping.json"

    backtest_engine = "pandas"
    use_complete_candles_only = True
