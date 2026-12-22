from dataclasses import dataclass

from Backtest import constants as C

PRICE_COLUMNS = (C.OPEN, C.HIGH, C.LOW, C.CLOSE)
POSITION_SIZE_TYPES = ("pct", "share", "amount", "custom")
ENGINES = ("pandas", "spark")


@dataclass(frozen=True)
class Settings:
    """
    Options for one run. Pass them to the strategy: Strategy("name", settings=Settings(...)).
    They can't be changed afterwards. For a variant use dataclasses.replace(settings, field=value).
    """
    start_amount: float = 10000

    # which col to use for calc buy/sell price
    buy_on: str = C.CLOSE
    sell_on: str = C.CLOSE
    short_on: str = C.CLOSE
    cover_on: str = C.CLOSE

    # number of bars to delay entry/exit
    buy_delay: int = 0
    sell_delay: int = 0
    short_delay: int = 0
    cover_delay: int = 0

    pct_invest: float = 0.1
    # share of an entry's value paid in cash, the rest is borrowed. 0.5 buys twice the cash.
    # Shorts set aside the same share of their value. There is no margin call
    margin: float = 1.0
    round_to_decimals: int = 0

    position_size_type: str = "pct"
    position_size_value: float = 0.1 # used for "share" or "amount"

    # commission per order, charged on every entry and every exit:
    # max(commission_min, shares * commission_per_share + order value * commission_pct)
    # for a fixed amount per order, set only commission_min
    commission_per_share: float = 0
    commission_pct: float = 0 # 0.001 is 0.1%
    commission_min: float = 0

    # slippage and spread make every fill worse, stops included: buys and covers pay more,
    # sells and shorts get less. Slippage is paid in full on each fill, spread is the whole
    # bid-ask width, so each fill pays half of it. Both can be in price units (0.01 is a cent,
    # 0.0001 a pip) and as a share of the price (0.001 is 0.1%), and are added together.
    # Positions are still valued at the close
    slippage: float = 0
    slippage_pct: float = 0
    spread: float = 0
    spread_pct: float = 0

    backtest_engine: str = "pandas"
    # live trading: drop the last bar if it isn't finished yet
    use_complete_candles_only: bool = True

    def __post_init__(self):
        for side in ("buy", "sell", "short", "cover"):
            column, delay = getattr(self, f"{side}_on"), getattr(self, f"{side}_delay")
            if column not in PRICE_COLUMNS:
                raise ValueError(f"{side}_on must be one of {PRICE_COLUMNS}, got {column!r}")
            if not isinstance(delay, int) or delay < 0:
                raise ValueError(f"{side}_delay must be a whole number of bars, 0 or more, got {delay!r}")
        if self.position_size_type not in POSITION_SIZE_TYPES:
            raise ValueError(
                f"position_size_type must be one of {POSITION_SIZE_TYPES}, got {self.position_size_type!r}")
        if self.backtest_engine.lower() not in ENGINES:
            raise ValueError(f"backtest_engine must be one of {ENGINES}, got {self.backtest_engine!r}")
        if not 0 < self.margin <= 1:
            raise ValueError(f"margin must be above 0 and at most 1, got {self.margin!r}")
        if self.start_amount <= 0:
            raise ValueError(f"start_amount must be above 0, got {self.start_amount!r}")
        for name in ("commission_per_share", "commission_pct", "commission_min",
                     "slippage", "slippage_pct", "spread", "spread_pct"):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} can't be negative, got {getattr(self, name)!r}")
