from abc import ABC, abstractmethod
import logging
import pandas as pd

from Backtest.settings import Settings
from Backtest.processing import Repeater, Cond, SingleAssetResult, generate_trade_signals, match_trans_prices, match_entry_ranks, generate_trades
from Backtest.utils import _find_df, _prep_and_agg_custom_stops
from Backtest import constants as C


logger = logging.getLogger(__name__)
# per-asset results that are joined side by side, one column per asset
_COLUMNS = ["buy_price", "sell_price", "short_price", "cover_price", "late_exit",
            "price_fluctuation_dollar", "close", "entry_rank"]
# only set for some strategies, so they can be empty
_OPTIONAL_COLUMNS = ["stop_length", "custom_stop"]


def _aggregate_results(results):
    """
    Joins the SingleAssetResults of all assets: a frame per field with one column per asset,
    indexed by date, and the trades of all assets one below the other. Each field is joined
    once, because joining in a loop copies everything again on every asset.
    """
    def join(parts, axis=1):
        if not parts:
            return pd.DataFrame()
        return pd.concat(parts, axis=axis, sort=True) if axis == 1 else pd.concat(parts)

    joined = {field: join([getattr(res, field) for res in results]) for field in _COLUMNS}
    for field in _OPTIONAL_COLUMNS:
        joined[field] = join([getattr(res, field) for res in results if not getattr(res, field).empty])
    joined["trades"] = join([res.trades for res in results], axis=0)
    return joined


class Engine(ABC):
    """
    Result of run is to process data for individual assets and save them into common aggregate classes
    """
    def __init__(self, backtest_instance):
        self.bt = backtest_instance
        logger.info(f"{self.__class__.__name__} initialized from engine.")

    @abstractmethod
    def run(self, data):
        pass

class PandasEngine(Engine):
    def run(self, data):
        """
        Runs the backtest logic over all assets in data and aggregates results.
        Returns a dictionary containing the aggregated metrics.
        """
        try:
            logger.info("Running backtest with PandasEngine.")
            results = []
            for name in data.keys:
                logger.info(f"Processing {name} with PandasEngine.")
                _current_asset_tuple = data.read_data(name)
                res = PandasEngine._processing(_current_asset_tuple, self.bt.logic, self.bt.postprocessing, self.bt.custom_stop_size, self.bt.stop_length)
                results.append(res)
                
            return _aggregate_results(results)
        except Exception as e:
            logger.exception(f"Error in PandasEngine run: {e}")
            raise

    @staticmethod
    def _processing(data, logic_func, postprocessing_func, custom_stop_size=None, stop_length=pd.DataFrame()): #for single asset
        """
        Pure function:
        Loop through files -> Generate signals -> Find transaction prices -> Match buys and sells
        Returns a SingleAssetResult containing all generated data for the asset.
        """
        name = data[0]
        current_asset = data[1]
        logger.debug(f"Generating signals for {name}.")
        try:
            # 1. Run pure strategy logic
            local_cond = Cond()
            logic_func(current_asset, local_cond)

            # Allow postprocessing to modify these conditions if needed
            postprocessing_func(current_asset, local_cond)
            
            local_cond.buy.name, local_cond.sell.name, local_cond.short.name, local_cond.cover.name = [C.BUY, C.SELL, C.SHORT, C.COVER]
            local_cond._combine() # combine all conds into all
            ################################

            rep = Repeater(current_asset, name, local_cond.all_, local_cond.stops, local_cond.targets)

            # find trade_signals and trans_prices for an asset
            all_merged, bar_exits = generate_trade_signals(rep)
            trans_prices_dict = match_trans_prices(rep, all_merged, bar_exits)
            trades_dict = generate_trades(rep, all_merged, trans_prices_dict, bar_exits)

            res = SingleAssetResult(
                name=name,
                buy_price=trans_prices_dict["buy_price"],
                sell_price=trans_prices_dict["sell_price"],
                short_price=trans_prices_dict["short_price"],
                cover_price=trans_prices_dict["cover_price"],
                late_exit=trans_prices_dict["late_exit"],
                price_fluctuation_dollar=trades_dict["price_fluctuation_dollar"],
                close=current_asset[C.CLOSE].rename(name),
                trades=trades_dict["trades"],
                stop_length=stop_length,
                entry_rank=match_entry_ranks(rep, local_cond.rank, trans_prices_dict)
            )

            if Settings.position_size_type == "custom":
                 res.custom_stop = _prep_and_agg_custom_stops(pd.DataFrame(), custom_stop_size, name)
            
            return res
        except Exception as e:
            logger.exception(f"Error in PandasEngine _processing for {name}: {e}")
            raise

class SparkEngine(Engine):
    def run(self, data):
        """
        Runs the backtest logic over all assets in data using PySpark.
        Distributes data using RDDs to reuse the pure `_processing` function.
        """
        from pyspark.sql import SparkSession
        
        try:
            logger.info("Initializing SparkSession.")
            spark = SparkSession.builder \
                .appName(f"BacktestEngine_{self.bt.name}") \
                .getOrCreate()
            sc = spark.sparkContext
            
            # Since preprocessing might need to break, execute it on driver
            logger.info("Distributing Backtest task over Spark cluster.")
            
            # Distribute keys to cluster.
            keys_rdd = sc.parallelize(data.keys)
            
            # Define a mapper function that encapsulates reading and processing
            # Extract functions before mapping so worker doesn't try to serialize the whole `self.bt` object
            logic_func = self.bt.logic
            postprocessing_func = self.bt.postprocessing
            custom_size = self.bt.custom_stop_size
            stop_len = self.bt.stop_length
            # workers are separate processes that import Settings with its default values
            settings = {k: v for k, v in vars(Settings).items() if not k.startswith("__")}

            def map_logic(name):
                # all of them every time, because a worker can be reused by a later run
                for key, value in settings.items():
                    setattr(Settings, key, value)

                # We do the read locally on the worker
                _current_asset_tuple = data.read_data(name)
                return PandasEngine._processing(
                    _current_asset_tuple,
                    logic_func,
                    postprocessing_func,
                    custom_size,
                    stop_len
                )
            
            # Execute on cluster
            results = keys_rdd.map(map_logic).collect()
            
            logger.info("Aggregating Spark results on driver.")
            return _aggregate_results(results)

        except Exception as e:
            logger.exception(f"Error in SparkEngine run: {e}")
            raise