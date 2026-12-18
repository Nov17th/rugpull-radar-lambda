"""Local Spark session and helpers for the tests (local[2], small memory, no cluster)."""
import os
import shutil
import tempfile

from pyspark.sql import SparkSession

_spark = None


def spark() -> SparkSession:
    global _spark
    if _spark is None:
        _spark = (SparkSession.builder.master("local[2]").appName("tests")
                  .config("spark.driver.memory", "768m").config("spark.sql.shuffle.partitions", "2")
                  .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


class TempDir:
    def __enter__(self):
        self.path = tempfile.mkdtemp(prefix="rr_test_")
        return self.path

    def __exit__(self, *a):
        shutil.rmtree(self.path, ignore_errors=True)


TRADE_COLS = ["mint", "wallet", "ts", "slot", "tx_index", "offset_s", "is_buy", "sol", "real_sol"]
TRADE_DDL = ("mint string, wallet string, ts long, slot long, tx_index long, offset_s long, is_buy boolean, "
             "sol double, real_sol double")


def write_trade_file(path_dir: str, name: str, rows: list[tuple]) -> None:
    """Write rows (in this order) as one parquet file <name>.parquet, like a source trade file."""
    df = spark().createDataFrame(rows, TRADE_DDL).coalesce(1)
    tmp = os.path.join(path_dir, f"_{name}")
    df.write.mode("overwrite").parquet(tmp)
    part = [f for f in os.listdir(tmp) if f.endswith(".parquet")][0]
    shutil.move(os.path.join(tmp, part), os.path.join(path_dir, f"{name}.parquet"))
    shutil.rmtree(tmp)
