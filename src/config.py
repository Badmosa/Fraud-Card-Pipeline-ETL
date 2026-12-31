import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Shared by every step: paths, the Spark session, the raw schema, the checkpoint
# file, partition overwrite, logging and the small result tables behind images/.
import json
import logging
import shutil
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

ROOT = Path(__file__).resolve().parent.parent
SOURCE_DIR = Path.home() / "card-fraud-transactions" / "data"
SOURCE_FILES = ["fraudTrain.csv", "fraudTest.csv"]
RESULTS_DIR = ROOT / "output" / "results"


@dataclass(frozen=True)
class Paths:
    """Where one copy of the pipeline lives. Tests and benchmarks use their own."""
    landing: Path = ROOT / "data" / "landing"
    output: Path = ROOT / "output"

    @property
    def bronze(self):
        return self.output / "bronze" / "transactions"

    @property
    def silver(self):
        return self.output / "silver" / "transactions"

    @property
    def rejects(self):
        return self.output / "silver" / "silver_rejects"

    @property
    def staging(self):
        return self.output / "_staging" / "silver"

    @property
    def dq_results(self):
        return self.output / "dq" / "dq_results"

    @property
    def checkpoint(self):
        return self.output / "_checkpoint" / "batches.json"

    def gold(self, table):
        return self.output / "gold" / table


# The first CSV column has no name in the source file; Spark calls it _c0.
RAW_COLUMNS = [
    "_c0", "trans_date_trans_time", "cc_num", "merchant", "category", "amt",
    "first", "last", "gender", "street", "city", "state", "zip", "lat", "long",
    "city_pop", "job", "dob", "trans_num", "unix_time", "merch_lat",
    "merch_long", "is_fraud",
]
# Bronze keeps every field as text so a malformed value survives to be rejected
# in silver, instead of turning into a null on the way in.
RAW_SCHEMA = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])


def get_spark(app_name="card-pipeline"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        # Fixed, so dates and hours are the same on every machine.
        .config("spark.sql.session.timeZone", "UTC")
        # Hadoop on Windows starts winutils.exe for every file it creates. Skipping the
        # .crc sidecar files cut the time to write 60 partitions from about 50s to 27s.
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def get_logger(log_file=None):
    logger = logging.getLogger("card-pipeline")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    formatter = logging.Formatter("%(asctime)s | %(levelname)-5s | %(message)s", "%Y-%m-%d %H:%M:%S")
    if not logger.handlers:
        console = logging.StreamHandler(sys.stdout)
        console.setFormatter(formatter)
        logger.addHandler(console)
    if log_file:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_file, encoding="utf-8")
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


def small_frame(spark, rows, schema):
    """A DataFrame from a few Python rows, built inside the JVM.

    spark.createDataFrame(list) starts Python worker processes. On a laptop short
    of memory they can time out, and nothing else in this pipeline needs them.
    """
    schema = StructType.fromDDL(schema) if isinstance(schema, str) else schema
    if not rows:
        return spark.range(0).select(*[F.lit(None).cast(f.dataType).alias(f.name) for f in schema])
    structs = [F.struct(*[F.lit(v).cast(f.dataType).alias(f.name) for v, f in zip(row, schema)]) for row in rows]
    return spark.range(1).select(F.explode(F.array(*structs)).alias("r")).select("r.*")


# ---------------------------------------------------------------- checkpoint

def new_version():
    """Stamp for one load of one batch. Downstream layers compare it to spot changes."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def read_checkpoint(paths):
    if paths.checkpoint.exists():
        return json.loads(paths.checkpoint.read_text(encoding="utf-8"))
    return {"bronze": {}, "silver": {}, "gold": {}}


def write_checkpoint(paths, checkpoint):
    """Write to a temp file and swap it in, so a crash cannot leave half a checkpoint."""
    paths.checkpoint.parent.mkdir(parents=True, exist_ok=True)
    tmp = paths.checkpoint.with_suffix(".tmp")
    tmp.write_text(json.dumps(checkpoint, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(tmp, paths.checkpoint)


def in_range(dates, start=None, end=None):
    return sorted(d for d in dates if (not start or d >= start) and (not end or d <= end))


def pending_dates(checkpoint, upstream, layer, start=None, end=None, force=False):
    """Dates whose upstream batch is new, or was reloaded since this layer last ran."""
    done = checkpoint[layer]
    return [
        d for d in in_range(checkpoint[upstream], start, end)
        if force or done.get(d, {}).get("source_version") != checkpoint[upstream][d]["version"]
    ]


# ------------------------------------------------------------------- storage

def overwrite_partitions(df, path, partition_col, dates, written_dates):
    """Replace only the partitions in `dates`; every other partition is left alone.

    Spark's dynamic overwrite skips a date that has no rows this time, which would
    leave the old rows behind, so those partitions are removed by hand.
    """
    (df.write.mode("overwrite")
       .option("partitionOverwriteMode", "dynamic")
       .partitionBy(partition_col)
       .parquet(str(path)))
    for d in set(dates) - set(written_dates):
        shutil.rmtree(Path(path) / f"{partition_col}={d}", ignore_errors=True)


def has_data(path):
    return Path(path).exists() and next(Path(path).rglob("*.parquet"), None) is not None


def folder_stats(path):
    files = list(Path(path).rglob("*.parquet")) if Path(path).exists() else []
    return len(files), sum(f.stat().st_size for f in files)


# ------------------------------------------------------------------- results

def save_result(name, title, columns, rows):
    """Print a small table and save it as JSON; src/table_image.py draws it."""
    rows = [["" if v is None else str(v) for v in row] for row in rows]
    cells = [list(columns)] + rows
    widths = [max(len(r[i]) for r in cells) for i in range(len(columns))]
    print(f"\n=== {title} ===")
    for r in cells:
        print("  ".join(v.ljust(w) for v, w in zip(r, widths)))
    print(flush=True)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / f"{name}.json").write_text(
        json.dumps({"title": title, "columns": list(columns), "rows": rows}, indent=1),
        encoding="utf-8")
