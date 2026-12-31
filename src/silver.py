import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Silver: typed, cleaned, one row per trans_num. Rows that break a rule go to
# silver_rejects with a reject_reason, so bronze always equals silver + rejects.
#
# Both tables are partitioned by ingest_date, like bronze. That keeps a batch
# traceable through the layers and lets a rerun replace exactly the days it loads.
import argparse
import shutil

from pyspark.sql import Window
from pyspark.sql import functions as F

from src import config

EARTH_RADIUS_KM = 6371.0
LINEAGE = ["_batch_id", "_source_file", "_ingested_at", "ingest_date"]
KEY_COLUMNS = ["trans_num", "cc_num", "txn_ts", "is_fraud"]
SILVER_COLUMNS = [
    "trans_num", "cc_num", "txn_ts", "txn_date", "txn_hour", "is_night",
    "merchant", "category", "amt", "is_fraud",
    "first", "last", "gender", "dob", "age", "job",
    "street", "city", "state", "zip", "city_pop",
    "lat", "long", "merch_lat", "merch_long", "distance_km", "unix_time",
    *LINEAGE,
]


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km between two points given in degrees."""
    half_dlat = F.radians(lat2 - lat1) * 0.5
    half_dlon = F.radians(lon2 - lon1) * 0.5
    a = F.sin(half_dlat) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(half_dlon) ** 2
    # Rounding can push a just past 1 for opposite points, and asin(>1) is NaN.
    return F.lit(2 * EARTH_RADIUS_KM) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def add_typed_columns(bronze):
    """Parsed copies of the raw fields, prefixed t_. Unparseable text becomes null."""
    def text(name):
        value = F.trim(F.col(name))
        return F.when(value != "", value)

    typed = {
        "t_trans_num": text("trans_num"),
        "t_cc_num": text("cc_num"),
        "t_txn_ts": F.try_to_timestamp(F.col("trans_date_trans_time"), F.lit("yyyy-MM-dd HH:mm:ss")),
        "t_amt": F.col("amt").try_cast("decimal(12,2)"),
        "t_is_fraud": F.col("is_fraud").try_cast("int"),
        "t_dob": F.col("dob").try_cast("date"),
        "t_city_pop": F.col("city_pop").try_cast("int"),
        "t_unix_time": F.col("unix_time").try_cast("bigint"),
        **{f"t_{c}": F.col(c).try_cast("double") for c in ("lat", "long", "merch_lat", "merch_long")},
    }
    return bronze.withColumns(typed)


def rule_reason():
    """First rule a row breaks, or null when it passes them all."""
    def off_map(name, limit):
        value = F.col(name)
        return value.isNull() | F.isnan(value) | (F.abs(value) > limit)

    null_key = (F.col("t_trans_num").isNull() | F.col("t_cc_num").isNull()
                | F.col("t_txn_ts").isNull() | F.col("t_is_fraud").isNull())
    bad_coordinates = (off_map("t_lat", 90) | off_map("t_merch_lat", 90)
                       | off_map("t_long", 180) | off_map("t_merch_long", 180))
    return (
        F.when(null_key, "null_key")
        .when(F.col("t_amt").isNull() | (F.col("t_amt") <= 0), "invalid_amount")
        .when(bad_coordinates, "bad_coordinates")
        # A drop cannot contain a transaction from after the day it was delivered.
        # Comparing with the drop date, not today's clock, keeps reruns repeatable.
        .when(F.to_date("t_txn_ts") > F.col("ingest_date"), "future_date")
    )


def classify(bronze, loaded_ids=None):
    """Bronze rows plus typed columns and reject_reason (null means the row is good).

    loaded_ids holds trans_num values already in silver from other batches.
    """
    df = add_typed_columns(bronze).withColumn("_rule", rule_reason())
    # Number only the rows that passed, so a broken copy never beats a good one.
    order = Window.partitionBy("t_trans_num", F.col("_rule").isNull()).orderBy("ingest_date", "_source_file", "unix_time")
    df = df.withColumn("_copy", F.row_number().over(order))
    if loaded_ids is None:
        df = df.withColumn("_loaded", F.lit(False))
    else:
        clash = (loaded_ids.join(df.select(F.col("t_trans_num").alias("trans_num")), "trans_num", "left_semi")
                 .distinct().select(F.col("trans_num").alias("_seen_id")))
        df = (df.join(clash, F.col("t_trans_num") == F.col("_seen_id"), "left")
                .withColumn("_loaded", F.col("_seen_id").isNotNull()).drop("_seen_id"))
    duplicate = F.when(F.col("_loaded") | (F.col("_copy") > 1), "duplicate_trans_num")
    return df.withColumn("reject_reason", F.coalesce("_rule", duplicate)).drop("_rule", "_copy", "_loaded")


def to_silver(classified):
    """Good rows in their final shape. _c0 (the source row number) is left behind."""
    txn_date = F.to_date("t_txn_ts")
    hour = F.hour("t_txn_ts")
    return classified.where(F.col("reject_reason").isNull()).select(
        F.col("t_trans_num").alias("trans_num"),
        F.col("t_cc_num").alias("cc_num"),
        F.col("t_txn_ts").alias("txn_ts"),
        txn_date.alias("txn_date"),
        hour.alias("txn_hour"),
        ((hour >= 22) | (hour <= 3)).alias("is_night"),
        F.regexp_replace("merchant", r"^fraud_", "").alias("merchant"),
        "category",
        F.col("t_amt").alias("amt"),
        F.col("t_is_fraud").alias("is_fraud"),
        "first", "last", "gender",
        F.col("t_dob").alias("dob"),
        # Full years at the time of the transaction, not today.
        F.floor(F.try_divide(F.months_between(txn_date, "t_dob"), F.lit(12))).cast("int").alias("age"),
        "job", "street", "city", "state", "zip",
        F.col("t_city_pop").alias("city_pop"),
        F.col("t_lat").alias("lat"),
        F.col("t_long").alias("long"),
        F.col("t_merch_lat").alias("merch_lat"),
        F.col("t_merch_long").alias("merch_long"),
        F.round(haversine_km(F.col("t_lat"), F.col("t_long"), F.col("t_merch_lat"), F.col("t_merch_long")), 3)
         .alias("distance_km"),
        F.col("t_unix_time").alias("unix_time"),
        *LINEAGE,
    ).select(*SILVER_COLUMNS)


def to_rejects(classified):
    """Bad rows exactly as they arrived, plus the reason."""
    return classified.where(F.col("reject_reason").isNotNull()).select(*config.RAW_COLUMNS, "reject_reason", *LINEAGE)


def run(spark, paths, start=None, end=None, force=False):
    checkpoint = config.read_checkpoint(paths)
    pending = config.pending_dates(checkpoint, "bronze", "silver", start, end, force)
    summary = {"available": len(config.in_range(checkpoint["bronze"], start, end)),
               "processed": len(pending), "rows": 0, "rejects": 0}
    if not pending:
        return summary

    dates = [F.lit(d).cast("date") for d in pending]
    bronze = spark.read.parquet(str(paths.bronze)).where(F.col("ingest_date").isin(dates))
    loaded_ids = None
    if set(checkpoint["silver"]) - set(pending):
        loaded_ids = (spark.read.parquet(str(paths.silver))
                      .where(~F.col("ingest_date").isin(dates)).select("trans_num"))

    # Good and bad rows both come from this one staged result, so the
    # deduplication runs once and nothing has to be held in memory.
    shutil.rmtree(paths.staging, ignore_errors=True)
    (classify(bronze, loaded_ids).repartition(16, "ingest_date")
        .write.mode("overwrite").parquet(str(paths.staging)))
    staged = spark.read.parquet(str(paths.staging))

    counts = {str(r.ingest_date): (r.good, r.bad) for r in staged.groupBy("ingest_date").agg(
        F.count_if(F.col("reject_reason").isNull()).alias("good"),
        F.count_if(F.col("reject_reason").isNotNull()).alias("bad")).collect()}
    good_days = [d for d in pending if counts.get(d, (0, 0))[0]]
    bad_days = [d for d in pending if counts.get(d, (0, 0))[1]]
    config.overwrite_partitions(to_silver(staged), paths.silver, "ingest_date", pending, good_days)
    config.overwrite_partitions(to_rejects(staged), paths.rejects, "ingest_date", pending, bad_days)
    shutil.rmtree(paths.staging, ignore_errors=True)

    version = config.new_version()
    for d in pending:
        good, bad = counts.get(d, (0, 0))
        checkpoint["silver"][d] = {"source_version": checkpoint["bronze"][d]["version"], "version": version,
                                   "rows": good, "rejects": bad}
    config.write_checkpoint(paths, checkpoint)
    summary["rows"] = sum(g for g, _ in counts.values())
    summary["rejects"] = sum(b for _, b in counts.values())
    return summary


def read_rejects(spark, paths):
    """silver_rejects, or an empty frame of the right shape when nothing was rejected."""
    if config.has_data(paths.rejects):
        return spark.read.parquet(str(paths.rejects))
    columns = ", ".join(f"{c} string" for c in config.RAW_COLUMNS + ["reject_reason", "_batch_id", "_source_file"])
    return config.small_frame(spark, [], f"{columns}, _ingested_at timestamp, ingest_date date")


def report(spark, paths):
    silver = spark.read.parquet(str(paths.silver))
    s = silver.agg(
        F.count("*").alias("rows"), F.countDistinct("trans_num").alias("ids"), F.countDistinct("cc_num").alias("cards"),
        F.countDistinct("merchant").alias("merchants"),
        F.count_if(F.col("merchant").startswith("fraud_")).alias("prefixed"),
        F.min("txn_date").alias("first"), F.max("txn_date").alias("last"),
        F.count_if("is_night").alias("night"), F.min("age").alias("youngest"), F.max("age").alias("oldest"),
        F.expr("percentile_approx(distance_km, 0.5)").alias("mid_km"), F.max("distance_km").alias("max_km"),
        F.sum("amt").alias("amount"), F.sum("is_fraud").alias("fraud"),
    ).first()
    bronze_rows = spark.read.parquet(str(paths.bronze)).count()
    reasons = {r.reject_reason: r["count"] for r in read_rejects(spark, paths).groupBy("reject_reason").count().collect()}
    config.save_result("silver_summary", "Silver: typed, cleaned and deduplicated", ["Measure", "Value"], [
        ["Rows in", f"{bronze_rows:,}"],
        ["Rows kept", f"{s.rows:,}"],
        ["Rows rejected", f"{sum(reasons.values()):,}"],
        ["Distinct trans_num", f"{s.ids:,}"],
        ["Cards", f"{s.cards:,}"],
        ["Merchants", f"{s.merchants:,}"],
        ["Merchants still prefixed fraud_", f"{s.prefixed:,}"],
        ["Date range", f"{s['first']} to {s['last']}"],
        ["Night transactions (22:00 to 03:59)", f"{s.night:,}"],
        ["Age range at transaction", f"{s.youngest} to {s.oldest}"],
        ["Distance to merchant, median / max", f"{s.mid_km:.1f} km / {s.max_km:.1f} km"],
        ["Total amount", f"${s.amount:,.2f}"],
        ["Fraud transactions", f"{s.fraud:,}"],
    ])
    rules = [
        ("null_key", "trans_num, cc_num, timestamp or is_fraud is missing or unreadable"),
        ("invalid_amount", "amount is missing, unreadable, zero or negative"),
        ("bad_coordinates", "a latitude or longitude is missing or off the map"),
        ("future_date", "dated after the drop that delivered it"),
        ("duplicate_trans_num", "trans_num already loaded"),
    ]
    config.save_result("silver_rejects", "Rows rejected by each silver rule", ["Reject reason", "Applies when", "Rows"],
                       [[name, meaning, f"{reasons.get(name, 0):,}"] for name, meaning in rules])


if __name__ == "__main__":
    argparse.ArgumentParser(description="Clean all new bronze batches into silver.").parse_args()
    session, default_paths = config.get_spark("silver"), config.Paths()
    print(run(session, default_paths), flush=True)
    report(session, default_paths)
    session.stop()
