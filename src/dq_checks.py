import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Data quality checks, run after each layer. Every result is appended to the
# dq_results table first; then, if anything failed, the run stops with an error
# that names the failed checks.
import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src import config, gold, landing, silver

RESULT_SCHEMA = ("run_id string, layer string, check_name string, status string, "
                 "expected string, actual string, checked_at timestamp")


class DataQualityError(RuntimeError):
    """Raised when at least one check fails."""


def result(layer, name, expected, actual):
    return {"layer": layer, "check_name": name, "status": "PASS" if expected == actual else "FAIL",
            "expected": str(expected), "actual": str(actual)}


def between(df, column, start, end):
    if start:
        df = df.where(F.col(column) >= F.lit(start).cast("date"))
    if end:
        df = df.where(F.col(column) <= F.lit(end).cast("date"))
    return df


def rows_per_day(df, column="ingest_date"):
    return {str(r[column]): r["count"] for r in df.groupBy(column).count().collect()}


def check_bronze(spark, paths, start=None, end=None):
    """Every line that landed is in bronze, and every row can be traced back."""
    landed = {d: landing.scan_drop(paths, d)["rows"] for d in landing.list_drops(paths, start, end)}
    bronze = between(spark.read.parquet(str(paths.bronze)), "ingest_date", start, end)
    loaded = rows_per_day(bronze)
    untraced = bronze.where(F.col("_ingested_at").isNull() | F.col("_source_file").isNull()
                            | F.col("_batch_id").isNull()).count()
    return [
        result("bronze", "Rows equal landing rows", sum(landed.values()), sum(loaded.values())),
        result("bronze", "Days where the counts differ", 0,
               sum(landed.get(d, 0) != loaded.get(d, 0) for d in landed.keys() | loaded.keys())),
        result("bronze", "Rows missing lineage columns", 0, untraced),
    ]


def check_silver(spark, paths, start=None, end=None):
    """Bronze = silver + rejects, and silver is unique and complete."""
    bronze = rows_per_day(between(spark.read.parquet(str(paths.bronze)), "ingest_date", start, end))
    all_silver = spark.read.parquet(str(paths.silver))
    good = rows_per_day(between(all_silver, "ingest_date", start, end))
    bad = rows_per_day(between(silver.read_rejects(spark, paths), "ingest_date", start, end))

    # Uniqueness is checked over the whole table, whatever range was asked for.
    ids = all_silver.agg(F.count("trans_num").alias("n"), F.countDistinct("trans_num").alias("d")).first()
    nulls = all_silver.agg(*[F.count_if(F.col(c).isNull()).alias(c) for c in silver.KEY_COLUMNS]).first()
    return [
        result("silver", "Silver + rejects equal bronze", sum(bronze.values()), sum(good.values()) + sum(bad.values())),
        result("silver", "Days where the counts differ", 0,
               sum(bronze.get(d, 0) != good.get(d, 0) + bad.get(d, 0) for d in bronze.keys() | good.keys() | bad.keys())),
        result("silver", "Duplicate trans_num", 0, ids.n - ids.d),
        result("silver", "Nulls in key columns", 0, sum(nulls)),
    ]


def totals(df, transactions, amount, fraud):
    r = df.agg(transactions.alias("t"), F.sum(amount).alias("a"), F.sum(fraud).alias("f")).first()
    return f"{r.t or 0:,} txns, ${r.a or 0:,.2f}, {r.f or 0:,} fraud"


def check_gold(spark, paths, start=None, end=None):
    """Every gold table adds up to silver: transactions, amount and fraud count."""
    all_silver = spark.read.parquet(str(paths.silver)).select("txn_date", "amt", "is_fraud")
    count = F.count("*")
    in_scope = between(all_silver, "txn_date", start, end)
    daily = between(spark.read.parquet(str(paths.gold("daily_summary"))), "txn_date", start, end)
    checks = [
        result("gold", "daily_summary totals equal silver", totals(in_scope, count, "amt", "is_fraud"),
               totals(daily, F.sum("transactions"), "amount", "fraud_count")),
        result("gold", "daily_summary has one row per day",
               in_scope.select("txn_date").distinct().count(), daily.count()),
    ]
    expected = totals(all_silver, count, "amt", "is_fraud")
    for name in gold.ALL_HISTORY:
        table = spark.read.parquet(str(paths.gold(name)))
        amount = "spend" if name == "card_summary" else "amount"
        checks.append(result("gold", f"{name} totals equal silver", expected,
                             totals(table, F.sum("transactions"), amount, "fraud_count")))
    return checks


CHECKS = {"bronze": check_bronze, "silver": check_silver, "gold": check_gold}


def enforce(spark, paths, layer, run_id, start=None, end=None):
    """Run one layer's checks, store the results, and raise if any failed."""
    results = CHECKS[layer](spark, paths, start, end)
    now = datetime.now(timezone.utc)
    rows = [(run_id, r["layer"], r["check_name"], r["status"], r["expected"], r["actual"], now) for r in results]
    (config.small_frame(spark, rows, RESULT_SCHEMA).coalesce(1)
        .write.mode("append").parquet(str(paths.dq_results)))
    failed = [r for r in results if r["status"] == "FAIL"]
    if failed:
        detail = "; ".join(f"{r['check_name']} (expected {r['expected']}, got {r['actual']})" for r in failed)
        raise DataQualityError(f"{layer}: {len(failed)} of {len(results)} checks failed: {detail}")
    return results


def compact(value):
    """Shorter form for the results table; dq_results keeps the full text."""
    if value.isdigit():
        return f"{int(value):,}"
    return value.replace(" txns, ", " | ").replace(", ", " | ").replace(" fraud", "")


def report(spark, paths, run_id):
    rows = (spark.read.parquet(str(paths.dq_results)).where(F.col("run_id") == run_id)
            .orderBy("checked_at").collect())
    config.save_result("dq_results", "Data quality results (gold totals: transactions | amount | fraud)",
                       ["Layer", "Check", "Expected", "Actual", "Status"],
                       [[r.layer, r.check_name, compact(r.expected), compact(r.actual), r.status] for r in rows])


if __name__ == "__main__":
    argparse.ArgumentParser(description="Check all three layers.").parse_args()
    session, default_paths = config.get_spark("dq"), config.Paths()
    this_run = datetime.now(timezone.utc).strftime("dq_%Y%m%dT%H%M%S")
    try:
        for each_layer in CHECKS:
            enforce(session, default_paths, each_layer, this_run)
    finally:
        report(session, default_paths, this_run)
        session.stop()
