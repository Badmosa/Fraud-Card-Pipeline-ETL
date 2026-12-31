import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Gold: the tables people query, built only from silver.
#   daily_summary     one row per day, partitioned by txn_date, only affected days replaced
#   category_summary  \
#   card_summary       > totals over all history, rebuilt from silver when anything changed
#   merchant_summary  /
import argparse

from pyspark.sql import functions as F

from src import config


def measures():
    """The figures every gold table shares."""
    return [
        F.count("*").alias("transactions"),
        F.sum("amt").alias("amount"),
        F.sum("is_fraud").alias("fraud_count"),
    ]


def with_fraud_rate(df):
    """Fraud as a percentage of transactions. try_divide gives null, not an error, on zero."""
    return df.withColumn("fraud_rate_pct", F.round(F.try_divide(F.col("fraud_count") * 100, F.col("transactions")), 4))


def with_avg_ticket(df, amount="amount"):
    return df.withColumn("avg_ticket", F.round(F.try_divide(F.col(amount), F.col("transactions")), 2))


def daily_summary(silver):
    return with_fraud_rate(silver.groupBy("txn_date").agg(*measures()))


def category_summary(silver):
    return with_avg_ticket(with_fraud_rate(silver.groupBy("category").agg(*measures())))


def card_summary(silver):
    cards = silver.groupBy("cc_num").agg(*measures(), F.countDistinct("txn_date").alias("active_days"))
    return with_avg_ticket(cards.withColumnRenamed("amount", "spend"), "spend")


def merchant_summary(silver):
    return with_avg_ticket(with_fraud_rate(silver.groupBy("merchant").agg(*measures())))


# Table name -> (builder, the only silver columns it needs)
ALL_HISTORY = {
    "category_summary": (category_summary, ["category", "amt", "is_fraud"]),
    "card_summary": (card_summary, ["cc_num", "txn_date", "amt", "is_fraud"]),
    "merchant_summary": (merchant_summary, ["merchant", "amt", "is_fraud"]),
}
TABLES = ["daily_summary", *ALL_HISTORY]


def refresh_daily(spark, paths, pending):
    """Rebuild daily_summary for the transaction dates touched by the pending batches."""
    silver = spark.read.parquet(str(paths.silver)).select("ingest_date", "txn_date", "amt", "is_fraud")
    batches = [F.lit(d).cast("date") for d in pending]
    touched = {str(r.txn_date) for r in
               silver.where(F.col("ingest_date").isin(batches)).select("txn_date").distinct().collect()}
    # A batch that lost all its rows on reload still needs its old summary row removed.
    affected = sorted(touched | set(pending))
    rows = (silver
            # Silver never holds a transaction dated after its drop, so older partitions can be skipped.
            .where(F.col("ingest_date") >= F.lit(affected[0]).cast("date"))
            .where(F.col("txn_date").isin([F.lit(d).cast("date") for d in affected])))
    remaining = [str(r.txn_date) for r in rows.select("txn_date").distinct().collect()]
    config.overwrite_partitions(daily_summary(rows), paths.gold("daily_summary"), "txn_date", affected, remaining)
    return len(remaining)


def run(spark, paths, start=None, end=None, force=False):
    checkpoint = config.read_checkpoint(paths)
    pending = config.pending_dates(checkpoint, "silver", "gold", start, end, force)
    summary = {"available": len(config.in_range(checkpoint["silver"], start, end)), "processed": len(pending), "rows": 0}
    if not pending:
        return summary

    summary["rows"] = refresh_daily(spark, paths, pending)
    for name, (build, columns) in ALL_HISTORY.items():
        silver = spark.read.parquet(str(paths.silver)).select(*columns)
        build(silver).coalesce(1).write.mode("overwrite").parquet(str(paths.gold(name)))
        summary["rows"] += spark.read.parquet(str(paths.gold(name))).count()

    version = config.new_version()
    for d in pending:
        checkpoint["gold"][d] = {"source_version": checkpoint["silver"][d]["version"], "version": version}
    config.write_checkpoint(paths, checkpoint)
    return summary


def masked(card):
    """Last four digits only. The numbers are synthetic, but the habit is worth keeping."""
    return f"**** {card[-4:]}"


def report(spark, paths):
    gold = {name: spark.read.parquet(str(paths.gold(name))) for name in TABLES}
    total_columns = {"card_summary": "spend"}
    rows = []
    for name, df in gold.items():
        t = df.agg(F.count("*").alias("n"), F.sum("transactions").alias("txns"),
                   F.sum(total_columns.get(name, "amount")).alias("amount"), F.sum("fraud_count").alias("fraud")).first()
        rows.append([name, f"{t.n:,}", f"{t.txns:,}", f"{t.amount:,.2f}", f"{t.fraud:,}"])
    config.save_result("gold_tables", "Gold: four tables, one set of totals",
                       ["Table", "Rows", "Transactions", "Amount ($)", "Fraud"], rows)

    config.save_result("gold_daily", "daily_summary: the five busiest days",
                       ["Date", "Transactions", "Amount ($)", "Fraud", "Fraud rate"],
                       [[r.txn_date, f"{r.transactions:,}", f"{r.amount:,.2f}", r.fraud_count, f"{r.fraud_rate_pct:.2f}%"]
                        for r in gold["daily_summary"].orderBy(F.desc("transactions"), "txn_date").limit(5).collect()])
    config.save_result("gold_category", "category_summary: ranked by fraud rate",
                       ["Category", "Transactions", "Amount ($)", "Avg ticket ($)", "Fraud", "Fraud rate"],
                       [[r.category, f"{r.transactions:,}", f"{r.amount:,.2f}", f"{r.avg_ticket:,.2f}",
                         f"{r.fraud_count:,}", f"{r.fraud_rate_pct:.2f}%"]
                        for r in gold["category_summary"].orderBy(F.desc("fraud_rate_pct")).collect()])
    config.save_result("gold_card", "card_summary: the five highest-spending cards",
                       ["Card", "Transactions", "Spend ($)", "Avg ticket ($)", "Fraud", "Active days"],
                       [[masked(r.cc_num), f"{r.transactions:,}", f"{r.spend:,.2f}", f"{r.avg_ticket:,.2f}",
                         r.fraud_count, r.active_days]
                        for r in gold["card_summary"].orderBy(F.desc("spend"), "cc_num").limit(5).collect()])
    config.save_result("gold_merchant", "merchant_summary: the five merchants with the most fraud",
                       ["Merchant", "Transactions", "Amount ($)", "Avg ticket ($)", "Fraud", "Fraud rate"],
                       [[r.merchant, f"{r.transactions:,}", f"{r.amount:,.2f}", f"{r.avg_ticket:,.2f}",
                         r.fraud_count, f"{r.fraud_rate_pct:.2f}%"]
                        for r in gold["merchant_summary"].orderBy(F.desc("fraud_count"), "merchant").limit(5).collect()])


if __name__ == "__main__":
    argparse.ArgumentParser(description="Refresh the gold tables from silver.").parse_args()
    session, default_paths = config.get_spark("gold"), config.Paths()
    print(run(session, default_paths), flush=True)
    report(session, default_paths)
    session.stop()
