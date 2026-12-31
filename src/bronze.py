import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Bronze: load the landing files as they are into Parquet, one partition per
# ingest date (the date of the drop folder). Every field stays text, nothing is
# cleaned, and three columns record where each row came from.
import argparse

from pyspark.sql import functions as F

from src import config, landing


def read_drops(spark, paths, days):
    """Raw rows from the given drops, plus the lineage columns."""
    files = [str(landing.drop_file(paths, d)) for d in days]
    path = F.col("_metadata.file_path")
    return (
        spark.read.schema(config.RAW_SCHEMA).option("header", True).csv(files)
        .withColumn("_source_file", F.regexp_extract(path, r"([^/]+/[^/]+)$", 1))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("ingest_date", F.to_date(F.regexp_extract(path, r"/(\d{4}-\d{2}-\d{2})/[^/]+$", 1)))
        .withColumn("_batch_id", F.concat(F.lit("batch_"), F.date_format("ingest_date", "yyyyMMdd")))
    )


def run(spark, paths, start=None, end=None, force=False):
    """Load drops that are new or whose content changed. Returns what was done."""
    checkpoint = config.read_checkpoint(paths)
    days = landing.list_drops(paths, start, end)
    scans = {d: landing.scan_drop(paths, d) for d in days}
    pending = [
        d for d in days
        if force or checkpoint["bronze"].get(d, {}).get("fingerprint") != scans[d]["fingerprint"]
    ]
    summary = {"available": len(days), "processed": len(pending), "rows": sum(scans[d]["rows"] for d in pending)}
    if not pending:
        return summary

    df = read_drops(spark, paths, pending)
    # No shuffle needed: a drop file is never split, so each date still gets one Parquet file.
    config.overwrite_partitions(df, paths.bronze, "ingest_date", pending,
                                [d for d in pending if scans[d]["rows"]])

    version = config.new_version()
    for d in pending:
        checkpoint["bronze"][d] = {"batch_id": f"batch_{d.replace('-', '')}", "version": version, **scans[d]}
    config.write_checkpoint(paths, checkpoint)
    return summary


def report(spark, paths):
    bronze = spark.read.parquet(str(paths.bronze))
    s = bronze.agg(
        F.count("*").alias("rows"),
        F.countDistinct("ingest_date").alias("days"),
        F.countDistinct("_batch_id").alias("batches"),
        F.countDistinct("_source_file").alias("files"),
        F.count_if(F.col("_ingested_at").isNull() | F.col("_source_file").isNull() | F.col("_batch_id").isNull())
         .alias("no_lineage"),
        F.count_if(F.col("trans_num").isNull()).alias("null_ids"),
    ).first()
    files, size = config.folder_stats(paths.bronze)
    config.save_result("bronze_summary", "Bronze: raw rows stored as Parquet", ["Measure", "Value"], [
        ["Rows", f"{s.rows:,}"],
        ["Ingest-date partitions", f"{s.days:,}"],
        ["Batches", f"{s.batches:,}"],
        ["Source files traced", f"{s.files:,}"],
        ["Rows without lineage columns", f"{s.no_lineage:,}"],
        ["Rows without trans_num", f"{s.null_ids:,}"],
        ["Columns (raw + added)", f"{len(config.RAW_COLUMNS)} + {len(bronze.columns) - len(config.RAW_COLUMNS)}"],
        ["Parquet files", f"{files:,}"],
        ["Size on disk", f"{size / 1024 ** 2:,.1f} MB"],
    ])


if __name__ == "__main__":
    argparse.ArgumentParser(description="Load all new landing drops into bronze.").parse_args()
    session, default_paths = config.get_spark("bronze"), config.Paths()
    print(run(session, default_paths), flush=True)
    report(session, default_paths)
    session.stop()
