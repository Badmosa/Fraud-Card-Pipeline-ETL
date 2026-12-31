import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Two questions, three runs each, median reported:
#   load   is loading one new day faster than reloading everything?
#   query  does partitioning by date speed up a query for a single day?
# Works in output/_bench, so the real tables are never touched. Every timing is
# saved as soon as it is taken, and a rerun picks up where the last one stopped.
import argparse
import json
import shutil
import statistics
import time

from pyspark.sql import functions as F

import run_pipeline
from src import config, landing

RUNS = 3
BENCH = config.Paths(output=config.ROOT / "output" / "_bench")
FLAT = config.ROOT / "output" / "_bench_flat"
TIMINGS = config.RESULTS_DIR.parent / "benchmark_timings.json"
FULL, INCREMENTAL = "Full reload, all days", "Incremental, one new day"


def read_timings():
    return json.loads(TIMINGS.read_text()) if TIMINGS.exists() else {}


def record(name, value):
    timings = read_timings()
    timings.setdefault(name, []).append(value)
    TIMINGS.write_text(json.dumps(timings, indent=1))
    print(f"{name}: run {len(timings[name])} = {value}", flush=True)


def left_to_run(name):
    return range(RUNS - len(read_timings().get(name, [])))


def timed_pipeline(spark, name):
    outcome = run_pipeline.run(spark, BENCH)
    load = sum(s["seconds"] for s in outcome["steps"] if "processed" in s)
    record(name, {"load": round(load, 2), "checks": round(outcome["seconds"] - load, 2)})


def forget_last_day(day):
    """Put the bench copy back to the state it had before `day` arrived."""
    checkpoint = config.read_checkpoint(BENCH)
    for layer in checkpoint.values():
        layer.pop(day, None)
    config.write_checkpoint(BENCH, checkpoint)
    for table, column in [(BENCH.bronze, "ingest_date"), (BENCH.silver, "ingest_date"),
                          (BENCH.rejects, "ingest_date"), (BENCH.gold("daily_summary"), "txn_date")]:
        shutil.rmtree(table / f"{column}={day}", ignore_errors=True)


def benchmark_load(spark):
    for _ in left_to_run(FULL):
        shutil.rmtree(BENCH.output, ignore_errors=True)
        timed_pipeline(spark, FULL)
    last = landing.list_drops(BENCH)[-1]
    if left_to_run(INCREMENTAL) and not config.has_data(BENCH.silver):
        run_pipeline.run(spark, BENCH)
    for _ in left_to_run(INCREMENTAL):
        forget_last_day(last)
        timed_pipeline(spark, INCREMENTAL)


def one_day(df, day):
    df.where(F.col("ingest_date") == F.lit(day).cast("date")).groupBy("category").agg(
        F.count("*"), F.sum("amt"), F.sum("is_fraud")).collect()


def all_days(df, _):
    df.groupBy("category").agg(F.count("*"), F.sum("amt"), F.sum("is_fraud")).collect()


def benchmark_query(spark, day="2020-06-15"):
    """Same rows, same query. Only the folder layout differs."""
    partitioned = config.Paths().silver
    if not (FLAT / "_SUCCESS").exists():
        # Shuffled into 8 files, so no file is accidentally sorted by date.
        spark.read.parquet(str(partitioned)).repartition(8).write.mode("overwrite").parquet(str(FLAT))
    layouts = {"Partitioned by date": partitioned, "Unpartitioned": FLAT}
    for label, query in [("One day", one_day), ("All days", all_days)]:
        for path in layouts.values():                       # untimed warm-up
            query(spark.read.parquet(str(path)), day)
        for _ in left_to_run(f"{label}, Unpartitioned"):
            for layout, path in layouts.items():            # alternate, so drift hits both
                began = time.perf_counter()
                df = spark.read.parquet(str(path))
                opened = time.perf_counter()
                query(df, day)
                done = time.perf_counter()
                record(f"{label}, {layout}", {"open": round(opened - began, 3), "query": round(done - opened, 3)})


def report():
    timings = read_timings()

    def table(name, title, labels):
        rows = []
        for label in labels:
            totals = [sum(run.values()) for run in timings[label]]
            rows.append([label, *(f"{t:,.1f} s" for t in totals), f"{statistics.median(totals):,.1f} s"])
        config.save_result(name, title, ["Test", "Run 1", "Run 2", "Run 3", "Median"], rows)

    if len(timings.get(INCREMENTAL, [])) == RUNS:
        table("benchmark_load", "Benchmark: full reload vs one new day, checks included", [FULL, INCREMENTAL])
    if len(timings.get("All days, Unpartitioned", [])) == RUNS:
        rows = []
        for question in ("One day", "All days"):
            for layout in ("Partitioned by date", "Unpartitioned"):
                runs = timings[f"{question}, {layout}"]
                files, size = config.folder_stats(config.Paths().silver if layout != "Unpartitioned" else FLAT)
                rows.append([question, layout, f"{files:,}", f"{size / 1024 ** 2:,.1f} MB",
                             *(f"{statistics.median(r[k] for r in runs):.2f} s" for k in ("open", "query")),
                             *(f"{sum(r.values()):.2f} s" for r in runs),
                             f"{statistics.median(sum(r.values()) for r in runs):.2f} s"])
        config.save_result("benchmark_query", "Benchmark: Parquet partitioned by date vs unpartitioned",
                           ["Query", "Layout", "Files", "Size", "Open table", "Run query",
                            "Run 1", "Run 2", "Run 3", "Median"], rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Time the pipeline and the table layout.")
    parser.add_argument("--only", choices=["load", "query"])
    parser.add_argument("--fresh", action="store_true", help="discard saved timings and start again")
    args = parser.parse_args()
    if args.fresh:
        TIMINGS.unlink(missing_ok=True)
    session = config.get_spark("benchmark")
    if args.only != "query":
        benchmark_load(session)
    if args.only != "load":
        benchmark_query(session)
    session.stop()
    report()
