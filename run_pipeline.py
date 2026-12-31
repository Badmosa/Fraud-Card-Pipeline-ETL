import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# The one entry point for the pipeline.
#   python run_pipeline.py --layer all
#   python run_pipeline.py --layer silver --start-date 2020-12-01 --end-date 2020-12-31
import argparse
import json
import sys
import time
from datetime import date, datetime, timezone

from src import bronze, config, dq_checks, gold, landing, silver

LAYERS = {"bronze": bronze, "silver": silver, "gold": gold}
UPSTREAM = {"silver": "bronze", "gold": "silver"}


def iso_date(value):
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        raise argparse.ArgumentTypeError(f"{value!r} is not a date in YYYY-MM-DD form")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Run the card transaction pipeline.")
    parser.add_argument("--layer", choices=[*LAYERS, "all"], default="all", help="layer to run (default: all)")
    parser.add_argument("--start-date", type=iso_date, help="first drop date to include, YYYY-MM-DD")
    parser.add_argument("--end-date", type=iso_date, help="last drop date to include, YYYY-MM-DD")
    parser.add_argument("--force", action="store_true", help="reload dates that are already processed")
    args = parser.parse_args(argv)
    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("--start-date is after --end-date")
    return args


def table_state(spark, paths):
    """Row counts and silver totals after a run; two runs can be compared line by line."""
    tables = {"bronze": paths.bronze, "silver": paths.silver, "silver_rejects": paths.rejects,
              **{t: paths.gold(t) for t in gold.TABLES}}
    state = {name: spark.read.parquet(str(p)).count() if config.has_data(p) else 0 for name, p in tables.items()}
    if state["silver"]:
        r = spark.read.parquet(str(paths.silver)).selectExpr("sum(amt) a", "sum(is_fraud) f").first()
        state |= {"silver_amount": str(r.a), "silver_fraud": r.f}
    return state


def run(spark, paths, layer="all", start=None, end=None, force=False, log=None):
    """Run the chosen layers in order, checking each one before the next starts."""
    log = log or config.get_logger()
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%S%f")
    names = list(LAYERS) if layer == "all" else [layer]
    log.info("START %s | layer=%s | dates=%s to %s%s", run_id, layer, start or "first", end or "last",
             " | force" if force else "")
    if names[0] == "bronze" and not landing.list_drops(paths, start, end):
        raise FileNotFoundError(f"No drop files in {paths.landing} for these dates. Run: python -m src.landing")
    if names[0] != "bronze" and not config.in_range(config.read_checkpoint(paths)[UPSTREAM[names[0]]], start, end):
        raise RuntimeError(f"No {UPSTREAM[names[0]]} data for these dates. Run --layer {UPSTREAM[names[0]]} first.")

    steps, began = [], time.perf_counter()
    for name in names:
        t = time.perf_counter()
        done = LAYERS[name].run(spark, paths, start, end, force)
        seconds = time.perf_counter() - t
        rejects = f" | rejects={done['rejects']:,}" if "rejects" in done else ""
        log.info("%-6s | batches processed=%s, already done=%s | rows written=%s%s | %.1fs", name,
                 f"{done['processed']:,}", f"{done['available'] - done['processed']:,}", f"{done['rows']:,}",
                 rejects, seconds)
        steps.append({"step": name, "seconds": seconds, **done})

        t = time.perf_counter()
        checks = dq_checks.enforce(spark, paths, name, run_id, start, end)
        seconds = time.perf_counter() - t
        log.info("%-6s | data quality: %d of %d checks passed | %.1fs", name, len(checks), len(checks), seconds)
        steps.append({"step": f"{name} checks", "seconds": seconds, "checks": len(checks)})
    total = time.perf_counter() - began
    log.info("DONE  %s | %.1fs", run_id, total)
    return {"run_id": run_id, "layer": layer, "dates": [start, end], "steps": steps, "seconds": total}


def save_tables(outcome, previous):
    """Result tables for the README: this run's steps, and how it compares to the last run."""
    rerun = not any(s.get("processed") for s in outcome["steps"])
    rows = []
    for s in outcome["steps"]:
        if "checks" in s:
            rows.append([s["step"], "", "", "", f"{s['checks']} of {s['checks']}", f"{s['seconds']:,.1f} s"])
        else:
            rows.append([s["step"], f"{s['processed']:,}", f"{s['available'] - s['processed']:,}",
                         f"{s['rows']:,}", "", f"{s['seconds']:,.1f} s"])
    rows.append(["total", "", "", "", "", f"{outcome['seconds']:,.1f} s"])
    config.save_result("pipeline_rerun" if rerun else "pipeline_run",
                       "Second run: nothing new to load" if rerun else "run_pipeline.py --layer all, from landing files",
                       ["Step", "Batches loaded", "Already done", "Rows written", "Checks passed", "Time"], rows)
    if rerun and previous:
        def show(v):
            return f"{v:,}" if isinstance(v, int) else f"${float(v):,.2f}"
        before, after = previous["tables"], outcome["tables"]
        config.save_result("incremental_proof", "Same tables after run 1 and run 2", ["Table", "Run 1", "Run 2", "Change"],
                           [[k.replace("silver_amount", "silver: total amount").replace("silver_fraud", "silver: fraud rows"),
                             show(before[k]), show(v), "0" if before[k] == v else "CHANGED"] for k, v in after.items()])


def main(argv=None):
    args = parse_args(argv)
    paths = config.Paths()
    log = config.get_logger(paths.output / "logs" / f"pipeline_{datetime.now():%Y%m%d_%H%M%S}.log")
    spark = None
    try:
        spark = config.get_spark()
        outcome = run(spark, paths, args.layer, args.start_date, args.end_date, args.force, log)
        outcome["tables"] = table_state(spark, paths)
        history = paths.output / "logs" / "runs.jsonl"
        past = [json.loads(line) for line in history.read_text(encoding="utf-8").splitlines()] if history.exists() else []
        with open(history, "a", encoding="utf-8") as file:
            file.write(json.dumps(outcome) + "\n")
        log.info("TABLES | %s", " | ".join(f"{k}={v:,}" if isinstance(v, int) else f"{k}={v}"
                                          for k, v in outcome["tables"].items()))
        if args.layer == "all" and not (args.start_date or args.end_date):
            save_tables(outcome, past[-1] if past else None)
            dq_checks.report(spark, paths, outcome["run_id"])
        return 0
    except dq_checks.DataQualityError as error:
        log.error("PIPELINE STOPPED, DATA QUALITY FAILURE | %s", error)
        return 2
    except Exception as error:
        log.exception("PIPELINE FAILED | %s", error)
        return 1
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
