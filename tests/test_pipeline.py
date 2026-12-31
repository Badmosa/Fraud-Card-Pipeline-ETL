import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# The whole pipeline on a few tiny drop files: rerun, late data, corrections, failures.
import shutil
from decimal import Decimal

import pytest

import run_pipeline
from src import config, dq_checks, gold
from tests.conftest import sample


def day_rows(day, *ids, **changes):
    return [sample(trans_num=i, trans_date_trans_time=f"{day} 12:00:00", **changes) for i in ids]


def rows(spark, path):
    return sorted(map(str, spark.read.parquet(str(path)).drop("_ingested_at").collect()))


@pytest.fixture
def loaded(spark, paths, drop):
    """Two days in: five transactions, one of them with a bad amount."""
    drop("2020-01-01", *day_rows("2020-01-01", "a", "b"), *day_rows("2020-01-01", "bad", amt="-1"))
    drop("2020-01-02", *day_rows("2020-01-02", "c", is_fraud="1"), *day_rows("2020-01-02", "d"))
    run_pipeline.run(spark, paths)
    return paths


def test_gold_figures(spark, loaded):
    daily = {str(r.txn_date): r for r in spark.read.parquet(str(loaded.gold("daily_summary"))).collect()}
    assert daily["2020-01-01"].transactions == 2 and daily["2020-01-01"].fraud_rate_pct == 0
    assert daily["2020-01-02"].fraud_count == 1 and daily["2020-01-02"].fraud_rate_pct == 50
    card = spark.read.parquet(str(loaded.gold("card_summary"))).first()
    assert (card.transactions, card.spend, card.avg_ticket, card.active_days) == (4, Decimal("42.00"), Decimal("10.50"), 2)


def test_second_run_changes_nothing(spark, loaded):
    before = run_pipeline.table_state(spark, loaded)
    outcome = run_pipeline.run(spark, loaded)
    assert run_pipeline.table_state(spark, loaded) == before
    assert [s["processed"] for s in outcome["steps"] if "processed" in s] == [0, 0, 0]


def test_forced_reload_gives_the_same_rows(spark, loaded):
    tables = [loaded.silver, loaded.rejects, *(loaded.gold(t) for t in gold.TABLES)]
    before = [rows(spark, t) for t in tables]
    run_pipeline.run(spark, loaded, force=True)
    assert [rows(spark, t) for t in tables] == before


def test_new_day_loads_only_that_day(spark, loaded, drop):
    untouched = {f: f.stat().st_mtime_ns for f in loaded.silver.glob("ingest_date=*/*.parquet")}
    drop("2020-01-03", *day_rows("2020-01-03", "e"))
    outcome = run_pipeline.run(spark, loaded)
    assert [s["processed"] for s in outcome["steps"] if "processed" in s] == [1, 1, 1]
    assert run_pipeline.table_state(spark, loaded)["silver"] == 5
    assert all(f.stat().st_mtime_ns == t for f, t in untouched.items())


def test_transaction_sent_again_in_a_later_drop_is_rejected(spark, loaded, drop):
    drop("2020-01-03", *day_rows("2020-01-01", "a"), *day_rows("2020-01-03", "e"))
    run_pipeline.run(spark, loaded)
    reasons = [r.reject_reason for r in spark.read.parquet(str(loaded.rejects)).where("trans_num = 'a'").collect()]
    assert reasons == ["duplicate_trans_num"]


def test_late_transaction_updates_its_own_day_in_gold(spark, loaded, drop):
    drop("2020-01-03", *day_rows("2020-01-01", "late"))
    run_pipeline.run(spark, loaded)
    daily = {str(r.txn_date): r.transactions for r in spark.read.parquet(str(loaded.gold("daily_summary"))).collect()}
    assert daily == {"2020-01-01": 3, "2020-01-02": 2}


def test_corrected_file_replaces_its_day(spark, loaded, drop):
    drop("2020-01-01", *day_rows("2020-01-01", "a", "b", "bad"))
    run_pipeline.run(spark, loaded)
    state = run_pipeline.table_state(spark, loaded)
    assert (state["bronze"], state["silver"], state["silver_rejects"]) == (5, 5, 0)


def test_date_range_limits_the_run(spark, paths, drop):
    for day in ("2020-01-01", "2020-01-02", "2020-01-03"):
        drop(day, *day_rows(day, f"id-{day}"))
    run_pipeline.run(spark, paths, start="2020-01-02", end="2020-01-02")
    assert list(config.read_checkpoint(paths)["gold"]) == ["2020-01-02"]
    assert run_pipeline.table_state(spark, paths)["silver"] == 1


def test_lost_silver_partition_stops_the_run(spark, loaded):
    shutil.rmtree(loaded.silver / "ingest_date=2020-01-02")
    with pytest.raises(dq_checks.DataQualityError, match="Silver \\+ rejects equal bronze"):
        run_pipeline.run(spark, loaded)
    stored = spark.read.parquet(str(loaded.dq_results)).where("status = 'FAIL'")
    assert stored.count() > 0


def test_duplicate_in_silver_is_caught(spark, loaded):
    part = next((loaded.silver / "ingest_date=2020-01-01").glob("*.parquet"))
    shutil.copy(part, part.with_name("copy.parquet"))
    with pytest.raises(dq_checks.DataQualityError, match="Duplicate trans_num"):
        dq_checks.enforce(spark, loaded, "silver", "test")


def test_gold_that_drifts_from_silver_is_caught(spark, loaded):
    path = str(loaded.gold("category_summary"))
    table = spark.read.parquet(path)
    changed = config.small_frame(spark, table.collect(), table.schema)
    changed.selectExpr("category", "transactions + 1 as transactions", "amount", "fraud_count",
                       "fraud_rate_pct", "avg_ticket").write.mode("overwrite").parquet(path)
    with pytest.raises(dq_checks.DataQualityError, match="category_summary totals equal silver"):
        dq_checks.enforce(spark, loaded, "gold", "test")


def test_changed_header_is_refused(spark, loaded):
    file = loaded.landing / "2020-01-02" / "transactions_2020-01-02.csv"
    file.write_text(file.read_text().replace("amt", "amount", 1))
    with pytest.raises(ValueError, match="Unexpected header"):
        run_pipeline.run(spark, loaded)


@pytest.mark.parametrize("argv", [
    ["--start-date", "2020-02-30"],
    ["--start-date", "2020-01-02", "--end-date", "2020-01-01"],
    ["--layer", "platinum"],
])
def test_bad_arguments_are_refused(argv):
    with pytest.raises(SystemExit):
        run_pipeline.parse_args(argv)
