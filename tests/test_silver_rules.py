import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# What silver changes, and what it rejects.
from datetime import date

import pytest

from src import config
from src.silver import classify, to_rejects, to_silver
from tests.conftest import sample


def reason(bronze_frame, **changes):
    return classify(bronze_frame(sample(**changes))).first().reject_reason


def test_good_row_is_cleaned_and_typed(bronze_frame):
    row = to_silver(classify(bronze_frame(sample()))).first()
    assert row.merchant == "Rippin, Kub and Mann"
    assert row.txn_date == date(2020, 1, 2)
    assert row.txn_hour == 12
    assert str(row.amt) == "10.50"
    assert row.zip == "01234"                       # leading zero kept
    assert row.distance_km == pytest.approx(69.94, abs=0.1)
    assert "_c0" not in row.asDict()


def test_only_the_leading_prefix_is_removed(bronze_frame):
    row = to_silver(classify(bronze_frame(sample(merchant="fraud_Not fraud_Ltd")))).first()
    assert row.merchant == "Not fraud_Ltd"


@pytest.mark.parametrize("clock, night", [
    ("21:59:59", False), ("22:00:00", True), ("00:00:00", True), ("03:59:59", True), ("04:00:00", False),
])
def test_is_night_boundaries(bronze_frame, clock, night):
    row = to_silver(classify(bronze_frame(sample(trans_date_trans_time=f"2020-01-02 {clock}")))).first()
    assert row.is_night is night


@pytest.mark.parametrize("dob, age", [("1990-01-03", 29), ("1990-01-02", 30), ("1990-01-01", 30)])
def test_age_turns_over_on_the_birthday(bronze_frame, dob, age):
    assert to_silver(classify(bronze_frame(sample(dob=dob)))).first().age == age


@pytest.mark.parametrize("changes, expected", [
    ({"trans_num": None}, "null_key"),
    ({"trans_num": "  "}, "null_key"),
    ({"cc_num": None}, "null_key"),
    ({"trans_date_trans_time": "not a date"}, "null_key"),
    ({"is_fraud": None}, "null_key"),
    ({"amt": "0"}, "invalid_amount"),
    ({"amt": "-5.00"}, "invalid_amount"),
    ({"amt": "abc"}, "invalid_amount"),
    ({"lat": "91"}, "bad_coordinates"),
    ({"merch_long": "-180.5"}, "bad_coordinates"),
    ({"long": None}, "bad_coordinates"),
    ({"trans_date_trans_time": "2020-01-03 00:00:00"}, "future_date"),
    ({}, None),
    ({"amt": "0.01"}, None),
    ({"lat": "90", "merch_long": "180"}, None),
])
def test_reject_rules(bronze_frame, changes, expected):
    assert reason(bronze_frame, **changes) == expected


def test_duplicate_keeps_one_and_rejects_the_rest(bronze_frame):
    rows = classify(bronze_frame(sample(), sample(), sample(trans_num="t2")))
    assert sorted(r.trans_num for r in to_silver(rows).collect()) == ["t1", "t2"]
    assert [r.reject_reason for r in to_rejects(rows).collect()] == ["duplicate_trans_num"]


def test_a_broken_copy_does_not_displace_the_good_one(bronze_frame):
    rows = classify(bronze_frame(sample(amt="-1", unix_time="1"), sample(unix_time="2")))
    assert to_silver(rows).count() == 1
    assert [r.reject_reason for r in to_rejects(rows).collect()] == ["invalid_amount"]


def test_id_already_loaded_by_another_batch_is_rejected(spark, bronze_frame):
    loaded = config.small_frame(spark, [("t1",)], "trans_num string")
    rows = classify(bronze_frame(sample(), sample(trans_num="t2")), loaded)
    assert [r.trans_num for r in to_silver(rows).collect()] == ["t2"]
    assert to_rejects(rows).first().reject_reason == "duplicate_trans_num"


def test_rejects_keep_the_raw_values(bronze_frame):
    row = to_rejects(classify(bronze_frame(sample(amt="abc")))).first()
    assert row.amt == "abc" and row.merchant == "fraud_Rippin, Kub and Mann"
    assert all(c in row.asDict() for c in config.RAW_COLUMNS)
