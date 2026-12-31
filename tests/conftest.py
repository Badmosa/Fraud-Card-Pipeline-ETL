import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Shared fixtures: one Spark session, a valid sample row, and a throwaway pipeline folder.
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest
from pyspark.sql import functions as F

from src import config, landing

GOOD_ROW = {
    "_c0": "0", "trans_date_trans_time": "2020-01-02 12:30:00", "cc_num": "4000000000000001",
    "merchant": "fraud_Rippin, Kub and Mann", "category": "misc_net", "amt": "10.50",
    "first": "Ada", "last": "Lovelace", "gender": "F", "street": "1 Main St", "city": "Orient",
    "state": "WA", "zip": "01234", "lat": "40.0", "long": "-75.0", "city_pop": "149",
    "job": "Engineer", "dob": "1990-01-03", "trans_num": "t1", "unix_time": "1325376018",
    "merch_lat": "40.5", "merch_long": "-75.5", "is_fraud": "0",
}


def sample(**changes):
    return {**GOOD_ROW, **changes}


@pytest.fixture(scope="session")
def spark():
    session = config.get_spark("tests")
    session.conf.set("spark.sql.shuffle.partitions", "2")      # a handful of rows needs no more
    yield session
    session.stop()


@pytest.fixture
def bronze_frame(spark):
    """Build a bronze-shaped DataFrame from row dicts; ingest_date defaults to 2020-01-02."""
    def build(*rows):
        data = [tuple(r[c] for c in config.RAW_COLUMNS) + (r.get("ingest_date", "2020-01-02"),) for r in rows]
        columns = ", ".join(f"{c} string" for c in config.RAW_COLUMNS + ["ingest_date"])
        return (config.small_frame(spark, data, columns)
                .withColumn("ingest_date", F.to_date("ingest_date"))
                .withColumn("_batch_id", F.lit("batch_test"))
                .withColumn("_source_file", F.lit("test.csv"))
                .withColumn("_ingested_at", F.current_timestamp()))
    return build


@pytest.fixture
def paths(tmp_path):
    return config.Paths(landing=tmp_path / "landing", output=tmp_path / "output")


@pytest.fixture
def drop(paths):
    """Write one day's landing file."""
    def write(day, *rows):
        file = landing.drop_file(paths, day)
        file.parent.mkdir(parents=True, exist_ok=True)
        lines = [landing.EXPECTED_HEADER.decode()]
        for r in rows:
            lines.append(",".join(f'"{r[c]}"' if "," in (r[c] or "") else (r[c] or "") for c in config.RAW_COLUMNS))
        file.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    return write
