import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# The distance function, against distances that can be checked by hand.
import math

import pytest
from pyspark.sql import functions as F

from src.silver import EARTH_RADIUS_KM, haversine_km


def distance(spark, *points):
    return spark.range(1).select(haversine_km(*[F.lit(float(p)) for p in points])).first()[0]


def test_same_point_is_zero(spark):
    assert distance(spark, 40, -75, 40, -75) == 0


def test_one_degree_of_latitude(spark):
    assert distance(spark, 10, 20, 11, 20) == pytest.approx(EARTH_RADIUS_KM * math.pi / 180)


def test_new_york_to_london(spark):
    # Published great-circle distance is about 5,570 km.
    assert distance(spark, 40.7128, -74.0060, 51.5074, -0.1278) == pytest.approx(5570, abs=5)


def test_direction_does_not_matter(spark):
    assert distance(spark, 1, 2, 30, 40) == pytest.approx(distance(spark, 30, 40, 1, 2))


def test_opposite_sides_of_the_earth(spark):
    assert distance(spark, 0, 0, 0, 180) == pytest.approx(EARTH_RADIUS_KM * math.pi)


def test_crossing_the_date_line_takes_the_short_way(spark):
    assert distance(spark, 0, 179.5, 0, -179.5) == pytest.approx(EARTH_RADIUS_KM * math.pi / 180)
