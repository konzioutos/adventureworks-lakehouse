"""Tests for src/adventureworks/utils.py."""

from datetime import date, datetime
from decimal import Decimal

from pyspark.sql.types import DecimalType

from adventureworks.utils import keep_latest, parse_long_date, parse_money, rescued_rows

RAW = "/Volumes/adventureworks/raw/files/"
NOV_1 = datetime(2026, 11, 1, 8, 0)
DEC_1 = datetime(2026, 12, 1, 8, 0)


# ---------------------------------------------------------------- parse_money

def test_parse_money(spark):
    cases = [
        ("$1,234.56", Decimal("1234.56")),
        ("  $868.63 ", Decimal("868.63")),
        ("$500,000", Decimal("500000")),
        ("12", Decimal("12")),
        ("", None),
        ("abc", None),
        (None, None),
    ]
    df = spark.createDataFrame([(text,) for text, _ in cases], "text STRING")

    rows = df.select("text", parse_money("text").alias("amount")).collect()

    assert [(row.text, row.amount) for row in rows] == cases


def test_parse_money_type(spark):
    df = spark.createDataFrame([("$1.00",)], "text STRING")

    assert df.select(parse_money("text").alias("a")).schema["a"].dataType == DecimalType(18, 4)
    assert df.select(parse_money("text", scale=2).alias("a")).schema["a"].dataType == DecimalType(18, 2)


# ---------------------------------------------------------------- parse_long_date

def test_parse_long_date(spark):
    cases = [
        ("Friday, August 25, 2017", date(2017, 8, 25)),
        ("Friday, December 1, 2017", date(2017, 12, 1)),
        ("  Monday, January 2, 2017 ", date(2017, 1, 2)),
        ("August 25, 2017", date(2017, 8, 25)),  # no day name
        ("Tuesday, February 30, 2017", None),  # no such day
        ("2017-08-25", None),  # other format
        ("", None),
        (None, None),
    ]
    df = spark.createDataFrame([(text,) for text, _ in cases], "text STRING")

    rows = df.select("text", parse_long_date("text").alias("day")).collect()

    assert [(row.text, row.day) for row in rows] == cases


# ---------------------------------------------------------------- keep_latest

def bronze(spark, rows):
    """A small Bronze-like table: (key, value, file name, ingested at)."""
    return spark.createDataFrame(
        [(key, value, RAW + file, ingested_at) for key, value, file, ingested_at in rows],
        "key STRING, value STRING, _source_file STRING, _ingested_at TIMESTAMP",
    )


def kept(df, key="key"):
    return sorted((row.key, row.value) for row in keep_latest(df, key).collect())


def test_keep_latest_newest_ingestion_wins(spark):
    df = bronze(spark, [
        ("1", "old", "Product_20261201.csv", NOV_1),
        ("1", "new", "Product.csv", DEC_1),  # loaded later: wins, whatever its name
        ("2", "only", "Product.csv", NOV_1),
    ])

    assert kept(df) == [("1", "new"), ("2", "only")]


def test_keep_latest_same_run_newest_file_name_wins(spark):
    df = bronze(spark, [
        ("1", "base file", "Product.csv", NOV_1),
        ("1", "1 Dec file", "Product_20261201.csv", NOV_1),
        ("1", "15 Dec file", "Product_20261215.csv", NOV_1),
    ])

    assert kept(df) == [("1", "15 Dec file")]


def test_keep_latest_duplicate_in_newest_file_keeps_both(spark):
    # Both rows stay, so the "key is unique" check of the notebook fails
    df = bronze(spark, [
        ("1", "a", "Product_20261201.csv", NOV_1),
        ("1", "b", "Product_20261201.csv", NOV_1),
    ])

    assert kept(df) == [("1", "a"), ("1", "b")]


def test_keep_latest_duplicate_in_older_file_is_ignored(spark):
    df = bronze(spark, [
        ("1", "a", "Product.csv", NOV_1),
        ("1", "b", "Product.csv", NOV_1),
        ("1", "fixed", "Product_20261201.csv", DEC_1),
    ])

    assert kept(df) == [("1", "fixed")]


def test_keep_latest_key_of_several_columns(spark):
    df = spark.createDataFrame(
        [
            ("SO1", "10", "old", RAW + "Sales.csv", NOV_1),
            ("SO1", "10", "new", RAW + "Sales_20261201.csv", DEC_1),
            ("SO1", "20", "other line", RAW + "Sales.csv", NOV_1),
        ],
        "order STRING, product STRING, value STRING, _source_file STRING, _ingested_at TIMESTAMP",
    )

    rows = keep_latest(df, ["order", "product"]).collect()

    assert sorted((row.order, row.product, row.value) for row in rows) == [
        ("SO1", "10", "new"),
        ("SO1", "20", "other line"),
    ]


# ---------------------------------------------------------------- rescued_rows

def test_rescued_rows(spark):
    df = spark.createDataFrame(
        [("1", None), ("2", '{"standard_cost":"$12.34"}')],
        "key STRING, _rescued_data STRING",
    )

    assert [row.key for row in rescued_rows(df).collect()] == ["2"]


def test_rescued_rows_without_the_column(spark):
    df = spark.createDataFrame([("1",)], "key STRING")

    assert rescued_rows(df).count() == 0
