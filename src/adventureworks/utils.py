"""Helpers shared by the Silver and Gold notebooks.

A notebook in notebooks/<layer>/ imports them with:
    sys.path.append(os.path.abspath("../../src"))
    from adventureworks.utils import keep_latest, parse_money, ...

Tested in tests/test_utils.py.
"""

from datetime import date

from pyspark.sql import Window
from pyspark.sql import functions as F


def parse_money(column, scale=4):
    """Money text to DECIMAL(18, scale): "$1,234.56" -> 1234.5600.

    column: name of a STRING column. Spaces, "$" and "," are removed.
    Returns NULL when the text is empty or not a number (try_cast does not fail),
    so add a data quality check for it.
    """
    return F.expr(f"try_cast(regexp_replace(trim({column}), '[$,]', '') AS DECIMAL(18,{scale}))")


def parse_long_date(column):
    """Long date text to DATE: "Friday, August 25, 2017" -> 2017-08-25.

    column: name of a STRING column. Spark cannot read the day name ("Friday"),
    so it is removed first. Returns NULL when the text is not a valid date,
    so add a data quality check for it.
    """
    return F.expr(f"try_to_date(regexp_replace(trim({column}), '^[A-Za-z]+, ', ''), 'MMMM d, yyyy')")


def keep_latest(df, key):
    """Keep the latest version of each key: the rows from the newest file.

    key: one column name ("ProductKey") or a list for a key made of several
         columns (["SalesOrderNumber", "ProductKey"]).

    Bronze is append-only, so the same key can appear in several files
    (e.g. Product.csv and later Product_20261201.csv).

    Newest file = latest _ingested_at. Files loaded in the same run have the same
    _ingested_at, so then the file name decides: Product_20261201.csv comes after
    Product.csv, and dated files sort by date. Name new files <Name>_YYYYMMDD.csv.

    If the newest file has the same key twice, both rows are kept on purpose:
    the "key is unique" check of the notebook then fails and shows them,
    instead of one row being picked at random and the other silently dropped.
    """
    newest_first = Window.partitionBy(key).orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    return (
        df.withColumn("_rank", F.rank().over(newest_first))
        .where("_rank = 1")
        .drop("_rank")
    )


def keep_latest_file(df):
    """Keep only the rows of the newest file: for sources where every file is the full list.

    Newest file = latest _ingested_at, then the file name that sorts last (the same order as
    keep_latest). Rows of older files are dropped, so a row that is missing from the newest file
    is removed. That is how a full list removes a row, which keep_latest cannot do.

    Use it only when every new file contains the whole list: a file with only the changed rows
    would replace the whole list.
    """
    newest_file = (
        df.select("_ingested_at", "_source_file")
        .orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
        .limit(1)
    )
    return df.join(newest_file, ["_ingested_at", "_source_file"], "left_semi")


def rescued_rows(df):
    """Rows with values in _rescued_data: data that did not fit the columns in Bronze.

    They would reach Silver with missing values, so this is used as a data
    quality check. Returns no rows if the Bronze table has no _rescued_data column.
    """
    if "_rescued_data" not in df.columns:
        return df.limit(0)
    return df.where(F.col("_rescued_data").isNotNull())


def rows_missing_in(df, column, ref_table, ref_column=None):
    """Rows of df whose `column` value does not exist in `ref_table`.

    Used for checks like "every ProductKey in sales exists in silver.product".
    Returns the bad rows, so it plugs straight into run_quality_checks.
    """
    ref_column = ref_column or column
    ref = df.sparkSession.table(ref_table).select(F.col(ref_column).alias("_ref_key"))
    return df.join(ref, df[column] == ref["_ref_key"], "left_anti")


def date_dimension(spark, first_date, last_date):
    """One row per day, for whole calendar years: Jan 1 of the year of first_date
    to Dec 31 of the year of last_date.

    first_date, last_date: datetime.date, e.g. the first and last date in the data.
    Whole years, so a year is never cut in half (year-over-year compares full years).
    """
    first_day = date(first_date.year, 1, 1)
    last_day = date(last_date.year, 12, 31)
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(first_day), F.lit(last_day))).alias("date")
    )
    return days.select(
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.trunc("date", "month").alias("month_start"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
    )


def overwrite_table(df, table_name):
    """Replace all rows of a Silver or Gold table. The table itself is not changed.

    The table must already exist (notebooks/setup/setup.ipynb creates it), so its
    column types, comments and constraints stay as defined there.
    Columns are matched by name. A column of df that is not in the table makes
    the write fail, instead of silently changing the schema.
    """
    df.createOrReplaceTempView("new_rows")
    df.sparkSession.sql(f"INSERT OVERWRITE {table_name} BY NAME SELECT * FROM new_rows")


def run_quality_checks(checks, table_name, run_id=None):
    """Run data quality checks, save the results, and fail if any check finds bad rows.

    checks:     {"rule description": dataframe with the rows that break the rule}
    table_name: full name of the table the checks protect, e.g. adventureworks.silver.product
    run_id:     job run id ("{{job.run_id}}"). Empty or None when the notebook is run by hand.

    Call this BEFORE writing, so bad data never reaches the table.
    Every result (PASS and FAIL) is appended to <catalog>.monitoring.dq_results,
    in the same catalog as table_name.
    """
    run_id = int(run_id) if run_id else None
    results = []
    failed = []

    for rule, bad_rows in checks.items():
        bad_count = bad_rows.count()
        if bad_count == 0:
            print(f"PASS  {rule}")
            results.append((table_name, rule, bad_count, "PASS", run_id))
        else:
            print(f"FAIL  {rule}: {bad_count} rows")
            bad_rows.show(10, truncate=False)
            results.append((table_name, rule, bad_count, "FAIL", run_id))
            failed.append(rule)

    # Saved before raising, so a failed run is recorded too
    catalog = table_name.split(".")[0]
    spark = bad_rows.sparkSession
    (
        spark.createDataFrame(
            results, "table_name STRING, rule STRING, bad_rows BIGINT, status STRING, run_id BIGINT"
        )
        .withColumn("checked_at", F.current_timestamp())
        .write.mode("append")
        .saveAsTable(f"{catalog}.monitoring.dq_results")
    )

    if failed:
        raise Exception(f"Data quality failed, nothing was written to {table_name}: {failed}")
