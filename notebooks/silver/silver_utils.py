"""Helpers shared by the Silver notebooks.

Import from a notebook in this folder with:
    from silver_utils import keep_latest, overwrite_table, rescued_rows, run_quality_checks, rows_missing_in
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

# Created by notebooks/setup/setup.ipynb
DQ_RESULTS_TABLE = "adventureworks.monitoring.dq_results"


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


def overwrite_table(df, table_name):
    """Replace all rows of a Silver table. The table itself is not changed.

    The table must already exist (notebooks/setup/setup.ipynb creates it), so its
    column types, comments and constraints stay as defined there.
    Columns are matched by name. A column of df that is not in the table makes
    the write fail, instead of silently changing the schema.
    """
    df.createOrReplaceTempView("silver_new_rows")
    df.sparkSession.sql(f"INSERT OVERWRITE {table_name} BY NAME SELECT * FROM silver_new_rows")


def run_quality_checks(checks, table_name):
    """Run data quality checks, save the results, and fail if any check finds bad rows.

    checks: {"rule description": dataframe with the rows that break the rule}
    Call this BEFORE writing, so bad data never reaches Silver.
    Every result (PASS and FAIL) is appended to DQ_RESULTS_TABLE.
    """
    results = []
    failed = []

    for rule, bad_rows in checks.items():
        bad_count = bad_rows.count()
        if bad_count == 0:
            print(f"PASS  {rule}")
            results.append((table_name, rule, bad_count, "PASS"))
        else:
            print(f"FAIL  {rule}: {bad_count} rows")
            bad_rows.show(10, truncate=False)
            results.append((table_name, rule, bad_count, "FAIL"))
            failed.append(rule)

    # Saved before raising, so a failed run is recorded too
    spark = bad_rows.sparkSession
    (
        spark.createDataFrame(results, "table_name STRING, rule STRING, bad_rows BIGINT, status STRING")
        .withColumn("checked_at", F.current_timestamp())
        .write.mode("append")
        .saveAsTable(DQ_RESULTS_TABLE)
    )

    if failed:
        raise Exception(f"Data quality failed, nothing was written to {table_name}: {failed}")
