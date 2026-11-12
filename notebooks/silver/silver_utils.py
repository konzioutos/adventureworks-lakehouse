"""Helpers shared by the Silver notebooks.

Import from a notebook in this folder with:
    from silver_utils import keep_latest, run_quality_checks, rows_missing_in
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def keep_latest(df, key):
    """Keep one row per key: the most recently ingested one.

    key: one column name ("ProductKey") or a list for a key made of several
         columns (["SalesOrderNumber", "ProductKey"]).

    Bronze is append-only, so the same key can appear in several files
    (e.g. Product.csv and later Product_20261201.csv).
    """
    latest_first = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_row_number", F.row_number().over(latest_first))
        .where("_row_number = 1")
        .drop("_row_number")
    )


def rows_missing_in(df, column, ref_table, ref_column=None):
    """Rows of df whose `column` value does not exist in `ref_table`.

    Used for checks like "every ProductKey in sales exists in silver.product".
    Returns the bad rows, so it plugs straight into run_quality_checks.
    """
    ref_column = ref_column or column
    ref = df.sparkSession.table(ref_table).select(F.col(ref_column).alias("_ref_key"))
    return df.join(ref, df[column] == ref["_ref_key"], "left_anti")


def run_quality_checks(checks, table_name):
    """Run data quality checks and fail if any of them finds bad rows.

    checks: {"rule description": dataframe with the rows that break the rule}
    Call this BEFORE writing, so bad data never reaches Silver.
    """
    failed = []

    for rule, bad_rows in checks.items():
        bad_count = bad_rows.count()
        if bad_count == 0:
            print(f"PASS  {rule}")
        else:
            print(f"FAIL  {rule}: {bad_count} rows")
            bad_rows.show(10, truncate=False)
            failed.append(rule)

    if failed:
        raise Exception(f"Data quality failed, nothing was written to {table_name}: {failed}")
