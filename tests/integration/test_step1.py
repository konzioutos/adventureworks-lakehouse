"""Integration test, step 1: the whole pipeline on the synthetic files in data/step1.

CI runs this after it has emptied adventureworks_test, uploaded data/step1 and run the job
(.github/workflows/ci.yml). Every expected value is worked out by hand from those files, so a
failure points to the rule that broke.

The data in short:
- regions 1 Northwest, 2 Northeast, 3 France
- 100 Dana (Director, covers 1, 2, 3), 101 Nora (covers 1, 2), 102 Ed (covers 2), 103 Fay (covers 3)
- sales: July 2017 region 1 = 2,020 (sold by Ed, who does not cover region 1), region 3 = 50;
  August 2017 region 2 = 1,000
- targets July to September 2017, except Ed (July and August only)
"""

from datetime import date
from decimal import Decimal as D

import pytest

pytestmark = pytest.mark.integration

C = "adventureworks_test"


def rows(spark, query):
    return [tuple(row) for row in spark.sql(query).collect()]


def test_every_quality_check_passed(spark):
    results = spark.table(f"{C}.monitoring.dq_results")

    assert results.count() > 0
    assert results.where("status = 'FAIL'").select("table_name", "rule").collect() == []


# ---------------------------------------------------------------- Silver

def test_silver_product_newest_file_wins_and_values_are_cleaned(spark):
    assert rows(spark, f"""
        SELECT ProductKey, Product, Standard_Cost, Color FROM {C}.silver.product ORDER BY ProductKey
    """) == [
        (10, "Road Bike, Red", D("1000.0000"), "Red"),
        (20, "Helmet", D("20.0000"), None),  # Color NA -> NULL
        (30, "Water Bottle", D("5.0000"), "Blue"),  # Product_20170101.csv wins over Product.csv
    ]


def test_silver_renames_and_lowercases(spark):
    assert rows(spark, f"SELECT Territory_Group FROM {C}.silver.region WHERE SalesTerritoryKey = 3") == [
        ("Europe",)
    ]
    assert rows(spark, f"""
        SELECT State_Province, Country_Region FROM {C}.silver.reseller WHERE ResellerKey = 501
    """) == [("Seine (Paris)", "France")]
    assert rows(spark, f"SELECT UPN FROM {C}.silver.salesperson WHERE EmployeeKey = 100") == [
        ("dana.director@example.com",)
    ]


def test_silver_sales_dates_and_amounts_are_parsed(spark):
    assert rows(spark, f"""
        SELECT SalesOrderNumber, ProductKey, OrderDate, Quantity, Unit_Price, Sales
        FROM {C}.silver.sales ORDER BY SalesOrderNumber, ProductKey
    """) == [
        ("SO1", 10, date(2017, 7, 1), 2, D("1000.0000"), D("2000.0000")),
        ("SO1", 20, date(2017, 7, 1), 1, D("20.0000"), D("20.0000")),
        ("SO2", 30, date(2017, 7, 18), 10, D("5.0000"), D("50.0000")),
        ("SO3", 10, date(2017, 8, 2), 1, D("1000.0000"), D("1000.0000")),
    ]


# ---------------------------------------------------------------- Gold

def test_gold_dim_date_is_whole_years(spark):
    assert rows(spark, f"SELECT MIN(date), MAX(date), COUNT(*) FROM {C}.gold.dim_date") == [
        (date(2017, 1, 1), date(2017, 12, 31), 365)
    ]


def test_gold_fact_sales_totals_and_profit(spark):
    assert rows(spark, f"SELECT COUNT(*), SUM(Sales), SUM(Cost), SUM(Profit) FROM {C}.gold.fact_sales") == [
        (4, D("3070.0000"), D("2305.0000"), D("765.0000"))
    ]
    # Sold below cost: the negative profit is kept, not rejected
    assert rows(spark, f"""
        SELECT Profit FROM {C}.gold.fact_sales WHERE SalesOrderNumber = 'SO1' AND ProductKey = 20
    """) == [(D("-5.0000"),)]


def test_gold_fact_sales_target_uses_employee_key(spark):
    assert rows(spark, f"""
        SELECT EmployeeKey, COUNT(*), SUM(Target) FROM {C}.gold.fact_sales_target
        GROUP BY EmployeeKey ORDER BY EmployeeKey
    """) == [
        (100, 3, D("5000.00")),
        (101, 3, D("6000.00")),
        (102, 2, D("1000.00")),
        (103, 3, D("300.00")),
    ]


def test_gold_agg_salesperson_month(spark):
    # EmployeeKey, month_start, Target, covered_region_sales, variance, achievement_ratio
    expected = [
        # Director: the sales of every region
        (100, date(2017, 7, 1), D("3000.00"), D("2070.0000"), D("-930.0000"), D("0.6900")),
        (100, date(2017, 8, 1), D("1000.00"), D("1000.0000"), D("0.0000"), D("1.0000")),
        # After the last sales month: no data, not 0
        (100, date(2017, 9, 1), D("1000.00"), None, None, None),
        # Regions 1 and 2
        (101, date(2017, 7, 1), D("2000.00"), D("2020.0000"), D("20.0000"), D("1.0100")),
        (101, date(2017, 8, 1), D("2000.00"), D("1000.0000"), D("-1000.0000"), D("0.5000")),
        (101, date(2017, 9, 1), D("2000.00"), None, None, None),
        # Region 2 only. Ed's own July sales were in region 1, which he does not cover:
        # covered region sales are 0 (inside the loaded period), not his own 2,020
        (102, date(2017, 7, 1), D("500.00"), D("0.0000"), D("-500.0000"), D("0.0000")),
        (102, date(2017, 8, 1), D("500.00"), D("1000.0000"), D("500.0000"), D("2.0000")),
        # No September row for Ed: no target and no sales data
        # Region 3 only
        (103, date(2017, 7, 1), D("100.00"), D("50.0000"), D("-50.0000"), D("0.5000")),
        (103, date(2017, 8, 1), D("100.00"), D("0.0000"), D("-100.0000"), D("0.0000")),
        (103, date(2017, 9, 1), D("100.00"), None, None, None),
    ]

    assert rows(spark, f"""
        SELECT EmployeeKey, month_start, Target, covered_region_sales, variance, achievement_ratio
        FROM {C}.gold.agg_salesperson_month ORDER BY EmployeeKey, month_start
    """) == expected
