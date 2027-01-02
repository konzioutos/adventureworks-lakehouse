# AdventureWorks Sales Analytics Lakehouse

[![CI](https://github.com/konzioutos/adventureworks-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/konzioutos/adventureworks-lakehouse/actions/workflows/ci.yml)

A production-style data pipeline on Databricks. It turns raw AdventureWorks reseller sales files
into a tested star schema for sales and target-achievement analytics, consumed with Databricks SQL.

Built on Databricks Free Edition with Unity Catalog and Delta Lake, deployed as code with a
Databricks bundle, and designed to move to Azure Databricks.

**Data:** 57,851 order lines (July 2017 to May 2020), 18 salespeople, 10 sales regions, and monthly
sales targets up to December 2021.

## Highlights

- **Medallion architecture** (Raw → Bronze → Silver → Gold) in one orchestrated Databricks job.
- **Incremental where the data grows:** Auto Loader into Bronze, Delta `MERGE` with a watermark
  into `silver.sales` and `gold.fact_sales`. Everything else is rebuilt on every run.
- **Data quality before every write:** over 70 checks across Silver and Gold. A failed check writes
  nothing, and every result (pass or fail) is stored per run in `monitoring.dq_results`.
- **Tables defined once**, with types, comments and constraints. Notebooks only write rows, so a
  schema never changes by accident.
- **Safe reruns:** Auto Loader checkpoints, `MERGE` on business keys, full overwrites elsewhere.
- **Tested on two levels:** unit tests for the shared PySpark helpers, and an integration test that
  runs the whole pipeline on synthetic files in a separate test catalog and checks every layer
  against values worked out by hand (pytest and Databricks Connect).
- **CI/CD with GitHub Actions:** validation and tests on every pull request; after a merge and an
  approval, deployment to a separate `prod` catalog that runs as a service principal and starts
  when new files arrive.

## Architecture

```mermaid
flowchart LR
    raw["Raw files<br/>tab-delimited CSV<br/>in a Unity Catalog volume"]
    bronze["Bronze<br/>7 tables, all STRING<br/>append-only"]
    silver["Silver<br/>7 typed tables<br/>with constraints"]
    gold["Gold<br/>star schema<br/>and aggregate"]
    raw -->|Auto Loader| bronze -->|clean, type, check| silver -->|model, check| gold --> sql[Databricks SQL]
```

| Layer | What happens | Load |
|---|---|---|
| Bronze | Raw files as Delta tables. All columns stay text, with the source file and load time. Values that do not fit a column are kept in `_rescued_data`, never dropped. | Auto Loader, only new files |
| Silver | Latest version of each key, typed and cleaned columns, keys checked against the dimensions | Full rebuild; `sales` incremental `MERGE` |
| Gold | Star schema: 5 dimensions, a bridge, 2 facts and 1 aggregate table | Full rebuild; `fact_sales` incremental `MERGE` |

## Data model (Gold)

```mermaid
erDiagram
    dim_date        ||--o{ fact_sales : "OrderDate"
    dim_product     ||--o{ fact_sales : "ProductKey"
    dim_reseller    ||--o{ fact_sales : "ResellerKey"
    dim_region      ||--o{ fact_sales : "SalesTerritoryKey"
    dim_salesperson ||--o{ fact_sales : "EmployeeKey"
    dim_salesperson ||--o{ fact_sales_target : "EmployeeKey"
    dim_date        ||--o{ fact_sales_target : "month_start"
    dim_salesperson ||--o{ bridge_salesperson_region : "EmployeeKey"
    dim_region      ||--o{ bridge_salesperson_region : "SalesTerritoryKey"
    dim_salesperson ||--o{ agg_salesperson_month : "EmployeeKey"
```

- `fact_sales`: one row per order line. Quantity, Sales, Cost and Profit.
- `fact_sales_target`: one row per salesperson and month. The monthly target.
- `bridge_salesperson_region`: which salespeople cover which regions (many-to-many).
- `agg_salesperson_month`: each salesperson's target against the sales of the regions they cover,
  with variance and achievement ratio.

## Pipeline

```mermaid
flowchart LR
    setup --> bronze[ingest_raw_to_bronze]
    bronze --> dims["silver_product<br/>silver_region<br/>silver_salesperson<br/>silver_reseller"]
    dims --> links["silver_salespersonregion<br/>silver_targets"]
    dims --> ssales[silver_sales]
    links --> gdims[gold_dimensions]
    ssales --> gdims
    gdims --> fs[gold_fact_sales]
    gdims --> fst[gold_fact_sales_target]
    fs --> agg[gold_agg_salesperson_month]
    fst --> agg
```

- `setup` creates the schemas, tables and constraints. It can run any number of times
  (`CREATE ... IF NOT EXISTS`).
- Tasks without a dependency on each other run in parallel.
- The job takes `catalog` and `run_id` as parameters, emails on failure, allows one run at a time
  and stops after one hour.
- **Incremental loads** read only rows newer than the newest one already in the target table.
  The watermark lives in the target table itself, so data and watermark are written by the same
  `MERGE`, and a failed run is simply picked up by the next one.

## Data quality

Every Silver and Gold notebook builds its new rows, runs its checks, and writes only if all of them
pass. A check is a DataFrame of the rows that break a rule: the failing rows are printed and the
count is recorded.

| Kind | Example |
|---|---|
| Keys | Primary key is unique and not NULL |
| Parsing | Dates and money amounts are valid after conversion |
| References | Every key exists in its dimension |
| Business rules | `Sales = Quantity × Unit_Price` |
| Reconciliation | Gold row count and totals equal Silver |
| Model guards | The Director of Sales covers every region (the company-level view depends on it) |

`NOT NULL` and `CHECK` constraints are enforced by Delta as a safety net. Primary and foreign keys
are informational in Databricks, which is why the notebooks check them.

```sql
SELECT checked_at, table_name, rule, status, bad_rows
FROM adventureworks.monitoring.dq_results
ORDER BY checked_at DESC;
```

## Getting started

**Prerequisites**

- A Databricks workspace with Unity Catalog (Free Edition works). Create the catalog
  `adventureworks`, the schema `raw` and the volume `raw.files`, then upload the seven source
  files (`Product.csv`, `Region.csv`, `Reseller.csv`, `Sales.csv`, `Salesperson.csv`,
  `SalespersonRegion.csv`, `Targets.csv`).
- The Databricks CLI, signed in to the workspace. Set your workspace URL in `databricks.yml`.
- Python 3.12 and [uv](https://docs.astral.sh/uv/) for the tests.

**Deploy and run**

```bash
databricks bundle deploy -t dev
databricks bundle run adventureworks_pipeline -t dev
```

The job runs the deployed copy, so deploy again after every change. New data arrives as new files
named `<Name>_YYYYMMDD.csv` (e.g. `Sales_20270101.csv`); the next run loads only those.

**Tests**

```bash
uv sync                  # once: creates .venv from uv.lock
uv run --no-sync pytest
```

The tests run on serverless compute through Databricks Connect, using the CLI profile in
`DATABRICKS_CONFIG_PROFILE` (default `adventureworks-dev`). They build small DataFrames in memory
and do not read or write any table.

**CI/CD:** every pull request to `main` runs `databricks bundle validate` and the tests in GitHub
Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)), signed in as a service principal
with access to the test catalog only. After a merge, the same workflow deploys the `prod` target (its own
catalog, `adventureworks_prod`) once a reviewer approves it. Prod runs as a second service principal
and starts by itself when new files arrive. Details: [runbook](docs/runbook.md).

## Repository layout

```text
.github/workflows/ci.yml      CI/CD: validation and tests on every pull request, prod deploy after merge
databricks.yml                bundle: workspace targets and variables
resources/                    job definition (tasks, dependencies, parameters)
notebooks/setup/              schemas, tables and constraints
notebooks/bronze/             raw files -> Bronze (Auto Loader)
notebooks/silver/             one notebook per Silver table
notebooks/gold/               dimensions, facts and aggregate
notebooks/analysis/           profiling queries behind the Gold design
src/adventureworks/utils.py   shared helpers: parsing, deduplication, data quality, writes
tests/                        unit tests for the helpers
docs/design.md                design decisions and the evidence behind them
docs/runbook.md               how to run, monitor, repair and rebuild the pipeline
```

## Key design decisions

Full reasoning and evidence: [docs/design.md](docs/design.md).

- **Targets are compared with the sales of the regions a salesperson covers**, not with their own
  orders. The source does not say what a target covers; profiling showed covered-region sales
  between 0.98 and 1.25 of target for 14 of 18 salespeople, while own sales ranged from 0.02 to 1.55.
- **No totals across salespeople.** Regions are covered by several salespeople and targets overlap,
  so adding them up counts the same sales several times. The Director of Sales, who covers every
  region, is the company-level view.
- **No data is not zero.** Targets continue up to 19 months past the last sales data, so those months
  show NULL instead of 0% achievement.
- **Source keys and current attributes only (SCD type 1).** The source has no effective dates, so a
  history based on load time would be misleading.

## Known limitations and next steps

- Region assignments have no dates, so historical achievement uses today's assignments.
- Calendar years only: the source has no fiscal calendar.
- A new file can correct a row but not remove one, except `SalespersonRegion` files, which replace
  the whole list (see the [runbook](docs/runbook.md#known-gaps)).
- Next: extend the integration test with a second, incremental load (changed, new and removed rows).
