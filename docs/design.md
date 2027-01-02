# Design decisions

This document records the main design decisions of the lakehouse, why they were made,
and the evidence behind them. It does not repeat the code: each notebook describes its
own table, and column descriptions live in the Unity Catalog table comments.

- [Bronze layer](#bronze-layer)
- [Silver layer](#silver-layer)
- [Gold layer](#gold-layer)
- [Operations](#operations)

How to run and repair the pipeline is in the [runbook](runbook.md).

---

## Bronze layer

Bronze holds the raw files as Delta tables: one table per source file, loaded by
`notebooks/bronze/ingest_raw_to_bronze.ipynb`.

#### B1. Every column is text

- **Decision:** all source columns are loaded as STRING. Types are set in Silver.
- **Why:** the files contain values like `$2,024.99` and `Friday, August 25, 2017` that are not
  numbers or dates to Spark. Loading them as text means ingestion never fails or loses a value
  because of a format. A value that cannot be converted becomes a failed data quality check in
  Silver, where the rule and the bad rows are visible.
- **Alternative considered:** type inference at load time. Values like `$2,024.99` would still be
  inferred as text, and a value that does not match an inferred type would be moved to
  `_rescued_data`, leaving NULL in its column. The conversion rules would be split between Bronze
  and Silver instead of living in one place.

#### B2. Auto Loader, run as a batch

- **Decision:** Auto Loader with `trigger(availableNow=True)`: each run loads the files that arrived
  since the last run, then stops. A checkpoint per table, in the volume `bronze.checkpoints`,
  remembers which files are loaded.
- **Why:** new data arrives as new files, a few times, not continuously. Auto Loader tracks the files
  itself, so a rerun never loads a file twice, and `availableNow` makes it a normal job task
  instead of a stream that runs (and costs) all the time.
- **Alternatives considered:**
  - *`spark.read` of all files on every run:* reloads everything. Appending would duplicate rows, and
    overwriting would lose the `_ingested_at` history that Silver uses to find the newest version.
  - *`COPY INTO`:* would also load each file once. Auto Loader is the tool Databricks recommends for
    incremental file loading, and it keeps the schema of each table in its checkpoint.
  - *Lakeflow Declarative Pipelines:* a second framework next to the job, not needed for seven files.

#### B3. Append-only, and raw files are never changed

- **Decision:** new data arrives as new files (`<Name>_YYYYMMDD.csv`). Raw files are never overwritten
  or deleted, and Bronze only appends. Each row keeps `_source_file` and `_ingested_at`.
- **Why:** Bronze can always be rebuilt from the raw files, and it keeps every version of every row.
  Silver picks the newest version (S2), so a correction is simply a newer file.
- **Trade-off:** a row can be corrected but not removed (see S2 for the one exception).

#### B4. New columns and values that do not fit

- **Decision:** when a file has a new column, Auto Loader stops on purpose; the job retries the task
  once, and the retry loads the file with the new column (`mergeSchema`). Values that do not fit
  the columns are kept in `_rescued_data` instead of being dropped.
- **Why:** a schema change is visible (a retry in the run history) but needs no manual step. Nothing
  is lost: every Silver table fails a check if `_rescued_data` has a value.
- **Note:** a new column reaches Bronze only. Silver reads named columns, so using it is a code change.

#### B5. One notebook for all tables

- **Decision:** one notebook loops over the seven tables. A failing table does not stop the others;
  the task fails at the end and names the failed tables. Column names are cleaned for Delta
  (e.g. `Unit Price` → `Unit_Price`).
- **Why:** the seven tables are loaded the same way, so one loop has one place to change.
- **Alternative deferred:** a `for_each_task` in the job, one task per table, which would show each
  table separately in the run and allow retrying one table. Worth it when there are more tables.

---

## Silver layer

Silver holds one typed, cleaned and checked table per source: `notebooks/silver/silver_<table>.ipynb`.

#### S1. Tables are defined once; notebooks only write rows

- **Decision:** `notebooks/setup/setup.ipynb` creates every Silver and Gold table with column types,
  comments and constraints. Notebooks write with `INSERT OVERWRITE ... BY NAME` or `MERGE`, and
  never create or change a table.
- **Why:** a schema cannot change by accident. A column the notebook produces that is not in the
  table makes the write fail, instead of silently adding a column.
- **Trade-off:** `CREATE TABLE IF NOT EXISTS` does not change an existing table, so a definition
  change needs an `ALTER TABLE` or a rebuild (see the runbook).

#### S2. The newest version of each key

- **Decision:** for each key, Silver keeps the row from the newest file: the latest `_ingested_at`,
  then the file name that sorts last (`keep_latest`). If the newest file has the same key twice,
  both rows are kept, so the "key is unique" check fails.
- **Why:** the order is deterministic, so a rerun gives the same result. Picking one of two
  duplicates at random would silently drop the other.
- **Exception:** `SalespersonRegion` files are the full list, and only the newest file is used
  (`keep_latest_file`), so a removed assignment disappears (G5).

#### S3. Full rebuild, except `sales`

- **Decision:** the six small tables are rebuilt from Bronze on every run. `sales` is incremental: it
  processes only Bronze rows with `_ingested_at` later than the newest one already in Silver, and
  writes them with a `MERGE` on (`SalesOrderNumber`, `ProductKey`).
- **Why:** a rebuild is always correct and cheap for small tables. `sales` is the table that grows,
  so its run time should follow the new data, not the whole history. At today's size (57,851 lines)
  a rebuild would also be fast: the pattern is there for growth, and Gold reuses it (G9).
- **Safe reruns:** the watermark is read from the Silver table itself, and the `MERGE` updates a line
  that already exists, so a failed or repeated run never duplicates rows.

#### S4. A failed check stops the table; bad rows are not quarantined

- **Decision:** every notebook runs its checks before writing. If any check fails, nothing is written
  to that table, the job fails, and the tasks that depend on it do not run. There is no quarantine
  table for bad rows.
- **Why:**
  - the source is a small set of curated files; a bad row almost always means a bad file, which has
    to be fixed at the source anyway (a corrected file, B3)
  - loading the good rows and setting the bad ones aside would leave Silver incomplete without
    anyone noticing: sales without their order lines, totals that no longer match
  - nothing is discarded silently: the bad rows stay in Bronze, the task output shows them,
    `monitoring.dq_results` records the failure, and an email is sent
- **Trade-off:** one bad row blocks the whole table, and everything after it, until it is fixed.
  For a large, continuous feed, a quarantine table would be the better choice.
- **Alternative considered:** Lakeflow expectations (drop, warn or fail per rule). Their "fail" mode is
  what the notebooks do; they would mean moving to Lakeflow Declarative Pipelines (B2).

#### S5. Which constraints are enforced

- **Decision:** `NOT NULL` and `CHECK` constraints are declared and enforced by Delta. Primary and
  foreign keys are declared but informational: Databricks does not enforce them.
- **Why:** the enforced constraints are a safety net for any write, also one that skips the notebook.
  The keys document the model for readers and tools. Because they are not
  enforced, the uniqueness and "key exists" checks in the notebooks are what actually protect the data.

#### S6. Cleaning rules

| Rule | Why |
|---|---|
| Money text → `DECIMAL` (`$2,024.99` → `2024.9900`) | Exact amounts; `DOUBLE` would round |
| Long dates → `DATE` (the day name is removed first: Spark cannot read it) | A real date for joins and filters |
| `try_` conversions plus a check that the result is not NULL | A bad value fails a named check instead of the whole query |
| `Color = 'NA'` → NULL | "NA" means "no color", not a color |
| Display colors (hex codes) of products dropped | Formatting for a report, not business data; they stay in Bronze |
| `Group` → `Territory_Group`, `State-Province` → `State_Province`, `Country-Region` → `Country_Region` | `GROUP` is a SQL keyword and `-` needs backticks in every query |
| `UPN` lowercased | The same person always has the same value |
| `EmployeeID` stays STRING | An identifier, not a number to calculate with |
| Text values trimmed | Spaces around a value would break joins and comparisons |

Reseller names are not unique (two names appear twice): `ResellerKey` is the key.

Every Silver row keeps `_source_file`, `_ingested_at` and `_processed_at`, so any value can be traced
back to its file.

---

## Gold layer

### Use cases

| # | Use case | Questions |
|---|---|---|
| U1 | Sales performance | Revenue, profit, margin and quantity by date, product, reseller, region and salesperson; year-over-year change |
| U2 | Product mix | Which categories and products bring revenue and margin |
| U3 | Resellers | Top resellers, by business type and geography; active resellers per period |
| U4 | Target achievement | Monthly sales against target, per salesperson |
| U5 | Region coverage | Which salespeople cover which regions |

### What the source data does not contain

The model only uses rules that the data supports. The source has **no**:

- fiscal calendar → calendar years only
- salesperson hierarchy (who reports to whom) → only job titles
- discounts → `Sales = Quantity × Unit_Price` holds for every row (Silver check DQ-006)
- ship dates, returns or retail customers
- business meaning of `Standard_Cost` versus `Cost` → no "cost variance" metric
- effective dates for changes → Bronze keeps every file version, but dated by load time, not by when a change became true
- dates for region assignments → `salespersonregion` is one list, with no "from / to"

### Model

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

| Table | Grain (primary key) | Source | Load |
|---|---|---|---|
| `dim_date` | One row per day (`date`), whole years covering every sales date and target month (now 2017-01-01 to 2021-12-31) | Generated | Full rebuild |
| `dim_product` | `ProductKey` | silver.product | Full rebuild |
| `dim_reseller` | `ResellerKey` | silver.reseller | Full rebuild |
| `dim_region` | `SalesTerritoryKey` | silver.region | Full rebuild |
| `dim_salesperson` | `EmployeeKey` | silver.salesperson | Full rebuild |
| `bridge_salesperson_region` | (`EmployeeKey`, `SalesTerritoryKey`) | silver.salespersonregion | Full rebuild |
| `fact_sales` | One order line (`SalesOrderNumber`, `ProductKey`) | silver.sales | Incremental MERGE |
| `fact_sales_target` | One salesperson-month (`EmployeeKey`, `month_start`) | silver.targets | Full rebuild |
| `agg_salesperson_month` | One salesperson-month (`EmployeeKey`, `month_start`) | `fact_sales`, bridge, `fact_sales_target` | Full rebuild |

- `fact_sales` measures: `Quantity`, `Sales`, `Cost`, `Profit` (= `Sales − Cost`), and `Unit_Price` (never summed).
  `SalesOrderNumber` stays in the fact as a degenerate dimension.
- `fact_sales_target` turns `EmployeeID` into `EmployeeKey` through `dim_salesperson`, so both facts
  share the same salesperson dimension. This is safe because `EmployeeID` is unique (Silver check DQ-005).
- `agg_salesperson_month` columns: `Target`, `covered_region_sales`, `variance`, `achievement_ratio`
  (a ratio, 1.0 = 100%: the name says what the value is, so nobody multiplies it by 100 twice)
  (see decisions G3 to G6).

### KPI definitions

| KPI | Definition | Can be summed across rows? |
|---|---|---|
| Revenue | `SUM(Sales)` | Yes |
| Cost | `SUM(Cost)` | Yes |
| Profit | `SUM(Profit)` | Yes |
| Margin % | `SUM(Profit) / SUM(Sales)` | No: computed at the grain of the query, never an average of row margins |
| Quantity | `SUM(Quantity)` | Yes |
| Orders | `COUNT(DISTINCT SalesOrderNumber)` | No: an order with products of two categories counts once in each |
| Average order value | Revenue / Orders | No |
| Average selling price | `SUM(Sales) / SUM(Quantity)` | No: never `AVG(Unit_Price)` |
| Active resellers | `COUNT(DISTINCT ResellerKey)` | No |
| YoY growth % | Revenue of a period / revenue of the same months one year earlier − 1 | No |
| Own sales (per salesperson) | `SUM(Sales)` by `fact_sales.EmployeeKey` | Yes: each order line has one salesperson |
| Covered region sales | Sales of the regions assigned to the salesperson | **No**: a region is covered by 3.9 salespeople on average |
| Target | `SUM(Target)` | Across months of one salesperson only (G4) |
| Target achievement % | `SUM(covered_region_sales) / SUM(Target)` | No: never an average of monthly `achievement_ratio` values |

### Decisions

#### G1. Star schema plus one aggregate table

- **Decision:** a star schema with two facts at their own grain, a bridge, and one aggregate
  table that compares sales with targets at salesperson-month grain.
- **Why:** sales (order line, daily) and targets (salesperson, monthly) have different grains and
  different salesperson keys. The comparison is where most mistakes happen: joining targets to
  order lines repeats each target on every line. Doing it once, in one checked table, removes that risk
  for every consumer.
- **Alternatives considered:**
  - *One big table:* targets do not fit its grain, and the many-to-many bridge would duplicate rows.
  - *Star schema only:* every consumer would rebuild the target comparison and the ratio KPIs themselves.
  - *Data Vault / 3NF:* too much structure for seven source tables.

#### G2. Source business keys, SCD type 1

- **Decision:** dimensions use the source keys (`ProductKey`, `ResellerKey`, ...) and keep only
  current attributes.
- **Why:** the source keys are stable integers, and the source has no business effective dates.
  An SCD type 2 based on load time would show "when we loaded it", not "when it became true".
  With type 1 and source keys, a change in a dimension never requires rewriting the fact.
- **Trade-off:** no attribute history. Bronze keeps every file version, so history can be built later.

#### G3. Targets are compared with the sales of the salesperson's regions

- **Decision:** target achievement uses `covered_region_sales` (sales of all regions assigned to the
  salesperson in `salespersonregion`), not the salesperson's own orders.
- **Why:** the source does not say what a target covers, so both options were measured against the
  targets for the same period, July 2017 to May 2020 ([profiling](#profiling-results), query 7):
  - covered region sales / target: between 0.98 and 1.25 for 14 of 18 salespeople,
    from 0.72 to 1.77 overall
  - own sales / target: from 0.02 to 1.55; the three regional managers reach 2% to 20%,
    and the Director of Sales has a target but no own sales at all
- **This is an inference from the data, not a given business rule.** It should be confirmed with
  the business if possible.
- **Own sales stay available** in `fact_sales` (by `EmployeeKey`) for U1, under a different name.

#### G4. No totals of targets or covered sales across salespeople; the company view is the Director

- **Decision:** targets and covered region sales are only compared per salesperson. There is no
  "total target" or "total achievement" across salespeople. The company-level comparison is the
  row of the Director of Sales.
- **Why:**
  - regions are covered by several salespeople (3.9 on average), so summing covered region sales
    counts the same sales several times
  - targets overlap the same way: Director 97.2M, regional managers 71.7M, sales representatives
    174.2M, against 77.5M of actual sales (query 7)
  - the Director covers all 10 regions, and the Director's covered region sales are exactly the
    total sales: 77,548,570 (query 8). Company achievement for July 2017 to May 2020 is 80%.
- **Guard:** a Gold data quality check fails if the Director of Sales no longer covers every region,
  because the company view would then be wrong.

#### G5. The bridge is used for coverage only

- **Decision:** `bridge_salesperson_region` is used for U5 and to compute `covered_region_sales`.
  It is not a record of where each salesperson sold, and there is no data quality rule that a sale
  must be in one of its salesperson's regions.
- **Why:** 19,169 of 57,851 order lines (33%) were sold by a salesperson in a region that is not
  assigned to them (query 3). The assignments have no dates, so they may describe the current
  situation only; the data cannot confirm this.
- **Known limitation:** achievement for 2017 to 2020 uses today's assignments. If assignments
  changed over time, historical achievement is an approximation.
- **Each `SalespersonRegion` file is the full list.** Silver uses only the newest file, so a
  removed assignment disappears. Keeping the newest version of each pair, as the other tables do,
  could never remove a pair, and coverage would only ever grow. A Gold check that every salesperson
  with a target covers at least one region catches a file that holds only some of the pairs.

#### G6. Months without sales data have no actual value, not zero

- **Decision:** in `agg_salesperson_month`, `covered_region_sales` is NULL for months outside the
  loaded period (before the first or after the last month in `fact_sales`); inside the loaded period,
  a month without sales is 0. A month without a target has `Target` NULL, not 0.
  The table has a row for every salesperson and month from the first to the last month of sales or
  targets, except rows that have neither a target nor sales data.
- **Why:** sales end on 2020-05-31, but targets continue to 2021-06 (9 salespeople) or 2021-12
  (9 salespeople) (queries 1 and 9). Showing 0% achievement for those months would mean "sold nothing"
  when the truth is "no data yet". The last loaded month is read from the data on every run.

#### G7. Year-over-year compares the same months

- **Decision:** YoY compares a period with the same months of the previous year (month by month,
  or year-to-date up to the last loaded month).
- **Why:** 2017 has only July to December and 2020 only January to May (query 1). Comparing
  whole calendar years would show growth and drops that are not real.

#### G8. Covered region sales are computed per region and month first

- **Decision:** `agg_salesperson_month` sums `fact_sales` by region and month, joins that to the
  bridge, then sums by salesperson and month.
- **Why:** joining the bridge to order lines would multiply 57,851 lines by up to 5 salespeople
  before summing. The result is the same, but larger and harder to check.

#### G9. Incremental load only where the data grows

- **Decision:** `fact_sales` is loaded with an incremental MERGE on (`SalesOrderNumber`, `ProductKey`),
  reading Silver rows with `_processed_at` later than the newest `_silver_processed_at` already in Gold.
  All other tables are fully rebuilt on every run.
- **Why:** `fact_sales` is the only table that grows with time, and the pattern is the same one
  already used from Bronze to Silver. The watermark is read from the Gold table itself, so a failed
  run is simply picked up by the next one. The other tables are small, and rebuilding the aggregate
  every time means it can never get out of step with the facts it depends on.
- **The watermark column is the one technical column in Gold.** Keeping it in `fact_sales` means the
  data and the watermark are written by the same MERGE. A separate watermark table would need a second
  write that can fail on its own; Change Data Feed would add version tracking for no gain at this size.
- **Checks cover the whole fact, not only the new rows.** The dimensions are rebuilt on every run, so an
  old fact row can lose its dimension row. The checks run on the table as it will be after the MERGE
  (existing rows plus new rows), on every run, also when there are no new rows.
- **No partitioning or clustering:** at this data size there is no measured need.

### Data quality checks

All checks run with `run_quality_checks` before writing, and are saved in `monitoring.dq_results`.

| Table | Checks |
|---|---|
| Every table | Primary key is unique |
| `fact_sales`, `fact_sales_target`, bridge | Every key exists in its dimension |
| `dim_date` | Covers every `OrderDate` and every target month |
| `fact_sales` | Row count, `SUM(Sales)` and `SUM(Cost)` equal silver.sales |
| `fact_sales_target` | Every target has a salesperson; `SUM(Target)` equals silver.targets |
| `agg_salesperson_month` | Target rows and `SUM(Target)` equal silver.targets; `SUM(covered_region_sales)` equals the sum over regions of (region sales × number of salespeople covering the region), so each sale is counted exactly once per covering salesperson; `covered_region_sales` is NULL exactly outside the loaded period (G6) |
| `dim_salesperson` | At most one Director of Sales (G4) |
| `bridge_salesperson_region` | The Director of Sales covers every region (G4); every salesperson with a target covers at least one region (G5) |

### Profiling results

Run on the Silver tables before the design was fixed (2026-11-15).
The queries are in [notebooks/analysis/gold_profiling.ipynb](../notebooks/analysis/gold_profiling.ipynb):
run it again after new data arrives, to check that the assumptions still hold.

| # | Question | Result |
|---|---|---|
| 1 | Date ranges | Sales 2017-07-01 to 2020-05-31; targets 2017-07-01 to 2021-12-01 |
| 2 | How many-to-many is the bridge? | Regions per salesperson: max 10, average 2.2. Salespeople per region: max 5, average 3.9 |
| 3 | Is a sale's salesperson assigned to the sale's region? | No for 19,169 of 57,851 order lines (33%) |
| 4 | Who has targets and own sales? | All 18 salespeople have targets; all except the Director of Sales have own sales |
| 5 | Does each order have one date, reseller, salesperson and region? | Yes, 0 orders with conflicts |
| 6 | Does the sale's region country match the reseller's country? | Yes, 0 differences |
| 7 | Which sales match the targets? | See below |
| 8 | Does the Director cover the whole company? | 10 of 10 regions; covered sales = total sales = 77,548,570 |
| 9 | Until when do targets go? | 2021-06 for 9 salespeople, 2021-12 for 9 |

Query 7, July 2017 to May 2020:

| Title | Salesperson | Target | Own sales | Covered region sales | Own / target | Covered / target |
|---|---|---:|---:|---:|---:|---:|
| Director of Sales | Brian Welcker | 97,200,000 | – | 77,548,570 | – | 0.80 |
| European Sales Manager | Amy Alberts | 9,700,000 | 737,568 | 10,288,626 | 0.08 | 1.06 |
| North American Sales Manager | Stephen Jiang | 61,150,000 | 1,073,651 | 65,868,919 | 0.02 | 1.08 |
| Pacific Sales Manager | Syed Abbas | 875,000 | 174,108 | 1,391,025 | 0.20 | 1.59 |
| Sales Representative | David Campbell | 12,025,000 | 3,614,761 | 12,004,822 | 0.30 | 1.00 |
| Sales Representative | Garrett Vargas | 13,125,000 | 3,486,102 | 13,875,633 | 0.27 | 1.06 |
| Sales Representative | Jae Pak | 6,750,000 | 8,099,817 | 8,410,883 | 1.20 | 1.25 |
| Sales Representative | Jillian Carson | 6,375,000 | 9,755,992 | 7,633,387 | 1.53 | 1.20 |
| Sales Representative | José Saraiva | 12,375,000 | 5,536,439 | 13,875,633 | 0.45 | 1.12 |
| Sales Representative | Linda Mitchell | 23,500,000 | 10,158,635 | 25,634,503 | 0.43 | 1.09 |
| Sales Representative | Lynn Tsoflias | 785,000 | 1,216,917 | 1,391,025 | 1.55 | 1.77 |
| Sales Representative | Michael Blythe | 20,350,000 | 8,952,751 | 21,987,348 | 0.44 | 1.08 |
| Sales Representative | Pamela Ansman-Wolfe | 30,600,000 | 3,187,720 | 30,005,939 | 0.10 | 0.98 |
| Sales Representative | Rachel Valdez | 1,750,000 | 1,681,208 | 1,877,743 | 0.96 | 1.07 |
| Sales Representative | Ranjit Varkey Chudukatil | 3,750,000 | 4,429,368 | 4,527,840 | 1.18 | 1.21 |
| Sales Representative | Shu Ito | 24,950,000 | 6,283,193 | 18,001,116 | 0.25 | 0.72 |
| Sales Representative | Tete Mensa-Annan | 11,100,000 | 2,184,211 | 12,004,822 | 0.20 | 1.08 |
| Sales Representative | Tsvi Reiter | 6,800,000 | 6,976,128 | 7,638,607 | 1.03 | 1.12 |

### Known limitations

- Target achievement uses today's region assignments for the whole history (G5).
- The rule that targets cover the salesperson's regions is inferred from the data (G3).
- Calendar years only: the source has no fiscal calendar.
- No attribute history in dimensions (G2).
- If the last loaded month is incomplete (sales only up to a day inside the month), its achievement
  looks too low: the data cannot tell a partial month from a complete one. Today the last month,
  May 2020, is complete.

---

## Operations

#### O1. One job, ordered by dependencies

- **Decision:** one Databricks job (`resources/adventureworks_pipeline.job.yml`) runs every step:
  `setup`, Bronze, the seven Silver tasks, then the Gold tasks. Each task waits only for the tasks
  whose tables it reads, so independent tasks run in parallel.
- **Why:** one run moves all layers forward together, so Gold is always built from the Silver of the
  same run. A failed task stops only the tasks after it. The dependencies are written in one file
  and reviewed like code.
- **Alternative considered:** one job per layer, each started by the previous one. More jobs to deploy
  and watch, and a layer could run on stale input.

#### O2. Every task is safe to rerun

- **Decision:** a run, a repeated run, or a repair of a failed run always gives the same result.
- **How:** Auto Loader checkpoints (Bronze), `MERGE` on business keys with the watermark read from the
  target table (`silver.sales`, `gold.fact_sales`), and full replacement everywhere else. The job
  allows one run at a time (`max_concurrent_runs: 1`), so two runs never write the same table, and
  every task reads tables that no other task is writing.
- **Why:** after a failure, the fix is always "fix the cause and run again", with no clean-up step.

#### O3. Monitoring

- **Decision:** every check writes one row to `monitoring.dq_results` (table, rule, number of bad rows,
  PASS or FAIL, time, job run id), also when it passes. A failed task sends an email to the user who
  deployed the bundle.
- **Why:** PASS rows prove that the checks ran, and show trends over time. The run id links each
  result to its run.
- **Known gaps:** the bad rows themselves are not stored, only their count (the task output shows up
  to 10). Row counts per run are not stored either, so a sudden drop in volume that breaks no rule
  is not detected.

#### O4. Environments, testing and deployment

- **Decision:**
  - the pipeline is deployed as code with a Databricks bundle (`databricks.yml`) to two targets, each
    with its own catalog: `dev` (`adventureworks`, development mode, deployed and started by hand)
    and `prod` (`adventureworks_prod`, production mode)
  - the catalog is a job parameter (`catalog`), so the notebooks are the same in both environments
  - the shared helpers have unit tests (pytest) that run on serverless compute through Databricks
    Connect, on the same engine as the job
  - every pull request runs `databricks bundle validate` and the unit tests in GitHub Actions, signed
    in as a service principal with permissions on the test catalog only; `main` accepts only pull requests with a
    green check
  - after a merge, the same workflow deploys `prod`, once a reviewer approves it in the GitHub
    environment `prod`. It signs in as a second service principal that has permissions only on
    `adventureworks_prod`; the prod job runs as that principal, never as a person
  - `prod` starts when new files arrive in its raw volume (file arrival trigger), the same event that
    means "new data" everywhere else in the design
- **Why:** a change is validated before it is merged, only merged and approved code reaches `prod`,
  and what runs there is exactly what is in the repository. Two service principals keep the
  identity that any pull request can use (CI) away from the one that can write production data.
  Running the tests on Databricks avoids the differences of a local Spark installation.
- **Alternatives considered:**
  - *A schedule instead of the file trigger:* runs when there is nothing new, or waits when there is.
  - *One service principal for CI and CD:* every pull request would run with an identity that can
    write to `prod`.
  - *Deploying `prod` from a laptop:* what runs in production could then differ from `main`.
  - pull requests that change pipeline code also run an **integration test**: CI deploys the pull
    request's code to a third target, `test` (catalog `adventureworks_test`), empties the catalog,
    loads a few synthetic files and checks the Silver and Gold tables against values worked out by
    hand. The CI service principal has permissions on this catalog only; it holds synthetic data, so
    it is emptied on every run
- **Why the integration test uses synthetic files, not a copy of the real data:** a handful of rows,
  each there for a reason (two versions of a product, `Color = NA`, a sale outside the salesperson's
  regions, a target after the last sales month), gives expected values that can be worked out by hand,
  and a failure points to one rule. The real data was checked once against the profiling results.
- **Not yet done:** the integration test covers one load; a second, incremental load (changed, new
  and removed rows) is next. Table definition changes are applied by hand in each catalog (S1).
- **Compute:** Databricks Free Edition runs on serverless compute only, so the job defines no
  clusters. The job itself stops a run after one hour (`timeout_seconds`), so a hanging task
  cannot run and cost indefinitely.
