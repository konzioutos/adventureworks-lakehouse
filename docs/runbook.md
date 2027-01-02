# Runbook

How to run, monitor and repair the pipeline. Design and reasoning: [design.md](design.md).

Two environments, each with its own catalog:

| | `dev` | `prod` |
|---|---|---|
| Catalog | `adventureworks` | `adventureworks_prod` |
| Raw files | `/Volumes/adventureworks/raw/files/` | `/Volumes/adventureworks_prod/raw/files/` |
| Deployed by | You, from a laptop | The CD workflow, after approval |
| Runs as | You | The service principal `adventureworks-prod` |
| Starts | By hand | When new files arrive |
| Job name | `[dev <user>] adventureworks_pipeline` | `adventureworks_pipeline` |

The examples use `dev`. For `prod`, use the catalog `adventureworks_prod`.

- [Run the pipeline](#run-the-pipeline)
- [Load new data](#load-new-data)
- [Monitor](#monitor)
- [When a run fails](#when-a-run-fails)
- [Rebuild a table](#rebuild-a-table)
- [Change a table definition](#change-a-table-definition)
- [Test with data safely](#test-with-data-safely)
- [Release a code change](#release-a-code-change)
- [Service principal credentials](#service-principal-credentials)
- [Known gaps](#known-gaps)

---

## Run the pipeline

**dev** runs when started:

```bash
databricks bundle deploy -t dev     # only after a code change
databricks bundle run adventureworks_pipeline -t dev
```

**prod** starts by itself when new files land in its raw volume. It waits until no file has arrived
for 2 minutes, so uploading several files starts one run. To run it by hand (e.g. after the first
deployment, when the files were already there): Jobs & Pipelines → `adventureworks_pipeline` →
**Run now**. Never deploy `prod` from a laptop: only the CD workflow does.

- The job runs the **deployed** copy of the notebooks, not the local files.
- One run at a time (`max_concurrent_runs: 1`). A run that starts during another one waits in a queue.
  A run is stopped after one hour.
- Every task is safe to rerun: Auto Loader remembers loaded files, incremental tables use `MERGE`
  on their keys, and all other tables are fully replaced.

## Load new data

1. Upload the file to the raw volume of the environment (see the table above) with a **new name**:
   `<Name>_YYYYMMDD.csv`, tab-delimited, same header as the original file
   (e.g. `Sales_20270115.csv`, `Product_20270115.csv`).
2. dev: run the job. prod: it starts by itself.

Rules:

- **Never overwrite or delete a raw file.** A file uploaded again under the same name is not
  loaded again, and Bronze, Silver and Gold are rebuilt from the raw files.
- A file only needs the rows that are new or changed. For each key, Silver keeps the version
  from the newest file (newest load; within one load, the file name that sorts last).
- **Exception: `SalespersonRegion` files are the full list.** Silver uses only the newest file, so
  it must contain every salesperson-region pair. A pair left out is removed: that is how a
  salesperson stops covering a region. A file with only some of the pairs makes the Gold check
  "Every salesperson with a target covers at least one region" fail, and Gold keeps its last good data.
- Other files cannot remove a row: see [Known gaps](#known-gaps).

## Monitor

| Where | What you find |
|---|---|
| Failure email | Sent to the user who deployed the bundle when any task fails |
| Jobs & Pipelines → run → task | The `print` output: rows read, inserted, updated, and for a failed check up to 10 of the bad rows |
| `monitoring.dq_results` | One row per check per run, PASS and FAIL, with the number of bad rows |

`databricks bundle run` prints only notebook exit values, not the `print` output: open the run
in the UI to see it.

```sql
-- Failed checks, newest first
SELECT checked_at, table_name, rule, bad_rows, run_id
FROM adventureworks.monitoring.dq_results
WHERE status = 'FAIL'
ORDER BY checked_at DESC;

-- The latest result of every check, per table
SELECT table_name, rule, status, bad_rows, checked_at
FROM adventureworks.monitoring.dq_results
QUALIFY checked_at = MAX(checked_at) OVER (PARTITION BY table_name)
ORDER BY table_name, rule;
```

- Order by `checked_at` (UTC), not by `run_id`: run ids do not increase over time.
- `run_id` opens the run in the UI: `<workspace URL>/jobs/runs/<run_id>`. It is NULL when a
  notebook was run by hand.
- The bad rows themselves are not stored, only their count. To see them all, run the check's
  condition yourself on the Silver or Gold data.

## When a run fails

A failed task stops the tasks that depend on it. The other branches of the job still finish.

### A data quality check failed

Nothing was written to that table: it still holds the result of the last good run.

1. Find the rule: the failure email links to the run; the task output names the rule and shows
   up to 10 bad rows. The same rule is in `dq_results` with `status = 'FAIL'`.
2. Decide where the problem is:
   - **Bad source data** (a wrong value, a duplicate key in one file, a key missing in a
     dimension): upload a corrected file under a new name, with the corrected rows only.
     It wins over the bad version because it is newer.
   - **A wrong rule or a bug**: fix the code, then [release the change](#release-a-code-change).
3. Run the job again. `silver.sales` and `gold.fact_sales` pick up the same rows again, because
   their watermark did not move.

Gold reconciliation checks (e.g. `fact_sales` DQ-007, row count and totals equal Silver) fail when
Silver lost rows that Gold still has, e.g. after a Silver rebuild. Then
[rebuild `gold.fact_sales`](#rebuild-a-table).

### The Bronze ingestion failed

- The task loads every table and fails at the end, naming the tables that failed. The other
  tables are loaded.
- A file with a **new column** stops Auto Loader on purpose. The task retries once after a minute
  and then loads the file with the new column. Silver reads named columns only, so a new column
  does not reach Silver until the Silver notebook and table are changed.
- A row with values that do not fit the columns keeps them in `_rescued_data`. The Silver check
  "No values in `_rescued_data`" then fails: fix the file and upload it under a new name.

### Any other failure

Read the error in the task output. After the fix, use **Repair run** in the UI (reruns the failed
task and the tasks after it) or start a new run: both are safe.

## Rebuild a table

| Table | How | What happens next run |
|---|---|---|
| Silver and Gold tables except the two below | Nothing to do | Fully replaced on every run |
| `silver.sales` | `TRUNCATE TABLE adventureworks.silver.sales` | All Bronze rows are new again; then `gold.fact_sales` re-merges all lines (same values) |
| `gold.fact_sales` | `TRUNCATE TABLE adventureworks.gold.fact_sales` | All Silver rows are loaded again |
| A Bronze table | Drop the table **and** its checkpoint folder, together (below) | The table is reloaded from every raw file |

Use `TRUNCATE`, not `DROP`: the table keeps its columns, comments and constraints.

Bronze rebuild (example: `sales`), from a notebook:

```python
spark.sql("DROP TABLE IF EXISTS adventureworks.bronze.sales")
dbutils.fs.rm("/Volumes/adventureworks/bronze/checkpoints/sales", recurse=True)
```

Only one of the two gives a wrong result: without the checkpoint the files are loaded twice
(duplicates); without the table the checkpoint says "already loaded" and the table stays empty.

## Change a table definition

Tables are created by `notebooks/setup/setup.ipynb` with `CREATE TABLE IF NOT EXISTS`, so a changed
definition is **not** applied to a table that already exists.

- **Add a column or a constraint:** `ALTER TABLE` by hand, and change `setup.ipynb` the same way so a
  new environment gets the same table.
- **Change a type or rebuild the table:** `DROP TABLE` and run the job. `setup` creates the table
  again and the notebook fills it. For `silver.sales` and `gold.fact_sales` this is a full reload.

Notebooks never create or alter tables: a column that is not in the table makes the write fail.

## Test with data safely

Raw files are never deleted, so **a test file is permanent data.**

- **Test a change:** upload a file that changes an existing row, check the result, then upload
  another file that restores the original values. The data ends exactly as before.
- **Do not test with new rows:** an inserted row can never be removed (see [Known gaps](#known-gaps)).
  Insert tests need a separate test catalog.

The incremental load of `fact_sales` was tested this way on 2027-01-01 (`Sales_20270101.csv`
changed one line, `Sales_20270102.csv` restored it).

## Release a code change

1. Branch from `main` (`feature/...`, `fix/...`, `docs/...`).
2. Optionally deploy the branch to `dev` and run the job to test it:
   `databricks bundle deploy -t dev` uploads the local files, committed or not.
3. Open a pull request. CI runs `databricks bundle validate` and the unit tests; `main` accepts
   only pull requests with a green check.
4. Merge. CI runs again on `main`, then the **deploy-prod** job waits for approval:
   Actions → the run → **Review deployments** → `prod` → **Approve and deploy**.
   Only a change that is merged and approved reaches `prod`. To not deploy a merge, reject it.
5. Deploy `dev` from `main` too, so it matches:

   ```bash
   git checkout main && git pull
   databricks bundle deploy -t dev
   ```

A pull request that changes pipeline code (`notebooks/`, `src/`, `resources/`, `tests/`, the bundle or
the workflow) also runs **integration-test**: CI deploys the pull request's code to the `test` target,
empties the catalog `adventureworks_test`, uploads the synthetic files in `tests/integration/data/step1`,
runs the job, and checks the tables with `tests/integration/test_step1.py`. It takes about 10 minutes.
Only one integration test runs at a time, because all pull requests share the test catalog.
Documentation-only pull requests skip it.

When it fails, open the failed step: *Run the pipeline* (a task failed: the Databricks run is linked in
the log) or *Check step 1* (the pipeline ran, but a table has a wrong value: pytest shows expected and
actual). The test catalog keeps the last test's tables, so they can be queried until the next test.

A deployment changes the job and the notebooks, not the data: the next `prod` run uses the new code.
A change to a table definition also needs the steps in [Change a table definition](#change-a-table-definition),
on the `prod` catalog.

Unit tests locally: `uv run --no-sync pytest`.

## Service principal credentials

| Service principal | Used by | Permissions | GitHub |
|---|---|---|---|
| `github-actions-ci` | CI (validate, unit and integration tests) | Workspace access, `ALL PRIVILEGES` on `adventureworks_test` only (synthetic data) | Repository secrets `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` |
| `adventureworks-prod` | CD (deploy) and the prod job | Workspace access, `ALL PRIVILEGES` on `adventureworks_prod` only | Environment `prod`: variable `PROD_DATABRICKS_CLIENT_ID`, secrets `PROD_DATABRICKS_CLIENT_SECRET` and `ALERT_EMAIL` |

Their OAuth secrets expire. Before the expiry date (shown on the service principal's **Secrets** tab):

1. Databricks: Settings → Identity and access → Service principals → the principal → Secrets →
   **Generate secret**.
2. GitHub: update the secret (repository secret for CI, environment `prod` secret for CD).
3. Rerun the last workflow run (Actions → the run → **Re-run jobs**); when it is green, delete the old
   secret in Databricks.

An expired secret shows up as the first step that signs in failing (*Validate the bundle* or
*Deploy the prod target*). The prod job keeps running on its own: it does not use the secret.

## Known gaps

- **A row cannot be removed** from any table except `salespersonregion` (whose files are the full
  list). Silver keeps the newest version of each key, a key that is missing from a new file keeps its
  old version, and raw files are never deleted. Products, resellers, regions and salespeople are
  referenced by sales, so removing them would break the facts anyway; targets are corrected, not removed.
- **The integration test covers one load (step 1) so far**: not yet a second, incremental load with
  changed, new and removed rows.
- **Table definition changes are not deployed.** `setup` creates missing tables but does not change
  existing ones, so a changed definition needs a manual `ALTER TABLE` or rebuild in each catalog.
