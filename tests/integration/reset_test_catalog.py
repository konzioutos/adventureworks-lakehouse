"""Empty the test catalog before an integration test run.

Drops every schema the pipeline uses in adventureworks_test (with their tables, volumes and
Auto Loader checkpoints), then creates an empty raw volume for the test files.

The rule "raw files are never deleted" is about real source data. The test catalog only ever
holds the synthetic files in tests/integration/data, so it is emptied on every run.

Run from the project folder:
    uv run --no-sync python tests/integration/reset_test_catalog.py

Connection: the same as the unit tests (tests/conftest.py).
"""

import os

from databricks.connect import DatabricksSession

CATALOG = "adventureworks_test"
SCHEMAS = ["raw", "bronze", "silver", "gold", "monitoring"]

# Never empty a real catalog by mistake
assert CATALOG.endswith("_test"), f"refusing to reset {CATALOG}: not a test catalog"

builder = DatabricksSession.builder.serverless()
if not os.environ.get("CI"):
    builder = builder.profile(os.environ.get("DATABRICKS_CONFIG_PROFILE", "adventureworks-dev"))
spark = builder.getOrCreate()

for schema in SCHEMAS:
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema} CASCADE")
    print(f"dropped {CATALOG}.{schema}")

spark.sql(f"CREATE SCHEMA {CATALOG}.raw")
spark.sql(f"CREATE VOLUME {CATALOG}.raw.files")
print(f"created an empty /Volumes/{CATALOG}/raw/files")
