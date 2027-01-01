"""Spark session for the tests: Databricks Connect on serverless compute.

Run from the project folder with:
    uv run --no-sync pytest

--no-sync: a plain `uv run` would first make .venv match uv.lock exactly,
which removes the Jupyter packages VS Code installed for the notebooks.

Connection:
- Locally: the Databricks CLI profile in DATABRICKS_CONFIG_PROFILE (default: adventureworks-dev).
- In GitHub Actions (CI=true): the environment variables DATABRICKS_HOST, DATABRICKS_CLIENT_ID
  and DATABRICKS_CLIENT_SECRET of the CI service principal (.github/workflows/ci.yml).
  CI is checked, not DATABRICKS_HOST, because the VS Code Databricks extension sets
  DATABRICKS_HOST locally too.

The tests only build small DataFrames in memory: they read and write no tables.
"""

import os

import pytest
from databricks.connect import DatabricksSession


@pytest.fixture(scope="session")
def spark():
    builder = DatabricksSession.builder.serverless()
    if not os.environ.get("CI"):
        builder = builder.profile(os.environ.get("DATABRICKS_CONFIG_PROFILE", "adventureworks-dev"))
    return builder.getOrCreate()
