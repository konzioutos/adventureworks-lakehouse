"""Spark session for the tests: Databricks Connect on serverless compute.

Run from the project folder with:
    uv run --no-sync pytest

--no-sync: a plain `uv run` would first make .venv match uv.lock exactly,
which removes the Jupyter packages VS Code installed for the notebooks.

The connection uses the Databricks CLI profile in DATABRICKS_CONFIG_PROFILE
(default: adventureworks-dev). The tests only build small DataFrames in memory:
they read and write no tables.
"""

import os

import pytest
from databricks.connect import DatabricksSession


@pytest.fixture(scope="session")
def spark():
    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE", "adventureworks-dev")
    return DatabricksSession.builder.profile(profile).serverless().getOrCreate()
