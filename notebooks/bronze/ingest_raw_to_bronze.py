# Databricks notebook source
# MAGIC %md
# MAGIC # Raw -> Bronze
# MAGIC
# MAGIC Loads the CSV files from the raw volume into Bronze Delta tables using Auto Loader.
# MAGIC
# MAGIC - Raw files sit in the volume `adventureworks.raw.files` (e.g. `Sales.csv`). They are tab-delimited.
# MAGIC - All columns stay STRING. Types are set in Silver.
# MAGIC - The checkpoint remembers which files are already loaded, so a rerun only loads new files.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "adventureworks"
SCHEMA = "bronze"
RAW_PATH = f"/Volumes/{CATALOG}/raw/files"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

# bronze table name -> raw file name
TABLES = {
    "product": "Product.csv",
    "region": "Region.csv",
    "reseller": "Reseller.csv",
    "sales": "Sales.csv",
    "salesperson": "Salesperson.csv",
    "salespersonregion": "SalespersonRegion.csv",
    "targets": "Targets.csv",
}

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

# COMMAND ----------

def load_table(table, file_name):
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/{table}/schema")
        .option("header", "true")
        .option("delimiter", "\t")
        .option("pathGlobFilter", file_name)  # only read this table's file from the folder
        .load(RAW_PATH)
    )

    # Delta does not allow spaces in column names, e.g. "Unit Price" -> "Unit_Price"
    for col in df.columns:
        df = df.withColumnRenamed(col, col.strip().replace(" ", "_"))

    df = (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    (
        df.writeStream
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/{table}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.{SCHEMA}.{table}")
        .awaitTermination()
    )


# COMMAND ----------

for table, file_name in TABLES.items():
    print(f"Loading {file_name} -> {table}...")
    load_table(table, file_name)
    count = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    print(f"  {table}: {count} rows")
