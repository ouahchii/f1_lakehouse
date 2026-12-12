# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: raw files become Delta tables
# MAGIC
# MAGIC * Auto Loader (`cloudFiles`) remembers which files it has loaded, so each snapshot is read once.
# MAGIC * Every column stays a **string**: no type guessing, no failures on odd values such as `\N`.
# MAGIC * Each row gets `_source_file`, `_snapshot_date` and `_ingested_at` for lineage.
# MAGIC * `trigger(availableNow=True)` is the streaming mode serverless compute supports: process what is new, then stop.

# COMMAND ----------

from pyspark.sql import functions as F
import re

VOLUME      = "/Volumes/workspace/f1_landing/raw"
CHECKPOINTS = "/Volumes/workspace/f1_landing/checkpoints"
BRONZE      = "workspace.f1_bronze"

TABLES = [
    "circuits", "constructors", "drivers", "seasons", "status", "races",
    "results", "sprint_results", "qualifying", "lap_times", "pit_stops",
    "driver_standings", "constructor_standings", "constructor_results",
    "red_flags", "safety_cars", "virtual_safety_cars",
    "fatal_accidents_drivers", "fatal_accidents_marshalls",
]

def clean_col(name):
    # Delta does not allow spaces etc. in column names; also strips the BOM
    # (an invisible character at the start of the two fatal_accidents files)
    name = name.replace("﻿", "").strip()
    return re.sub(r"[ ,;{}()\n\t=]+", "_", name)

# COMMAND ----------

for table in TABLES:
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")   # everything stays a string
        .option("multiLine", "true")                      # some text fields contain line breaks
        .option("quote", '"').option("escape", '"')
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{table}/schema")
        .load(f"{VOLUME}/{table}/")
    )

    # rename columns, then add metadata about where each row came from
    # (Auto Loader also infers a `snapshot_date` partition column from the folder name;
    #  silver drops it and keeps `_snapshot_date`)
    stream = stream.toDF(*[clean_col(c) for c in stream.columns])
    stream = (stream
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_snapshot_date",
            F.to_date(F.regexp_extract("_source_file", r"snapshot_date=([0-9-]+)", 1)))
        .withColumn("_ingested_at", F.current_timestamp()))

    (stream.writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/{table}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)          # process what is new, then stop
        .toTable(f"{BRONZE}.{table}")
        .awaitTermination())
    print("loaded", table)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'results' t, count(*) n FROM workspace.f1_bronze.results
# MAGIC UNION ALL SELECT 'lap_times', count(*) FROM workspace.f1_bronze.lap_times
# MAGIC UNION ALL SELECT 'pit_stops', count(*) FROM workspace.f1_bronze.pit_stops
# MAGIC UNION ALL SELECT 'races', count(*) FROM workspace.f1_bronze.races
