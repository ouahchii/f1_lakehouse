# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: typed, cleaned, de-duplicated
# MAGIC
# MAGIC Reads only the **latest snapshot** of each bronze table and overwrites its silver table (safe to re-run).
# MAGIC
# MAGIC Data quirks handled here:
# MAGIC * NULL is written as the literal text `\N` in the source.
# MAGIC * 1,979 duplicate lap-time rows (1988/1989 Brazilian GPs, some differing by 1 ms).
# MAGIC * 831 pit stops are stored as `m:ss.SSS` text, 3 have no milliseconds.
# MAGIC * Accident dates like `6/18/52` would be read by Spark as the year 2052.
# MAGIC * The event files (safety cars, red flags, VSC) identify a race by text, so they are linked to `race_id`; one race was renamed (2022 Brazilian GP is now the Sao Paulo GP).

# COMMAND ----------

from pyspark.sql import functions as F, Window
import re

BRONZE = "workspace.f1_bronze"
SILVER = "workspace.f1_silver"

def snake(name):
    # raceId -> race_id, fastestLapTime -> fastest_lap_time
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()

def latest(table):
    """Only the newest snapshot of a bronze table."""
    df = spark.table(f"{BRONZE}.{table}")
    newest = df.agg(F.max("_snapshot_date")).first()[0]
    return df.filter(F.col("_snapshot_date") == newest)

def null_clean(df):
    """Trim text; turn the literal \\N (and empty strings) into real NULLs."""
    cols = []
    for c, t in df.dtypes:
        if t == "string":
            v = F.trim(F.col(c))
            cols.append(F.when(v.isin("\\N", ""), None).otherwise(v).alias(c))
        else:
            cols.append(F.col(c))
    return df.select(cols)

def cast_cols(df, types):
    """try_cast gives NULL for a bad value instead of crashing the whole job."""
    for c, t in types.items():
        df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS {t})"))
    return df

def time_to_ms(c):
    """'1:27.452' or '1:13:40.641' -> milliseconds. Anything else -> NULL."""
    col = f"`{c}`"
    parts = f"split({col}, ':')"
    return F.expr(f"""
        CASE WHEN {col} RLIKE '^([0-9]+:){{0,2}}[0-9]+([.][0-9]+)?$' THEN
          CAST(ROUND((
              try_cast(element_at({parts}, -1) AS DOUBLE)
            + CASE WHEN size({parts}) >= 2 THEN 60   * try_cast(element_at({parts}, -2) AS DOUBLE) ELSE 0 END
            + CASE WHEN size({parts}) = 3  THEN 3600 * try_cast(element_at({parts}, 1)  AS DOUBLE) ELSE 0 END
          ) * 1000) AS BIGINT)
        END""")

def build(table, types):
    df = (null_clean(latest(table))
          .drop("_source_file", "_ingested_at", "snapshot_date"))   # drop Auto Loader's duplicate
    return cast_cols(df, types)

def write_silver(df, table):
    df = df.toDF(*[snake(c).lstrip("_") for c in df.columns])
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(f"{SILVER}.{table}"))
    print(f"{table:<28}{spark.table(f'{SILVER}.{table}').count():>10,} rows")

# COMMAND ----------

# Reference tables
write_silver(build("circuits",     {"circuitId": "int", "lat": "double", "lng": "double", "alt": "double"}), "circuits")
write_silver(build("constructors", {"constructorId": "int"}), "constructors")
write_silver(build("drivers",      {"driverId": "int", "number": "int", "dob": "date"}), "drivers")
write_silver(build("seasons",      {"year": "int"}), "seasons")
write_silver(build("status",       {"statusId": "int"}), "status")

# COMMAND ----------

race_types = {"raceId": "int", "year": "int", "round": "int", "circuitId": "int",
              "date": "date", "fp1_date": "date", "fp2_date": "date", "fp3_date": "date",
              "quali_date": "date", "sprint_date": "date"}
write_silver(build("races", race_types), "races")

# COMMAND ----------

res_types = {"resultId": "int", "raceId": "int", "driverId": "int", "constructorId": "int",
             "number": "int", "grid": "int", "position": "int", "positionOrder": "int",
             "points": "double", "laps": "int", "milliseconds": "bigint",
             "fastestLap": "int", "rank": "int", "fastestLapSpeed": "double", "statusId": "int"}

results = build("results", res_types).withColumn("fastestLapMs", time_to_ms("fastestLapTime"))
write_silver(results, "results")

# COMMAND ----------

# Lap times: the key of a lap is (race, driver, lap). Keep exactly one row per key.
lap_types = {"raceId": "int", "driverId": "int", "lap": "int", "position": "int", "milliseconds": "bigint"}
laps = build("lap_times", lap_types)
before = laps.count()

w = Window.partitionBy("raceId", "driverId", "lap").orderBy("milliseconds")
laps = laps.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

write_silver(laps, "lap_times")
print("duplicates removed:", before - spark.table(f"{SILVER}.lap_times").count())

# COMMAND ----------

pits = build("pit_stops", {"raceId": "int", "driverId": "int", "stop": "int", "lap": "int",
                           "milliseconds": "double"})
pits = (pits
    # 831 rows have the stop as '1:02.345' text, and 3 have no milliseconds: rebuild from duration
    .withColumn("duration_ms", F.coalesce(F.round("milliseconds").cast("bigint"), time_to_ms("duration")))
    # a few "stops" last many minutes (red flags, repairs). Flag them so averages stay honest
    .withColumn("is_long_stop", F.col("duration_ms") > 120000)
    .drop("milliseconds"))
write_silver(pits, "pit_stops")

# COMMAND ----------

q = build("qualifying", {"qualifyId": "int", "raceId": "int", "driverId": "int",
                         "constructorId": "int", "number": "int", "position": "int"})
for s in ["q1", "q2", "q3"]:
    q = q.withColumn(f"{s}Ms", time_to_ms(s))
write_silver(q, "qualifying")

sprint_types = {"resultId": "int", "raceId": "int", "driverId": "int", "constructorId": "int",
                "number": "int", "grid": "int", "position": "int", "positionOrder": "int",
                "points": "double", "laps": "int", "milliseconds": "bigint",
                "fastestLap": "int", "statusId": "int", "rank": "int"}
write_silver(build("sprint_results", sprint_types).withColumn("fastestLapMs", time_to_ms("fastestLapTime")),
             "sprint_results")

# COMMAND ----------

write_silver(build("driver_standings", {"driverStandingsId": "int", "raceId": "int", "driverId": "int",
                                        "points": "double", "position": "int", "wins": "int"}), "driver_standings")
write_silver(build("constructor_standings", {"constructorStandingsId": "int", "raceId": "int",
                                             "constructorId": "int", "points": "double",
                                             "position": "int", "wins": "int"}), "constructor_standings")
write_silver(build("constructor_results", {"constructorResultsId": "int", "raceId": "int",
                                           "constructorId": "int", "points": "double"}), "constructor_results")

# COMMAND ----------

# Event files identify a race by text such as '2022 Brazilian Grand Prix': attach race_id.
races_key = (spark.table(f"{SILVER}.races")
    .select("race_id", F.concat_ws(" ", F.col("year").cast("string"), F.col("name")).alias("race_key")))

def link_races(df):
    n = df.count()
    df = df.withColumn("race_key", F.when(F.col("Race") == "2022 Brazilian Grand Prix",
                                          F.lit("2022 São Paulo Grand Prix"))   # the race was renamed
                                    .otherwise(F.col("Race")))
    df = df.join(races_key, "race_key", "left").drop("race_key")
    assert df.count() == n, "join duplicated rows"
    print("   unmatched races:", df.filter("race_id IS NULL").count())
    return df

write_silver(link_races(build("red_flags", {"Lap": "int"})), "red_flags")
write_silver(link_races(build("safety_cars", {"Deployed": "int", "Retreated": "double", "FullLaps": "int"})), "safety_cars")
write_silver(link_races(build("virtual_safety_cars", {"Deployed": "int", "Retreated": "int", "FullLaps": "int"})),
             "virtual_safety_cars")

# Dates look like '6/18/52' (month/day/2-digit year). Spark would read 52 as 2052.
# Rule: a year up to 26 means 20xx, anything higher means 19xx.
def fix_date(c):
    pat = "'^([0-9]+)/([0-9]+)/([0-9]+)$'"
    m, d, y = (f"regexp_extract({c}, {pat}, {i})" for i in (1, 2, 3))
    yy = f"try_cast({y} AS INT)"
    return F.expr(f"""try_cast(concat(
        CASE WHEN {yy} <= 26 THEN 2000 + {yy} ELSE 1900 + {yy} END, '-', {m}, '-', {d}) AS DATE)""")

fatal_d = build("fatal_accidents_drivers", {"Age": "int"}).withColumn("accident_date", fix_date("Date_Of_Accident"))
fatal_m = build("fatal_accidents_marshalls", {"Age": "int"}).withColumn("accident_date", fix_date("Date_Of_Accident"))
write_silver(fatal_d.drop("Date_Of_Accident"), "fatal_accidents_drivers")
write_silver(fatal_m.drop("Date_Of_Accident"), "fatal_accidents_marshalls")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS stops, sum(CASE WHEN is_long_stop THEN 1 ELSE 0 END) AS long_stops,
# MAGIC        round(percentile_approx(duration_ms, 0.5) / 1000, 1) AS median_seconds
# MAGIC FROM workspace.f1_silver.pit_stops;
