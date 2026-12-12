# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold: star schema and analytics tables
# MAGIC
# MAGIC Dimensions: `dim_driver`, `dim_constructor`, `dim_race`
# MAGIC Fact: `fact_results` (one row per driver per race, with win / podium / DNF flags)
# MAGIC Summaries: `driver_season_stats`, `constructor_season_stats`, `pit_stop_summary`, `driver_race_pace`, `driver_champions`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.dim_driver AS
# MAGIC SELECT driver_id, concat(forename, ' ', surname) AS driver_name, code, nationality, dob
# MAGIC FROM workspace.f1_silver.drivers;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.dim_constructor AS
# MAGIC SELECT constructor_id, name AS constructor_name, nationality
# MAGIC FROM workspace.f1_silver.constructors;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.dim_race AS
# MAGIC SELECT r.race_id, r.year, r.round, r.name AS race_name, r.date AS race_date,
# MAGIC        r.circuit_id, c.name AS circuit_name, c.country,
# MAGIC        r.sprint_date IS NOT NULL AS has_sprint
# MAGIC FROM workspace.f1_silver.races r
# MAGIC JOIN workspace.f1_silver.circuits c ON r.circuit_id = c.circuit_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.fact_results AS
# MAGIC SELECT res.result_id, res.race_id, ra.year, ra.round, ra.race_date,
# MAGIC        res.driver_id, res.constructor_id,
# MAGIC        res.grid, res.position, res.position_order, res.points, res.laps, st.status,
# MAGIC        coalesce(res.position = 1, false)               AS is_win,
# MAGIC        coalesce(res.position BETWEEN 1 AND 3, false)   AS is_podium,
# MAGIC        res.grid = 1                                    AS is_pole_start,
# MAGIC        NOT (st.status LIKE 'Did not%')                 AS is_start,
# MAGIC        NOT (st.status = 'Finished' OR st.status LIKE '+%Lap%' OR st.status LIKE 'Did not%') AS is_dnf,
# MAGIC        CASE WHEN res.grid > 0 AND res.position IS NOT NULL THEN res.grid - res.position END AS positions_gained,
# MAGIC        res.fastest_lap_ms
# MAGIC FROM workspace.f1_silver.results res
# MAGIC JOIN workspace.f1_gold.dim_race ra ON res.race_id = ra.race_id
# MAGIC JOIN workspace.f1_silver.status st ON res.status_id = st.status_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.driver_season_stats AS
# MAGIC SELECT f.year, f.driver_id, d.driver_name,
# MAGIC        sum(CAST(f.is_start AS INT))      AS races,
# MAGIC        sum(CAST(f.is_win AS INT))        AS wins,
# MAGIC        sum(CAST(f.is_podium AS INT))     AS podiums,
# MAGIC        sum(CAST(f.is_pole_start AS INT)) AS pole_starts,
# MAGIC        sum(CAST(f.is_dnf AS INT))        AS dnfs,
# MAGIC        sum(f.points)                     AS points_scored,
# MAGIC        round(avg(f.position), 2)         AS avg_finish
# MAGIC FROM workspace.f1_gold.fact_results f
# MAGIC JOIN workspace.f1_gold.dim_driver d ON f.driver_id = d.driver_id
# MAGIC GROUP BY f.year, f.driver_id, d.driver_name;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.constructor_season_stats AS
# MAGIC SELECT f.year, f.constructor_id, c.constructor_name,
# MAGIC        count(DISTINCT f.race_id)         AS races,
# MAGIC        sum(CAST(f.is_win AS INT))        AS wins,
# MAGIC        sum(CAST(f.is_podium AS INT))     AS podiums,
# MAGIC        sum(CAST(f.is_dnf AS INT))        AS dnfs,
# MAGIC        sum(f.points)                     AS points_scored
# MAGIC FROM workspace.f1_gold.fact_results f
# MAGIC JOIN workspace.f1_gold.dim_constructor c ON f.constructor_id = c.constructor_id
# MAGIC GROUP BY f.year, f.constructor_id, c.constructor_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Time spent in the pit lane per team and season (not just the stationary moment)
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.pit_stop_summary AS
# MAGIC WITH team AS (   -- pit_stops has no team column, so look it up (one row per driver per race)
# MAGIC   SELECT race_id, driver_id, max(constructor_id) AS constructor_id
# MAGIC   FROM workspace.f1_silver.results GROUP BY race_id, driver_id
# MAGIC )
# MAGIC SELECT ra.year, c.constructor_name,
# MAGIC        count(*)                                                 AS stops,
# MAGIC        round(percentile_approx(p.duration_ms, 0.5) / 1000, 2)   AS median_stop_s,
# MAGIC        round(percentile_approx(p.duration_ms, 0.1) / 1000, 2)   AS fast_stop_s
# MAGIC FROM workspace.f1_silver.pit_stops p
# MAGIC JOIN team t                          ON p.race_id = t.race_id AND p.driver_id = t.driver_id
# MAGIC JOIN workspace.f1_gold.dim_race ra   ON p.race_id = ra.race_id
# MAGIC JOIN workspace.f1_gold.dim_constructor c ON t.constructor_id = c.constructor_id
# MAGIC WHERE NOT p.is_long_stop AND p.duration_ms IS NOT NULL    -- ignore red-flag and repair "stops"
# MAGIC GROUP BY ra.year, c.constructor_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Average lap time on "racing" laps (<= 107% of the race median), as a gap to the fastest driver
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.driver_race_pace AS
# MAGIC WITH team AS (
# MAGIC   SELECT race_id, driver_id, max(constructor_id) AS constructor_id
# MAGIC   FROM workspace.f1_silver.results GROUP BY race_id, driver_id
# MAGIC ),
# MAGIC race_median AS (
# MAGIC   SELECT race_id, percentile_approx(milliseconds, 0.5) AS median_ms
# MAGIC   FROM workspace.f1_silver.lap_times GROUP BY race_id
# MAGIC ),
# MAGIC clean_laps AS (   -- drops in/out laps, safety cars, red-flag laps
# MAGIC   SELECT l.race_id, l.driver_id, l.milliseconds
# MAGIC   FROM workspace.f1_silver.lap_times l
# MAGIC   JOIN race_median m ON l.race_id = m.race_id
# MAGIC   WHERE l.milliseconds <= 1.07 * m.median_ms
# MAGIC ),
# MAGIC driver_pace AS (
# MAGIC   SELECT race_id, driver_id, count(*) AS clean_laps, avg(milliseconds) AS avg_ms
# MAGIC   FROM clean_laps GROUP BY race_id, driver_id
# MAGIC   HAVING count(*) >= 10
# MAGIC )
# MAGIC SELECT p.race_id, ra.year, ra.race_name, p.driver_id, d.driver_name,
# MAGIC        t.constructor_id, c.constructor_name, p.clean_laps,
# MAGIC        round(p.avg_ms / 1000, 3) AS avg_lap_s,
# MAGIC        round(100 * (p.avg_ms / min(p.avg_ms) OVER (PARTITION BY p.race_id) - 1), 2) AS pace_gap_pct
# MAGIC FROM driver_pace p
# MAGIC JOIN team t                               ON p.race_id = t.race_id AND p.driver_id = t.driver_id
# MAGIC JOIN workspace.f1_gold.dim_race ra        ON p.race_id = ra.race_id
# MAGIC JOIN workspace.f1_gold.dim_driver d       ON p.driver_id = d.driver_id
# MAGIC JOIN workspace.f1_gold.dim_constructor c  ON t.constructor_id = c.constructor_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.f1_gold.driver_champions AS
# MAGIC WITH last_race AS (   -- the final race of each season that has standings
# MAGIC   SELECT race_id, year FROM (
# MAGIC     SELECT race_id, year, row_number() OVER (PARTITION BY year ORDER BY round DESC) AS rn
# MAGIC     FROM workspace.f1_gold.dim_race
# MAGIC     WHERE race_id IN (SELECT race_id FROM workspace.f1_silver.driver_standings)
# MAGIC   ) x WHERE rn = 1
# MAGIC )
# MAGIC SELECT lr.year, s.driver_id, d.driver_name,
# MAGIC        s.points AS official_points, ss.points_scored AS summed_race_points, s.wins
# MAGIC FROM last_race lr
# MAGIC JOIN workspace.f1_silver.driver_standings s ON s.race_id = lr.race_id AND s.position = 1
# MAGIC JOIN workspace.f1_gold.dim_driver d         ON s.driver_id = d.driver_id
# MAGIC LEFT JOIN workspace.f1_gold.driver_season_stats ss ON ss.year = lr.year AND ss.driver_id = s.driver_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check against well-known facts: Michael Schumacher should have 91 wins and 155 podiums
# MAGIC SELECT d.driver_name, sum(wins) AS wins, sum(podiums) AS podiums, sum(pole_starts) AS pole_starts
# MAGIC FROM workspace.f1_gold.driver_season_stats s
# MAGIC JOIN workspace.f1_gold.dim_driver d USING (driver_id)
# MAGIC GROUP BY d.driver_name ORDER BY wins DESC LIMIT 10;
