-- Databricks notebook source
-- asteroids per day, split by hazardous, shows the daily pattern 
SELECT
  close_approach_date,
  is_hazardous,
  COUNT(*) AS asteroid_count
FROM workspace.default.nasa_neo_clean
GROUP BY close_approach_date, is_hazardous
ORDER BY close_approach_date;

-- COMMAND ----------

-- do bigger asteroids move faster or come closer? compares groups
SELECT
  size_category,
  COUNT(*)                           AS asteroid_count,
  ROUND(AVG(velocity_kmh), 0)        AS avg_velocity_kmh,
  ROUND(AVG(miss_distance_lunar), 1) AS avg_miss_distance_lunar
FROM workspace.default.nasa_neo_clean
GROUP BY size_category
ORDER BY asteroid_count DESC;

-- COMMAND ----------

-- 10 closest approaches ranking
SELECT
  name,
  close_approach_date,
  ROUND(miss_distance_lunar, 2)     AS miss_distance_lunar,
  ROUND(avg_diameter_km * 1000, 0)  AS avg_diameter_m,
  is_hazardous
FROM workspace.default.nasa_neo_clean
ORDER BY miss_distance_lunar ASC
LIMIT 10;

-- COMMAND ----------

-- counts by size and hazard , gives the dashboard filters the columns they need.
SELECT
  size_category,
  is_hazardous,
  close_approach_date,
  COUNT(*) AS asteroid_count
FROM workspace.default.nasa_neo_clean
GROUP BY size_category, is_hazardous, close_approach_date;

-- COMMAND ----------

