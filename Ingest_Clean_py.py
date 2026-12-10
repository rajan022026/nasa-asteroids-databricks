# Databricks notebook source
import requests
print(requests.get("https://api.nasa.gov/neo/rest/v1/feed?api_key=9N6KNcc7MnWfTWf68jCPb8LTNNNTJktcGqbtGfKg").status_code)

# COMMAND ----------

import requests
import time
import pandas as pd
from datetime import date,timedelta
from pyspark.sql import functions as F

API_KEY='9N6KNcc7MnWfTWf68jCPb8LTNNNTJktcGqbtGfKg'
URL='https://api.nasa.gov/neo/rest/v1/feed?'
rawT='workspace.default.nasa_neo_raw'
cleanT='workspace.default.nasa_neo_clean'


# COMMAND ----------

rows = []
start = date.today() - timedelta(days=84)

for week in range(12):
    week_start = start + timedelta(days=7 * week)
    week_end = week_start + timedelta(days=6)

    params = {
        "start_date": week_start.isoformat(),
        "end_date": week_end.isoformat(),
        "api_key": API_KEY,
    }
    response = requests.get(URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    for day, asteroids in data["near_earth_objects"].items():
        for a in asteroids:
            approach = a["close_approach_data"][0]
            rows.append({
                "asteroid_id": a["id"],
                "name": a["name"],
                "close_approach_date": approach["close_approach_date"],
                "absolute_magnitude": a["absolute_magnitude_h"],
                "diameter_min_km": a["estimated_diameter"]["kilometers"]["estimated_diameter_min"],
                "diameter_max_km": a["estimated_diameter"]["kilometers"]["estimated_diameter_max"],
                "is_hazardous": a["is_potentially_hazardous_asteroid"],
                "velocity_kmh": approach["relative_velocity"]["kilometers_per_hour"],
                "miss_distance_km": approach["miss_distance"]["kilometers"],
                "miss_distance_lunar": approach["miss_distance"]["lunar"],
                "orbiting_body": approach["orbiting_body"],
            })
    time.sleep(1)

print("rows collected:", len(rows))

# COMMAND ----------

pdf = pd.DataFrame(rows).astype(str)
raw_df = spark.createDataFrame(pdf)
raw_df.write.format("delta").mode("overwrite").saveAsTable(rawT)
display(raw_df.limit(5))

# COMMAND ----------

rawT = spark.table(rawT)

clean = (
    raw
    .withColumn("close_approach_date", F.to_date("close_approach_date"))
    .withColumn("absolute_magnitude", F.col("absolute_magnitude").cast("double"))
    .withColumn("diameter_min_km", F.col("diameter_min_km").cast("double"))
    .withColumn("diameter_max_km", F.col("diameter_max_km").cast("double"))
    .withColumn("velocity_kmh", F.col("velocity_kmh").cast("double"))
    .withColumn("miss_distance_km", F.col("miss_distance_km").cast("double"))
    .withColumn("miss_distance_lunar", F.col("miss_distance_lunar").cast("double"))
    .withColumn("is_hazardous", F.lower(F.col("is_hazardous")) == "true")
)

clean = clean.dropDuplicates(["asteroid_id", "close_approach_date"])
clean = clean.dropna()
clean = clean.filter((F.col("diameter_max_km") > 0) & (F.col("orbiting_body") == "Earth"))

clean = clean.withColumn("avg_diameter_km", (F.col("diameter_min_km") + F.col("diameter_max_km")) / 2)
clean = clean.withColumn(
    "size_category",
    F.when(F.col("avg_diameter_km") < 0.05, "Small (<50 m)")
     .when(F.col("avg_diameter_km") < 0.3, "Medium (50-300 m)")
     .otherwise("Large (>300 m)")
)

print("rows before cleaning:", raw.count())
print("rows after cleaning: ", clean.count())

# COMMAND ----------

clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(cleanT)
display(spark.table(cleanT).limit(10))
spark.table(cleanT).printSchema()