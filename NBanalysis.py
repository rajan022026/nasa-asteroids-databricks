# Databricks notebook source
#loadNinspect
from pyspark.sql import functions as F

df = spark.table("workspace.default.nasa_neo_clean")
print("rows:", df.count(), "| columns:", len(df.columns))
df.printSchema()

# COMMAND ----------

#stats
display(df.select("absolute_magnitude", "avg_diameter_km", "velocity_kmh", "miss_distance_lunar").describe())

# COMMAND ----------

#missing values check
nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
display(nulls)

# COMMAND ----------

# share of hazardous asteroids 
display(
    df.groupBy("is_hazardous")
      .count()
      .withColumn("percent", F.round(F.col("count") / df.count() * 100, 1))
)

# COMMAND ----------

# hazardous vs the rest
display(
    df.groupBy("is_hazardous").agg(
        F.round(F.avg("avg_diameter_km") * 1000, 0).alias("avg_diameter_m"),
        F.round(F.avg("velocity_kmh"), 0).alias("avg_velocity_kmh"),
        F.round(F.avg("miss_distance_lunar"), 1).alias("avg_miss_distance_lunar"),
    )
)

# COMMAND ----------

#size vs. speed
import matplotlib.pyplot as plt

pdf = df.select("avg_diameter_km", "velocity_kmh", "is_hazardous").toPandas()
colors = pdf["is_hazardous"].map({True: "red", False: "steelblue"})
plt.figure(figsize=(7, 4))
plt.scatter(pdf["avg_diameter_km"], pdf["velocity_kmh"], c=colors, alpha=0.5)
plt.xscale("log")
plt.xlabel("Average diameter (km, log scale)")
plt.ylabel("Velocity (km/h)")
plt.title("Asteroid size vs speed (red = hazardous)")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Only 12.4% of the asteroids are flagged hazardous.
# MAGIC Hazardous ones are bigger on average.
# MAGIC Speed does not seem to depend on size.