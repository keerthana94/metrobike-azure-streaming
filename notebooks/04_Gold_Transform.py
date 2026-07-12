# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold Transform: Business-Ready Data
# MAGIC
# MAGIC Reads the enriched Silver table, keeps only reporting columns with
# MAGIC business-friendly names, retains the latest record per station with
# MAGIC a window function, derives a rebalancing priority, and writes the
# MAGIC consolidated Gold Delta table that Synapse and Power BI consume.

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number, when

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

storage_key = dbutils.secrets.get(scope="metrobike", key="adls-access-key")

spark.conf.set(
    "fs.azure.account.key.stmetrobike001.dfs.core.windows.net",
    storage_key,
)

silver_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/silver/station_status"
gold_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/gold/current_station_status"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the Silver Delta table

# COMMAND ----------

silver_df = (
    spark.read
         .format("delta")
         .load(silver_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Select and rename business columns

# COMMAND ----------

gold_df = (
    silver_df.select(
        "station_name",
        "num_bikes_available",
        "num_docks_available",
        "num_ebikes_available",
        "occupancy_percentage",
        "station_status",
        "last_reported_time",
        "latitude",
        "longitude"
    )
    .withColumnRenamed("num_bikes_available", "available_bikes")
    .withColumnRenamed("num_docks_available", "available_docks")
    .withColumnRenamed("num_ebikes_available", "available_ebikes")
    .withColumnRenamed("last_reported_time", "last_updated")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keep only the latest record per station
# MAGIC Streaming produces many records per station over time. Dashboards
# MAGIC should show the current state, so records are ranked per station by
# MAGIC recency and only the newest one is kept.

# COMMAND ----------

windowSpec = Window.partitionBy("station_name") \
                   .orderBy(col("last_updated").desc())

gold_current = (
    gold_df
    .withColumn("rn", row_number().over(windowSpec))
    .filter(col("rn") == 1)
    .drop("rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Derive rebalancing priority
# MAGIC | Station status | Rebalancing priority |
# MAGIC |---|---|
# MAGIC | Empty | Critical |
# MAGIC | Low Bikes | High |
# MAGIC | Nearly Full | High |
# MAGIC | Normal | Normal |

# COMMAND ----------

gold_current = (
    gold_current
    .withColumn(
        "rebalancing_priority",
        when(col("station_status") == "Empty", "Critical")
        .when(col("station_status") == "Low Bikes", "High")
        .when(col("station_status") == "Nearly Full", "High")
        .otherwise("Normal")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the Gold Delta table

# COMMAND ----------

gold_current.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the output

# COMMAND ----------

gold_final = (
    spark.read
         .format("delta")
         .load(gold_path)
)

gold_final.printSchema()
gold_final.show(10, truncate=False)
