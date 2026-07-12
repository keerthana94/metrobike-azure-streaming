# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver Transform: Cleaning and Enrichment
# MAGIC
# MAGIC Reads the Bronze stream, converts the Unix timestamp, derives
# MAGIC capacity, occupancy percentage, and a station status classification,
# MAGIC then enriches each record with station metadata (name, coordinates,
# MAGIC capacity) from the GBFS station information feed. The enriched
# MAGIC stream is written to the Silver Delta table.

# COMMAND ----------

import requests
from pyspark.sql.functions import col, from_unixtime, round, when

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

storage_key = dbutils.secrets.get(scope="metrobike", key="adls-access-key")

spark.conf.set(
    "fs.azure.account.key.stmetrobike001.dfs.core.windows.net",
    storage_key,
)

bronze_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/bronze/station_status"
silver_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/silver/station_status"
silver_checkpoint = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/checkpoints/silver_station_status"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the Bronze Delta table as a stream

# COMMAND ----------

bronze_stream = (
    spark.readStream
         .format("delta")
         .load(bronze_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fetch station metadata
# MAGIC The status feed has no descriptive attributes, so station name,
# MAGIC coordinates, and capacity come from the station information feed.

# COMMAND ----------

url = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"

response = requests.get(url)
stations = response.json()["data"]["stations"]

station_df = spark.createDataFrame(stations)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformations
# MAGIC * Convert the Unix `last_reported` value to a readable timestamp
# MAGIC * Derive total capacity from bikes plus docks
# MAGIC * Calculate occupancy percentage
# MAGIC * Classify station status: Empty (no bikes), Low Bikes (occupancy
# MAGIC   below 20%), Nearly Full (occupancy above 80%), otherwise Normal

# COMMAND ----------

silver_stream = (
    bronze_stream
    .withColumn(
        "last_reported_time",
        from_unixtime(col("last_reported"))
    )
    .withColumn(
        "total_capacity",
        col("num_bikes_available") + col("num_docks_available")
    )
    .withColumn(
        "occupancy_percentage",
        round(
            (col("num_bikes_available") / col("total_capacity")) * 100,
            2
        )
    )
    .withColumn(
        "station_status",
        when(col("num_bikes_available") == 0, "Empty")
        .when(col("occupancy_percentage") < 20, "Low Bikes")
        .when(col("occupancy_percentage") > 80, "Nearly Full")
        .otherwise("Normal")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the station dimension

# COMMAND ----------

station_dim = (
    station_df.select(
        "station_id",
        "name",
        "lat",
        "lon",
        "capacity"
    )
    .withColumnRenamed("name", "station_name")
    .withColumnRenamed("lat", "latitude")
    .withColumnRenamed("lon", "longitude")
    .withColumnRenamed("capacity", "station_capacity")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Join live data with station information

# COMMAND ----------

silver_enriched = (
    silver_stream.alias("s")
    .join(
        station_dim.alias("d"),
        on="station_id",
        how="left"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to the Silver Delta table

# COMMAND ----------

silver_query = (
    silver_enriched.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", silver_checkpoint)
        .start(silver_path)
)

# COMMAND ----------

silver_query.status
