# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze Stream: Raw Ingestion from Event Hub
# MAGIC
# MAGIC Reads live station status events from Azure Event Hub through the
# MAGIC Kafka-compatible endpoint, parses the JSON payload against a fixed
# MAGIC schema, and appends the raw records with an ingestion timestamp to
# MAGIC the Bronze Delta table. No business transformations are applied at
# MAGIC this stage.

# COMMAND ----------

from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC Secrets come from a Databricks secret scope. Never hardcode storage
# MAGIC keys or connection strings in notebooks.

# COMMAND ----------

storage_key = dbutils.secrets.get(scope="metrobike", key="adls-access-key")
event_hub_connection_string = dbutils.secrets.get(
    scope="metrobike", key="eventhub-connection-string"
)

spark.conf.set(
    "fs.azure.account.key.stmetrobike001.dfs.core.windows.net",
    storage_key,
)

bronze_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/bronze/station_status"
checkpoint_path = "abfss://metrobike@stmetrobike001.dfs.core.windows.net/checkpoints/bronze_station_status"

# COMMAND ----------

kafka_options = {
    "kafka.bootstrap.servers": "ehns-metrobike.servicebus.windows.net:9093",
    "subscribe": "bike-events",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config":
        f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{event_hub_connection_string}";',
    "startingOffsets": "latest",
    "failOnDataLoss": "false"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the raw stream from Event Hub

# COMMAND ----------

raw_stream = (
    spark.readStream
         .format("kafka")
         .options(**kafka_options)
         .load()
)

# COMMAND ----------

json_stream = raw_stream.select(
    col("timestamp"),
    col("partition"),
    col("offset"),
    col("value").cast("string").alias("json_data")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse the JSON payload against a predefined schema

# COMMAND ----------

station_schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("num_ebikes_available", IntegerType(), True),
    StructField("num_bikes_disabled", IntegerType(), True),
    StructField("num_docks_disabled", IntegerType(), True),
    StructField("is_installed", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("legacy_id", StringType(), True),
    StructField("eightd_has_available_keys", BooleanType(), True)
])

# COMMAND ----------

bronze_stream = (
    json_stream
    .select(
        from_json(col("json_data"), station_schema).alias("station"),
        col("timestamp").alias("ingestion_time")
    )
    .select(
        "station.*",
        "ingestion_time"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to the Bronze Delta table
# MAGIC The checkpoint keeps the streaming query recoverable: after a
# MAGIC cluster restart, processing resumes from the last processed event.

# COMMAND ----------

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .start(bronze_path)
)

# COMMAND ----------

query.status
