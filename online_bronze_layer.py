# Databricks notebook source
# MAGIC %md ### Widgets / parameters 

# COMMAND ----------

from pyspark.sql import functions as F
dbutils.widgets.text("catalog", "retail_lakehouse")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("storage_account", "namastesqlcentralindia1")
dbutils.widgets.text("raw_container", "ext-tables")
dbutils.widgets.text("checkpoint_container", "checkpoints")
dbutils.widgets.text("source_folder", "online_sales")
 
catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
storage_account = dbutils.widgets.get("storage_account")
raw_container = dbutils.widgets.get("raw_container")
checkpoint_container = dbutils.widgets.get("checkpoint_container")
source_folder = dbutils.widgets.get("source_folder")
 
source_path = f"abfss://{raw_container}@{storage_account}.dfs.core.windows.net/{source_folder}/"
checkpoint_path = f"abfss://{raw_container}@{storage_account}.dfs.core.windows.net/bronze/{source_folder}/_checkpoint/"
schema_location = f"abfss://{raw_container}@{storage_account}.dfs.core.windows.net/bronze/{source_folder}/_schema/"
bad_records_path = f"abfss://{raw_container}@{storage_account}.dfs.core.windows.net/bronze/{source_folder}/_bad_records/"
 
target_table = f"{catalog}.{bronze_schema}.online_orders_raw"
 
print(f"Source path      : {source_path}")
print(f"Checkpoint path  : {checkpoint_path}")
print(f"Schema location  : {schema_location}")
print(f"Target table     : {target_table}")

# COMMAND ----------

# MAGIC %md ### Ensure catalog/schema exist (idempotent — safe to run every time)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read with Auto Loader

# COMMAND ----------

raw_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("badRecordsPath", bad_records_path)
    .option("multiLine", "true")
    .load(source_path)
)
 
bronze_df = (
    raw_stream_df
    .withColumn("_source_file",  F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_system", F.lit("online_ecommerce"))
)

# COMMAND ----------

query = (
    bronze_df.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)
 


# COMMAND ----------

# MAGIC %skip
# MAGIC %sql
# MAGIC select * from retail_lakehouse.bronze.online_orders_raw

# COMMAND ----------

# MAGIC %skip
# MAGIC for t in ["retail_lakehouse.bronze.offline_customers", "retail_lakehouse.bronze.offline_products", "retail_lakehouse.bronze.offline_orders"]:
# MAGIC     print(f"\n=== {t} ===")
# MAGIC     spark.table(t).printSchema()