# Databricks notebook source
# Notebook: 04_bronze_transaction_ingestion
# Part of the Banking Fraud Risk Platform

# COMMAND ----------

# MAGIC %run "../notebooks/00_project_setup"

# COMMAND ----------

# Bronze target table
table_name = (
    f"{catalog_name}.bronze.bronze_transactions"
)
base_path = (
    f"/Volumes/{catalog_name}/bronze/"
    "project_files"
)

# Source transaction files
transaction_source_path = (
    f"{base_path}/source/transactions"
)

# Auto Loader schema tracking location
schema_path = (
    f"{base_path}/schemas/transactions/"
    "bronze_txn_autoloader"
)

# Auto Loader checkpoint location
checkpoint_path = (
    f"{base_path}/checkpoints/transactions/"
    "bronze_txn_autoloader"
)



print("Source:", transaction_source_path)
print("Schema:", schema_path)
print("Checkpoint:", checkpoint_path)

print("Target table:", table_name)

# COMMAND ----------

source_files = dbutils.fs.ls(transaction_source_path)
display(source_files)

# COMMAND ----------

transaction_stream = (
    spark.readStream
        .format("cloudFiles")
        .option(
            "cloudFiles.format",
            "parquet"
        )
        .option(
            "cloudFiles.schemaLocation",
            schema_path
        )
        .load(transaction_source_path)
)

# COMMAND ----------

transaction_stream.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

bronze_transaction_df = (
    transaction_stream
        .withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "source_file_path",
            F.col("_metadata.file_path")
        )
)

# COMMAND ----------

bronze_transaction_df.printSchema()

# COMMAND ----------

bronze_query = (
    bronze_transaction_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            checkpoint_path
        )
        .trigger(availableNow=True)
        .toTable(table_name)
)

bronze_query.awaitTermination()

# COMMAND ----------

bronze_df = spark.table(table_name)

total_records = bronze_df.count()

print("Bronze record count:", total_records)

# COMMAND ----------

from pyspark.sql.functions import (
    count,
    col
)

duplicate_transactions = (
    bronze_df
        .groupBy("transaction_id")
        .agg(
            count("*").alias("record_count")
        )
        .filter(
            col("record_count") > 1
        )
)

display(duplicate_transactions)

# COMMAND ----------

duplicate_record_count = (
    bronze_df.count()
    - bronze_df.select(
        "transaction_id"
    ).distinct().count()
)

print(
    "Duplicate records:",
    duplicate_record_count
)

# COMMAND ----------

display(
    bronze_df.select(
        "transaction_id",
        "customer_id",
        "account_id",
        "transaction_amount",
        "transaction_channel",
        "transaction_timestamp",
        "ingestion_timestamp",
        "batch_id",
        "source_file_path"
    ).limit(20)
)

# COMMAND ----------

display(
    bronze_df
        .groupBy("batch_id")
        .count()
        .orderBy("batch_id")
)

# COMMAND ----------

spark.sql("DESCRIBE TABLE main.bronze.bronze_transactions").display()

# COMMAND ----------

spark.sql('''
    SELECT
    transaction_channel,
    COUNT(*) AS total_records,
    SUM(transaction_amount) AS total_amount
FROM main.bronze.bronze_transactions
GROUP BY transaction_channel
ORDER BY total_records DESC
''').display()

# COMMAND ----------

