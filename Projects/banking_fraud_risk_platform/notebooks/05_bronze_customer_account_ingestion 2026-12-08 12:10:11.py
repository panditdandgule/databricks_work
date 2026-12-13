# Databricks notebook source
# Notebook: 05_bronze_customer_account_ingestion
# Part of the Banking Fraud Risk Platform

# COMMAND ----------

dbutils.widgets.text("catalog_name","main","Unity Catalog Name")

catalog_name = dbutils.widgets.get("catalog_name")

print("Catalog:",catalog_name)

# COMMAND ----------

base_path =(f"/Volumes/{catalog_name}/bronze/project_files")

customer_master_path = (f"{base_path}/source/customers/customer_master")

customer_changes_path = (f"{base_path}/source/customers/customer_changes")

account_master_path = (f"{base_path}/source/accounts/account_master")

account_changes_path =(f"{base_path}/source/accounts/account_changes")

# COMMAND ----------

source_paths = [
    customer_master_path,
    customer_changes_path,
    account_master_path,
    account_changes_path
]

for path in source_paths:
    print(f"\nChecking: {path}")

    try:
        files = dbutils.fs.ls(path)

        for file in files:
            print(file.path)

    except Exception as e:
        print("Source path not found:", e)

# COMMAND ----------

datasets = {
    "customer_master": {
        "source": customer_master_path,
        "table": f"{catalog_name}.bronze.bronze_customers"
    },
    "customer_changes": {
        "source": customer_changes_path,
        "table": f"{catalog_name}.bronze.bronze_customer_changes"
    },
    "account_master": {
        "source": account_master_path,
        "table": f"{catalog_name}.bronze.bronze_accounts"
    },
    "account_changes": {
        "source": account_changes_path,
        "table": f"{catalog_name}.bronze.bronze_account_changes"
    }
}

for dataset_name, config in datasets.items():

    config["schema"] = (
        f"{base_path}/schemas/"
        f"{dataset_name}/autoloader"
    )

    config["checkpoint"] = (
        f"{base_path}/checkpoints/"
        f"{dataset_name}/autoloader"
    )

    print("\nDataset:", dataset_name)
    print("Source:", config["source"])
    print("Target:", config["table"])
    print("Schema:", config["schema"])
    print("Checkpoint:", config["checkpoint"])

# COMMAND ----------

from pyspark.sql.functions import (
    current_timestamp,
    input_file_name
)
from pyspark.sql import functions as F

def ingest_to_bronze(
    dataset_name,
    source_path,
    schema_path,
    checkpoint_path,
    table_name
):

    print(f"Starting ingestion: {dataset_name}")

    # Read source files using Auto Loader
    source_stream = (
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
            .load(source_path)
    )

    # Add ingestion metadata
    bronze_stream = (
        source_stream
            .withColumn(
                "ingestion_timestamp",
                current_timestamp()
            )
            .withColumn(
                "source_file_path",
                F.col("_metadata.file_name")
            )
    )

    # Write into Bronze Delta table
    query = (
        bronze_stream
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

    # Wait until currently available files are processed
    query.awaitTermination()

    print(f"Completed ingestion: {dataset_name}")
    print(f"Target table: {table_name}")

# COMMAND ----------

for dataset_name, config in datasets.items():

    ingest_to_bronze(
        dataset_name=dataset_name,
        source_path=config["source"],
        schema_path=config["schema"],
        checkpoint_path=config["checkpoint"],
        table_name=config["table"]
    )

# COMMAND ----------

for dataset_name, config in datasets.items():

    df = spark.table(config["table"])

    print(
        dataset_name,
        "=>",
        df.count(),
        "records"
    )

# COMMAND ----------

bronze_customers = spark.table(
    f"{catalog_name}.bronze.bronze_customers"
)

display(
    bronze_customers.select(
        "customer_id",
        "customer_name",
        "customer_age",
        "customer_segment",
        "customer_city",
        "customer_status",
        "kyc_status",
        "operation_type",
        "effective_timestamp",
        "ingestion_timestamp"
    )
)

# COMMAND ----------

bronze_customer_changes = spark.table(
    f"{catalog_name}.bronze.bronze_customer_changes"
)

display(
    bronze_customer_changes.select(
        "customer_id",
        "customer_segment",
        "customer_city",
        "customer_status",
        "operation_type",
        "effective_timestamp",
        "ingestion_timestamp"
    ).orderBy(
        "customer_id",
        "effective_timestamp"
    )
)

# COMMAND ----------

bronze_accounts = spark.table(
    f"{catalog_name}.bronze.bronze_accounts"
)

display(
    bronze_accounts.select(
        "account_id",
        "customer_id",
        "account_type",
        "account_balance",
        "account_currency",
        "account_status",
        "branch_id",
        "operation_type",
        "effective_timestamp"
    )
)

# COMMAND ----------

bronze_account_changes = spark.table(
    f"{catalog_name}.bronze.bronze_account_changes"
)

display(
    bronze_account_changes.select(
        "account_id",
        "customer_id",
        "account_balance",
        "account_status",
        "operation_type",
        "effective_timestamp",
        "ingestion_timestamp"
    ).orderBy(
        "account_id",
        "effective_timestamp"
    )
)

# COMMAND ----------

from pyspark.sql.functions import count

for table_name in [
    f"{catalog_name}.bronze.bronze_customers",
    f"{catalog_name}.bronze.bronze_customer_changes",
    f"{catalog_name}.bronze.bronze_accounts",
    f"{catalog_name}.bronze.bronze_account_changes"
]:

    print("\nTable:", table_name)

    df = spark.table(table_name)

    display(
        df.groupBy("operation_type")
          .agg(count("*").alias("record_count"))
    )

# COMMAND ----------

invalid_accounts = (
    bronze_accounts.alias("a")
        .join(
            bronze_customers.select(
                "customer_id"
            ).distinct().alias("c"),
            on="customer_id",
            how="left_anti"
        )
)

print(
    "Accounts with missing customers:",
    invalid_accounts.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'Customers' AS dataset, COUNT(*) AS total_records
# MAGIC FROM main.bronze.bronze_customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Customer Changes', COUNT(*)
# MAGIC FROM main.bronze.bronze_customer_changes
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Accounts', COUNT(*)
# MAGIC FROM main.bronze.bronze_accounts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Account Changes', COUNT(*)
# MAGIC FROM main.bronze.bronze_account_changes;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_segment,
# MAGIC     customer_city,
# MAGIC     customer_status,
# MAGIC     operation_type,
# MAGIC     effective_timestamp
# MAGIC FROM main.bronze.bronze_customer_changes
# MAGIC ORDER BY customer_id, effective_timestamp;

# COMMAND ----------

