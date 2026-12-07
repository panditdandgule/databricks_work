
from pyspark import pipelines as dp

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType,
    DateType
)


# --------------------------------------------------
# 1. Transaction source path
# --------------------------------------------------

SOURCE_PATH = "/Volumes/workspace/banking/banking_project_data/landing/transactions/"


# --------------------------------------------------
# 2. Define transaction source schema
# --------------------------------------------------

TRANSACTION_SCHEMA = StructType([
                StructField("transaction_id", StringType(), True),
                StructField("account_id", IntegerType(), True),
                StructField("customer_id", IntegerType(), True),
                StructField("transaction_type", StringType(), True),
                StructField("amount", DecimalType(18, 2), True),
                StructField("status", StringType(), True),
                StructField("transaction_date", DateType(), True),
                StructField("_rescued_data", StringType(), True)
            ])


# --------------------------------------------------
# 3. Define Bronze Transaction Streaming Table
# --------------------------------------------------

@dp.table(
    name="bronze_transactions",
    comment="Raw transaction records ingested from the banking landing zone."
)


def bronze_transactions():

    return (

        spark.readStream

        # Use Databricks Auto Loader
        .format("cloudFiles")

        # Source file format
        .option("cloudFiles.format", "csv")

        # CSV contains column names
        .option("header", "true")

        # Capture unexpected source fields
        .option("cloudFiles.schemaEvolutionMode", "rescue")

        # Apply explicit source schema
        .schema(TRANSACTION_SCHEMA)

        # Read transaction files
        .load(SOURCE_PATH)

        # Add ingestion timestamp
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

        # Capture source file path
        .withColumn(
            "_source_file",
            F.col("_metadata.file_name")
        )

    )
