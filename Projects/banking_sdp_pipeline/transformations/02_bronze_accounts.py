
from pyspark import pipelines as dp

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType
)


# --------------------------------------------------
# 1. Account source path
# --------------------------------------------------

SOURCE_PATH = "/Volumes/workspace/banking/banking_project_data/landing/accounts/"


# --------------------------------------------------
# 2. Define account source schema
# --------------------------------------------------

ACCOUNT_SCHEMA = StructType([

    StructField("account_id", IntegerType(), True),

    StructField("customer_id", IntegerType(), True),

    StructField("account_type", StringType(), True),

    StructField("status", StringType(), True),

    StructField("balance", DecimalType(18, 2), True),

    StructField("_rescued_data", StringType(), True)

])


# --------------------------------------------------
# 3. Define Bronze Account Streaming Table
# --------------------------------------------------

@dp.table(

    name="bronze_accounts",

    comment="Raw account data ingested from the banking landing zone."

)


def bronze_accounts():

    return (

        spark.readStream

        # Use Databricks Auto Loader
        .format("cloudFiles")

        # Specify source file format
        .option("cloudFiles.format", "csv")

        # CSV contains header
        .option("header", "true")

        # Handle unexpected source columns
        .option("cloudFiles.schemaEvolutionMode", "rescue")

        # Apply explicit schema
        .schema(ACCOUNT_SCHEMA)

        # Read source account files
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
