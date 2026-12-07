
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

# --------------------------------------------------
# 1. Source path
# --------------------------------------------------

SOURCE_PATH = "/Volumes/workspace/banking/banking_project_data/landing/customers/"


# --------------------------------------------------
# 2. Define the customer source schema
# --------------------------------------------------

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("_rescued_data", StringType(), True)
])


# --------------------------------------------------
# 3. Define the Bronze Customer Streaming Table
# --------------------------------------------------

@dp.table(
    name="bronze_customers",
    comment="Raw customer data ingested from the banking landing zone."
)

def bronze_customers():

    return (
        spark.readStream

        # Use Databricks Auto Loader
        .format("cloudFiles")

        # Specify the incoming file format
        .option("cloudFiles.format", "csv")

        # CSV contains a header row
        .option("header", "true")

        # Send unexpected columns to rescued data
        .option("cloudFiles.schemaEvolutionMode", "rescue")

        # Specify the source schema
        .schema(CUSTOMER_SCHEMA)

        # Read files from the landing folder
        .load(SOURCE_PATH)

        # Add ingestion timestamp
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

        # Capture the source file name
        .withColumn(
            "_source_file",
            F.col("_metadata.file_name")
        )
    )
