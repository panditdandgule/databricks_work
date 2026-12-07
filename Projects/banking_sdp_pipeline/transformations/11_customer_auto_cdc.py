
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)


# --------------------------------------------------
# STEP 1: Define CDC source path and schema
# --------------------------------------------------

CDC_SOURCE_PATH = (
    "/Volumes/workspace/banking/"
    "banking_project_data/landing/customer_cdc/"
)

CDC_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("sequence_num", IntegerType(), True)
])


# --------------------------------------------------
# STEP 2: Create streaming CDC source
# --------------------------------------------------

@dp.table(
    name="customer_cdc_source",
    comment="Incoming customer insert, update and delete events."
)
def customer_cdc_source():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(CDC_SCHEMA)
        .load(CDC_SOURCE_PATH)
    )


# --------------------------------------------------
# STEP 3: Create SCD Type 1 target
# --------------------------------------------------

dp.create_streaming_table(
    name="silver_customers_scd1",
    comment="Customer table containing only the latest record."
)


# --------------------------------------------------
# STEP 4: Apply CDC changes using SCD Type 1
# --------------------------------------------------

dp.create_auto_cdc_flow(
    target="silver_customers_scd1",
    source="customer_cdc_source",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type=1
)


# --------------------------------------------------
# STEP 5: Create SCD Type 2 target
# --------------------------------------------------

dp.create_streaming_table(
    name="silver_customers_scd2",
    comment="Customer table preserving historical versions."
)


# --------------------------------------------------
# STEP 6: Apply CDC changes using SCD Type 2
# --------------------------------------------------

dp.create_auto_cdc_flow(
    target="silver_customers_scd2",
    source="customer_cdc_source",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type=2
)
