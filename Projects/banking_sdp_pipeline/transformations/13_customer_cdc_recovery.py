
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

RECOVERY_PATH = (
    "/Volumes/workspace/banking/"
    "banking_project_data/landing/customer_recovery_cdc/"
)

RECOVERY_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("sequence_num", IntegerType(), True)
])


# 1. Read recovery CDC events

@dp.table(
    name="customer_recovery_cdc_source",
    comment="Recovery exercise source containing duplicate and delete events."
)
def customer_recovery_cdc_source():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(RECOVERY_SCHEMA)
        .load(RECOVERY_PATH)
    )


# 2. Create the CDC target

dp.create_streaming_table(
    name="silver_customers_recovery_test",
    comment="Customer CDC recovery test target."
)


# 3. Apply CDC changes

dp.create_auto_cdc_flow(
    target="silver_customers_recovery_test",
    source="customer_recovery_cdc_source",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["event_id", "operation"],
    stored_as_scd_type=1
)
