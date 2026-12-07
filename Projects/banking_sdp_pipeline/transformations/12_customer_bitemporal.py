
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    TimestampType
)

# --------------------------------------------------
# 1. Source location
# --------------------------------------------------

CDC_SOURCE_PATH = (
    "/Volumes/workspace/banking/"
    "banking_project_data/landing/customer_bitemporal_cdc/"
)

# --------------------------------------------------
# 2. Explicit source schema
# --------------------------------------------------

CDC_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("effective_at", TimestampType(), True),
    StructField("recorded_at", TimestampType(), True)
])

# --------------------------------------------------
# 3. Read incoming CDC events
# --------------------------------------------------

@dp.table(
    name="customer_bitemporal_cdc_source",
    comment="Customer CDC events containing business time and system time."
)
def customer_bitemporal_cdc_source():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(CDC_SCHEMA)
        .load(CDC_SOURCE_PATH)
    )

# --------------------------------------------------
# 4. Create the bitemporal target table
# --------------------------------------------------

dp.create_streaming_table(
    name="silver_customers_bitemporal",
    comment="Customer history tracked across business time and system time."
)

# --------------------------------------------------
# 5. Apply bitemporal CDC
# --------------------------------------------------

dp.create_auto_cdc_flow(
    target="silver_customers_bitemporal",

    source="customer_bitemporal_cdc_source",

    keys=["customer_id"],

    # Business time
    sequence_by=F.col("effective_at"),

    # System time
    system_sequence_by=F.col("recorded_at"),

    # Handle delete events
    apply_as_deletes=F.expr("operation = 'DELETE'"),

    # Do not store CDC control column
    except_column_list=["operation"],

    # Enable bitemporal history
    stored_as_scd_type="bitemporal"
)
