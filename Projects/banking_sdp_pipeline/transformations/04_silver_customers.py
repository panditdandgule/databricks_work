
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_customers",
    comment="Cleaned and deduplicated customer data from the Bronze layer."
)
def silver_customers():

    # Step 1: Read the Bronze customer streaming table
    df = spark.readStream.table("bronze_customers")

    # Step 2: Clean customer name and city
    df = (
        df
        .withColumn(
            "customer_name",
            F.trim(F.col("customer_name"))
        )
        .withColumn(
            "city",
            F.trim(F.col("city"))
        )
    )

    # Step 3: Standardize customer status
    df = df.withColumn(
        "status",
        F.upper(F.trim(F.col("status")))
    )

    # Step 4: Replace missing or blank city with UNKNOWN
    df = df.withColumn(
        "city",
        F.when(
            F.col("city").isNull() | (F.col("city") == ""),
            F.lit("UNKNOWN")
        ).otherwise(F.col("city"))
    )

    # Step 5: Remove records with missing customer ID
    df = df.filter(
        F.col("customer_id").isNotNull()
    )

    # Step 6: Remove duplicate customer IDs
    df = df.dropDuplicates(["customer_id"])

    # Step 7: Add Silver processing timestamp
    df = df.withColumn(
        "_silver_processed_timestamp",
        F.current_timestamp()
    )

    # Step 8: Return the transformed DataFrame
    return df
