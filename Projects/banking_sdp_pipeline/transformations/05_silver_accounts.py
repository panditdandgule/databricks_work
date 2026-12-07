
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_accounts",
    comment="Cleaned and deduplicated account data from the Bronze layer."
)
@dp.expect_or_drop(
    "valid_account_id",
    "account_id IS NOT NULL"
)
@dp.expect_or_drop(
    "valid_customer_id",
    "customer_id IS NOT NULL"
)
@dp.expect_or_drop(
    "valid_balance",
    "balance IS NOT NULL AND balance >= 0"
)
@dp.expect_or_drop(
    "valid_account_type",
    "account_type IN ('SAVINGS', 'CURRENT')"
)
def silver_accounts():

    # Step 1: Read Bronze accounts as a stream
    df = spark.readStream.table("bronze_accounts")

    # Step 2: Trim and standardize account type
    df = df.withColumn(
        "account_type",
        F.upper(F.trim(F.col("account_type")))
    )

    # Step 3: Standardize account status
    df = df.withColumn(
        "status",
        F.upper(F.trim(F.col("status")))
    )

    # Step 4: Remove duplicate account IDs
    df = df.dropDuplicates(["account_id"])

    # Step 5: Add Silver processing timestamp
    df = df.withColumn(
        "_silver_processed_timestamp",
        F.current_timestamp()
    )

    # Step 6: Return the transformed DataFrame
    return df
