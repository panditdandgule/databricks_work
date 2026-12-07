
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_transactions",
    comment="Cleaned, validated, and deduplicated banking transactions."
)
@dp.expect_or_drop(
    "valid_transaction_id",
    "transaction_id IS NOT NULL"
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
    "valid_transaction_amount",
    "amount IS NOT NULL AND amount > 0"
)
@dp.expect_or_drop(
    "valid_transaction_type",
    "transaction_type IN ('DEPOSIT', 'WITHDRAWAL', 'TRANSFER')"
)
@dp.expect_or_drop(
    "valid_transaction_status",
    "status IN ('SUCCESS', 'FAILED', 'PENDING')"
)
@dp.expect_or_drop(
    "valid_transaction_date",
    "transaction_date IS NOT NULL"
)
def silver_transactions():

    # Step 1: Read Bronze transactions as a stream
    df = spark.readStream.table("bronze_transactions")

    # Step 2: Standardize transaction type
    df = df.withColumn(
        "transaction_type",
        F.upper(F.trim(F.col("transaction_type")))
    )

    # Step 3: Standardize transaction status
    df = df.withColumn(
        "status",
        F.upper(F.trim(F.col("status")))
    )

    # Step 4: Remove duplicate transaction IDs
    df = df.dropDuplicates(["transaction_id"])

    # Step 5: Add Silver processing timestamp
    df = df.withColumn(
        "_silver_processed_timestamp",
        F.current_timestamp()
    )

    # Step 6: Return the transformed DataFrame
    return df
