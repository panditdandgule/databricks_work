
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_daily_transactions",
    comment="Daily transaction reporting with status counts and transaction-type amounts."
)
def gold_daily_transactions():

    # Step 1: Read validated Silver Transactions
    transactions = spark.read.table("silver_transactions")

    # Step 2: Group transactions by transaction date
    daily_summary = (
        transactions
        .groupBy("transaction_date")
        .agg(

            # Total number of unique transactions
            F.countDistinct("transaction_id").alias(
                "total_transactions"
            ),

            # Count successful transactions
            F.sum(
                F.when(
                    F.col("status") == "SUCCESS", 1
                ).otherwise(0)
            ).alias("successful_transactions"),

            # Count failed transactions
            F.sum(
                F.when(
                    F.col("status") == "FAILED", 1
                ).otherwise(0)
            ).alias("failed_transactions"),

            # Count pending transactions
            F.sum(
                F.when(
                    F.col("status") == "PENDING", 1
                ).otherwise(0)
            ).alias("pending_transactions"),

            # Total amount across all statuses
            F.sum("amount").alias(
                "total_transaction_amount"
            ),

            # Amount for successful transactions only
            F.sum(
                F.when(
                    F.col("status") == "SUCCESS",
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("successful_transaction_amount"),

            # Successful deposit amount
            F.sum(
                F.when(
                    (F.col("status") == "SUCCESS") &
                    (F.col("transaction_type") == "DEPOSIT"),
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_deposit_amount"),

            # Successful withdrawal amount
            F.sum(
                F.when(
                    (F.col("status") == "SUCCESS") &
                    (F.col("transaction_type") == "WITHDRAWAL"),
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_withdrawal_amount"),

            # Successful transfer amount
            F.sum(
                F.when(
                    (F.col("status") == "SUCCESS") &
                    (F.col("transaction_type") == "TRANSFER"),
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_transfer_amount")
        )
    )

    # Step 3: Add processing timestamp
    daily_summary = daily_summary.withColumn(
        "_gold_processed_timestamp",
        F.current_timestamp()
    )

    # Step 4: Return the final Gold dataset
    return daily_summary
