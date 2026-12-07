
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_account_summary",
    comment="Account-level reporting dataset with customer details and transaction summaries."
)
def gold_account_summary():

    # Step 1: Read Silver Accounts
    accounts = (
        spark.read.table("silver_accounts")
        .select(
            "account_id",
            "customer_id",
            "account_type",
            F.col("status").alias("account_status"),
            F.col("balance").alias("account_balance")
        )
    )

    # Step 2: Read Silver Customers
    customers = (
        spark.read.table("silver_customers")
        .select(
            "customer_id",
            F.col("customer_name"),
            F.col("city").alias("customer_city")
        )
    )

    # Step 3: Read successful Silver Transactions
    transactions = (
        spark.read.table("silver_transactions")
        .filter(F.col("status") == "SUCCESS")
    )

    # Step 4: Aggregate transactions at account level
    transaction_summary = (
        transactions
        .groupBy("account_id")
        .agg(
            F.countDistinct("transaction_id").alias("total_transactions"),

            F.sum(
                F.when(
                    F.col("transaction_type") == "DEPOSIT",
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_deposit_amount"),

            F.sum(
                F.when(
                    F.col("transaction_type") == "WITHDRAWAL",
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_withdrawal_amount"),

            F.sum(
                F.when(
                    F.col("transaction_type") == "TRANSFER",
                    F.col("amount")
                ).otherwise(F.lit(0))
            ).alias("total_transfer_amount"),

            F.max("transaction_date").alias("last_transaction_date")
        )
    )

    # Step 5: Join Accounts with Customers
    account_customer = (
        accounts
        .join(
            customers,
            on="customer_id",
            how="left"
        )
    )

    # Step 6: Join the account-level transaction summary
    account_summary = (
        account_customer
        .join(
            transaction_summary,
            on="account_id",
            how="left"
        )
    )

    # Step 7: Replace NULL transaction metrics with zero
    account_summary = (
        account_summary
        .withColumn(
            "total_transactions",
            F.coalesce(F.col("total_transactions"), F.lit(0))
        )
        .withColumn(
            "total_deposit_amount",
            F.coalesce(
                F.col("total_deposit_amount"),
                F.lit(0).cast("decimal(38,2)")
            )
        )
        .withColumn(
            "total_withdrawal_amount",
            F.coalesce(
                F.col("total_withdrawal_amount"),
                F.lit(0).cast("decimal(38,2)")
            )
        )
        .withColumn(
            "total_transfer_amount",
            F.coalesce(
                F.col("total_transfer_amount"),
                F.lit(0).cast("decimal(38,2)")
            )
        )
    )

    # Step 8: Add processing timestamp
    account_summary = account_summary.withColumn(
        "_gold_processed_timestamp",
        F.current_timestamp()
    )

    return account_summary
