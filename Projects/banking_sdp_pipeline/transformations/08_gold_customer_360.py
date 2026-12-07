
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_customer_360",
    comment="Customer 360 reporting dataset combining customer, account, and transaction information."
)
def gold_customer_360():

    # Step 1: Read Silver Customers
    customers = (
        spark.read.table("silver_customers")
        .select(
            "customer_id",
            "customer_name",
            "city",
            F.col("status").alias("customer_status")
        )
    )

    # Step 2: Read Silver Accounts
    accounts = spark.read.table("silver_accounts")

    # Step 3: Aggregate account information by customer
    account_summary = (
        accounts
        .groupBy("customer_id")
        .agg(
            F.countDistinct("account_id").alias("total_accounts"),
            F.sum("balance").alias("total_account_balance")
        )
    )

    # Step 4: Read Silver Transactions
    transactions = (
        spark.read.table("silver_transactions")
        .filter(F.col("status") == "SUCCESS")
    )

    # Step 5: Aggregate transaction information by customer
    transaction_summary = (
        transactions
        .groupBy("customer_id")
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

    # Step 6: Join Customers with Account Summary
    customer_account = customers.join(
        account_summary,
        on="customer_id",
        how="left"
    )

    # Step 7: Join the result with Transaction Summary
    customer_360 = customer_account.join(
        transaction_summary,
        on="customer_id",
        how="left"
    )

    # Step 8: Replace missing aggregate values with zero
    customer_360 = (
        customer_360
        .withColumn(
            "total_accounts",
            F.coalesce(F.col("total_accounts"), F.lit(0))
        )
        .withColumn(
            "total_account_balance",
            F.coalesce(
                F.col("total_account_balance"),
                F.lit(0).cast("decimal(38,2)")
            )
        )
        .withColumn(
            "total_transactions",
            F.coalesce(F.col("total_transactions"), F.lit(0))
        )
        .withColumn(
            "total_deposit_amount",
            F.coalesce(F.col("total_deposit_amount"), F.lit(0))
        )
        .withColumn(
            "total_withdrawal_amount",
            F.coalesce(F.col("total_withdrawal_amount"), F.lit(0))
        )
        .withColumn(
            "total_transfer_amount",
            F.coalesce(F.col("total_transfer_amount"), F.lit(0))
        )
    )

    # Step 9: Add Gold processing timestamp
    customer_360 = customer_360.withColumn(
        "_gold_processed_timestamp",
        F.current_timestamp()
    )

    # Step 10: Return final Gold DataFrame
    return customer_360
