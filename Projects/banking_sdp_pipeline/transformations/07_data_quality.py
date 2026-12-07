
from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ---------------------------------------------------------
# Helper function: Convert invalid records into DQ issue rows
# ---------------------------------------------------------

def create_issue_rows(
    df,
    dataset_name,
    key_column,
    rule_name,
    issue_message,
    condition
):
    return (
        df.filter(condition)
        .select(
            F.lit(dataset_name).alias("dataset_name"),

            F.coalesce(
                F.col(key_column).cast("string"),
                F.lit("UNKNOWN")
            ).alias("record_key"),

            F.lit(rule_name).alias("rule_name"),

            F.lit(issue_message).alias("issue_message"),

            F.col("_source_file").alias("source_file"),

            F.current_timestamp().alias("detected_at")
        )
    )


# ---------------------------------------------------------
# 1. Customer Data Quality
# ---------------------------------------------------------

@dp.table(
    name="dq_customer_issues",
    comment="Streaming table containing invalid customer records."
)
def dq_customer_issues():

    df = spark.readStream.table("bronze_customers")

    missing_customer_id = create_issue_rows(
        df,
        "customers",
        "customer_id",
        "missing_customer_id",
        "Customer ID is null",
        F.col("customer_id").isNull()
    )

    missing_customer_name = create_issue_rows(
        df,
        "customers",
        "customer_id",
        "missing_customer_name",
        "Customer name is null or blank",
        F.col("customer_name").isNull()
        | (F.trim(F.col("customer_name")) == "")
    )

    missing_city = create_issue_rows(
        df,
        "customers",
        "customer_id",
        "missing_city",
        "Customer city is null or blank",
        F.col("city").isNull()
        | (F.trim(F.col("city")) == "")
    )

    return (
        missing_customer_id
        .unionByName(missing_customer_name)
        .unionByName(missing_city)
    )


# ---------------------------------------------------------
# 2. Account Data Quality
# ---------------------------------------------------------

@dp.table(
    name="dq_account_issues",
    comment="Streaming table containing invalid account records."
)
def dq_account_issues():

    df = spark.readStream.table("bronze_accounts")

    missing_account_id = create_issue_rows(
        df,
        "accounts",
        "account_id",
        "missing_account_id",
        "Account ID is null",
        F.col("account_id").isNull()
    )

    missing_customer_id = create_issue_rows(
        df,
        "accounts",
        "account_id",
        "missing_customer_id",
        "Customer ID is null",
        F.col("customer_id").isNull()
    )

    invalid_balance = create_issue_rows(
        df,
        "accounts",
        "account_id",
        "invalid_balance",
        "Account balance is null or negative",
        F.col("balance").isNull()
        | (F.col("balance") < 0)
    )

    invalid_account_type = create_issue_rows(
        df,
        "accounts",
        "account_id",
        "invalid_account_type",
        "Account type is not SAVINGS or CURRENT",
        ~F.upper(F.trim(F.col("account_type"))).isin(
            "SAVINGS",
            "CURRENT"
        )
    )

    return (
        missing_account_id
        .unionByName(missing_customer_id)
        .unionByName(invalid_balance)
        .unionByName(invalid_account_type)
    )


# ---------------------------------------------------------
# 3. Transaction Data Quality
# ---------------------------------------------------------

@dp.table(
    name="dq_transaction_issues",
    comment="Streaming table containing invalid transaction records."
)
def dq_transaction_issues():

    df = spark.readStream.table("bronze_transactions")

    missing_transaction_id = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "missing_transaction_id",
        "Transaction ID is null",
        F.col("transaction_id").isNull()
    )

    missing_account_id = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "missing_account_id",
        "Account ID is null",
        F.col("account_id").isNull()
    )

    missing_customer_id = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "missing_customer_id",
        "Customer ID is null",
        F.col("customer_id").isNull()
    )

    invalid_amount = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "invalid_amount",
        "Transaction amount is null or not positive",
        F.col("amount").isNull()
        | (F.col("amount") <= 0)
    )

    invalid_transaction_type = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "invalid_transaction_type",
        "Transaction type is not recognized",
        ~F.upper(F.trim(F.col("transaction_type"))).isin(
            "DEPOSIT",
            "WITHDRAWAL",
            "TRANSFER"
        )
    )

    invalid_status = create_issue_rows(
        df,
        "transactions",
        "transaction_id",
        "invalid_status",
        "Transaction status is not recognized",
        ~F.upper(F.trim(F.col("status"))).isin(
            "SUCCESS",
            "FAILED",
            "PENDING"
        )
    )

    return (
        missing_transaction_id
        .unionByName(missing_account_id)
        .unionByName(missing_customer_id)
        .unionByName(invalid_amount)
        .unionByName(invalid_transaction_type)
        .unionByName(invalid_status)
    )


# ---------------------------------------------------------
# 4. Duplicate Business Key Data Quality
# ---------------------------------------------------------

@dp.materialized_view(
    name="dq_duplicate_business_keys",
    comment="Duplicate business keys found in Bronze datasets."
)
def dq_duplicate_business_keys():

    customers = (
        spark.read.table("bronze_customers")
        .filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .select(
            F.lit("customers").alias("dataset_name"),
            F.col("customer_id").cast("string").alias("record_key"),
            F.col("count").alias("duplicate_count")
        )
    )

    accounts = (
        spark.read.table("bronze_accounts")
        .filter(F.col("account_id").isNotNull())
        .groupBy("account_id")
        .count()
        .filter(F.col("count") > 1)
        .select(
            F.lit("accounts").alias("dataset_name"),
            F.col("account_id").cast("string").alias("record_key"),
            F.col("count").alias("duplicate_count")
        )
    )

    transactions = (
        spark.read.table("bronze_transactions")
        .filter(F.col("transaction_id").isNotNull())
        .groupBy("transaction_id")
        .count()
        .filter(F.col("count") > 1)
        .select(
            F.lit("transactions").alias("dataset_name"),
            F.col("transaction_id").cast("string").alias("record_key"),
            F.col("count").alias("duplicate_count")
        )
    )

    return (
        customers
        .unionByName(accounts)
        .unionByName(transactions)
    )


@dp.materialized_view(
    name="dq_account_customer_relationship",
    comment="Accounts that reference missing customers."
)
def dq_account_customer_relationship():

    accounts = spark.read.table("silver_accounts")

    customers = spark.read.table("silver_customers")

    invalid_accounts = accounts.join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )

    return (
        invalid_accounts
        .select(
            F.lit("accounts").alias("dataset_name"),
            F.col("account_id").cast("string").alias("record_key"),
            F.lit("missing_customer_reference").alias("rule_name"),
            F.lit(
                "Account customer ID does not exist in Silver Customers"
            ).alias("issue_message"),
            F.current_timestamp().alias("detected_at")
        )
    )
