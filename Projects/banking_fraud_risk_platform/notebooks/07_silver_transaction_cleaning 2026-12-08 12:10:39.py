# Databricks notebook source
# Notebook: 07_silver_transaction_cleaning
# Part of the Banking Fraud Risk Platform

# COMMAND ----------

dbutils.widgets.text(
    "catalog_name",
    "main",
    "Unity Catalog Name"
)

catalog_name = dbutils.widgets.get("catalog_name")

print("Catalog:", catalog_name)

# COMMAND ----------

bronze_table = (
    f"{catalog_name}.bronze.bronze_transactions"
)

silver_table = (
    f"{catalog_name}.silver.silver_transactions_cleaned"
)

quarantine_table = (
    f"{catalog_name}.silver.quarantine_transactions"
)

print("Bronze table:", bronze_table)
print("Silver table:", silver_table)
print("Quarantine table:", quarantine_table)

# COMMAND ----------

bronze_df = spark.table(bronze_table)

print("Bronze record count:", bronze_df.count())

display(bronze_df.limit(10))

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

mandatory_columns = [
    "transaction_id",
    "customer_id",
    "account_id",
    "transaction_amount",
    "transaction_currency",
    "transaction_type",
    "transaction_channel",
    "transaction_timestamp",
    "transaction_status"
]

null_summary = bronze_df.select(
    *[
        F.count(
            F.when(
                F.col(column_name).isNull(),
                1
            )
        ).alias(column_name)
        for column_name in mandatory_columns
    ]
)

display(null_summary)

# COMMAND ----------

silver_stage_df = (
    bronze_df

    # Standardize text identifiers
    .withColumn(
        "transaction_id",
        F.upper(F.trim(F.col("transaction_id")))
    )
    .withColumn(
        "customer_id",
        F.upper(F.trim(F.col("customer_id")))
    )
    .withColumn(
        "account_id",
        F.upper(F.trim(F.col("account_id")))
    )
    .withColumn(
        "merchant_id",
        F.upper(F.trim(F.col("merchant_id")))
    )

    # Standardize transaction attributes
    .withColumn(
        "transaction_currency",
        F.upper(F.trim(F.col("transaction_currency")))
    )
    .withColumn(
        "transaction_type",
        F.upper(F.trim(F.col("transaction_type")))
    )
    .withColumn(
        "transaction_channel",
        F.upper(F.trim(F.col("transaction_channel")))
    )
    .withColumn(
        "transaction_status",
        F.upper(F.trim(F.col("transaction_status")))
    )
    .withColumn(
        "transaction_location",
        F.initcap(F.trim(F.col("transaction_location")))
    )
    .withColumn(
        "source_system",
        F.upper(F.trim(F.col("source_system")))
    )
)

# COMMAND ----------

display(
    silver_stage_df.select(
        "transaction_id",
        "transaction_type",
        "transaction_channel",
        "transaction_status",
        "transaction_currency",
        "transaction_location"
    ).limit(20)
)

# COMMAND ----------

silver_validated_df = (
    silver_stage_df

    # Mandatory field validation
    .withColumn(
        "mandatory_validation_failed",
        F.expr("""
            transaction_id IS NULL OR transaction_id = ''
            OR customer_id IS NULL OR customer_id = ''
            OR account_id IS NULL OR account_id = ''
            OR transaction_amount IS NULL
            OR transaction_currency IS NULL
            OR transaction_currency = ''
            OR transaction_type IS NULL
            OR transaction_type = ''
            OR transaction_channel IS NULL
            OR transaction_channel = ''
            OR transaction_timestamp IS NULL
            OR transaction_status IS NULL
            OR transaction_status = ''
        """)
    )

    # Amount validation
    .withColumn(
        "amount_validation_failed",
        F.col("transaction_amount") <= 0
    )

    # Currency validation
    .withColumn(
        "currency_validation_failed",
        ~F.col("transaction_currency").isin("INR")
    )

    # Transaction type validation
    .withColumn(
        "type_validation_failed",
        ~F.col("transaction_type").isin(
            "DEBIT",
            "CREDIT",
            "TRANSFER"
        )
    )

    # Channel validation
    .withColumn(
        "channel_validation_failed",
        ~F.col("transaction_channel").isin(
            "UPI",
            "ATM",
            "MOBILE",
            "ONLINE",
            "BRANCH"
        )
    )

    # Transaction status validation
    .withColumn(
        "status_validation_failed",
        ~F.col("transaction_status").isin(
            "SUCCESS",
            "FAILED",
            "PENDING"
        )
    )

    # Future transaction timestamp validation
    .withColumn(
        "timestamp_validation_failed",
        F.col("transaction_timestamp") > F.current_timestamp()
    )
)

# COMMAND ----------

from functools import reduce

validation_flags = [
    "mandatory_validation_failed",
    "amount_validation_failed",
    "currency_validation_failed",
    "type_validation_failed",
    "channel_validation_failed",
    "status_validation_failed",
    "timestamp_validation_failed"
]

failure_conditions = [
    F.coalesce(
        F.col(flag),
        F.lit(False)
    )
    for flag in validation_flags
]

any_validation_failed = reduce(
    lambda x, y: x | y,
    failure_conditions
)

silver_validated_df = (
    silver_validated_df
        .withColumn(
            "is_valid",
            ~any_validation_failed
        )
        .withColumn(
            "validation_timestamp",
            F.current_timestamp()
        )
)

# COMMAND ----------

silver_validated_df = (
    silver_validated_df
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("mandatory_validation_failed"),
                    F.lit("MANDATORY_FIELD_MISSING")
                ),
                F.when(
                    F.col("amount_validation_failed"),
                    F.lit("INVALID_TRANSACTION_AMOUNT")
                ),
                F.when(
                    F.col("currency_validation_failed"),
                    F.lit("INVALID_CURRENCY")
                ),
                F.when(
                    F.col("type_validation_failed"),
                    F.lit("INVALID_TRANSACTION_TYPE")
                ),
                F.when(
                    F.col("channel_validation_failed"),
                    F.lit("INVALID_TRANSACTION_CHANNEL")
                ),
                F.when(
                    F.col("status_validation_failed"),
                    F.lit("INVALID_TRANSACTION_STATUS")
                ),
                F.when(
                    F.col("timestamp_validation_failed"),
                    F.lit("FUTURE_TRANSACTION_TIMESTAMP")
                )
            )
        )
)

# COMMAND ----------

valid_transactions = (
    silver_validated_df
        .filter(F.col("is_valid") == True)
        .drop(
            "mandatory_validation_failed",
            "amount_validation_failed",
            "currency_validation_failed",
            "type_validation_failed",
            "channel_validation_failed",
            "status_validation_failed",
            "timestamp_validation_failed",
            "is_valid",
            "quarantine_reason"
        )
)

# COMMAND ----------

invalid_transactions = (
    silver_validated_df
        .filter(F.col("is_valid") == False)
        .drop("is_valid")
)

# COMMAND ----------

total_records = bronze_df.count()

valid_count = valid_transactions.count()

invalid_count = invalid_transactions.count()

print("Total Bronze records:", total_records)
print("Valid transactions:", valid_count)
print("Invalid transactions:", invalid_count)

print(
    "Reconciliation:",
    valid_count + invalid_count == total_records
)

# COMMAND ----------

(
    valid_transactions.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table)
)

print("Silver table created:", silver_table)

# COMMAND ----------

(
    invalid_transactions.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(quarantine_table)
)

print("Quarantine table created:", quarantine_table)

# COMMAND ----------

silver_df = spark.table(silver_table)

quarantine_df = spark.table(quarantine_table)

print(
    "Silver records:",
    silver_df.count()
)

print(
    "Quarantine records:",
    quarantine_df.count()
)

# COMMAND ----------

display(
    silver_df
        .groupBy("transaction_channel")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum("transaction_amount").alias(
                "total_transaction_amount"
            ),
            F.avg("transaction_amount").alias(
                "average_transaction_amount"
            )
        )
        .orderBy(
            F.desc("total_transactions")
        )
)

# COMMAND ----------

display(
    silver_df
        .groupBy("transaction_status")
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("transaction_amount").alias(
                "total_amount"
            )
        )
)

# COMMAND ----------

display(
    silver_df
        .groupBy("transaction_type")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum("transaction_amount").alias(
                "total_amount"
            )
        )
)

# COMMAND ----------

cleaning_audit = [
    (
        "transactions",
        total_records,
        valid_count,
        invalid_count
    )
]

audit_schema = [
    "dataset_name",
    "total_records",
    "valid_records",
    "invalid_records"
]

cleaning_audit_df = (
    spark.createDataFrame(
        cleaning_audit,
        audit_schema
    )
    .withColumn(
        "processing_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "processing_status",
        F.when(
            F.col("invalid_records") == 0,
            "SUCCESS"
        ).otherwise("COMPLETED_WITH_ERRORS")
    )
)

display(cleaning_audit_df)

# COMMAND ----------

audit_table = (
    f"{catalog_name}.control.silver_transaction_cleaning_audit"
)

(
    cleaning_audit_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(audit_table)
)

# COMMAND ----------

test_transactions = [
    (
        "TXNTEST001", "CUST1001", "ACC2001",
        -500.0, "INR", "DEBIT", "UPI",
        "MER1001", "Mumbai", "2026-12-10 10:00:00",
        "SUCCESS"
    ),
    (
        "TXNTEST002", "CUST1002", "ACC2002",
        1000.0, "INR", "UNKNOWN", "ATM",
        "MER1002", "Pune", "2026-12-10 11:00:00",
        "SUCCESS"
    ),
    (
        "TXNTEST003", "CUST1003", "ACC2003",
        2000.0, "INR", "CREDIT", "INVALID",
        "MER1003", "Delhi", "2026-12-10 12:00:00",
        "SUCCESS"
    ),
    (
        "TXNTEST004", "CUST1004", "ACC2004",
        3000.0, "INR", "DEBIT", "UPI",
        "MER1004", "Mumbai", "2026-12-10 13:00:00",
        "UNKNOWN"
    )
]

test_columns = [
    "transaction_id",
    "customer_id",
    "account_id",
    "transaction_amount",
    "transaction_currency",
    "transaction_type",
    "transaction_channel",
    "merchant_id",
    "transaction_location",
    "transaction_timestamp",
    "transaction_status"
]

test_df = (
    spark.createDataFrame(
        test_transactions,
        test_columns
    )
    .withColumn(
        "transaction_timestamp",
        F.to_timestamp("transaction_timestamp")
    )
)

display(test_df)

# COMMAND ----------

test_cleaned = (
    test_df
        .withColumn(
            "amount_validation_failed",
            F.col("transaction_amount").isNull()
            | (F.col("transaction_amount") <= 0)
        )
        .withColumn(
            "type_validation_failed",
            ~F.col("transaction_type").isin(
                "DEBIT", "CREDIT", "TRANSFER"
            )
        )
        .withColumn(
            "channel_validation_failed",
            ~F.col("transaction_channel").isin(
                "UPI", "ATM", "MOBILE", "ONLINE", "BRANCH"
            )
        )
        .withColumn(
            "status_validation_failed",
            ~F.col("transaction_status").isin(
                "SUCCESS", "FAILED", "PENDING"
            )
        )
)

display(test_cleaned)

# COMMAND ----------

