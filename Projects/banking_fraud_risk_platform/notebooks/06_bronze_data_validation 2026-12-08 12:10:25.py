# Databricks notebook source
# Notebook: 06_bronze_data_validation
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

base_path = (
    f"/Volumes/{catalog_name}/bronze/"
    "project_files"
)

# Bronze source tables
customer_table = (
    f"{catalog_name}.bronze.bronze_customers"
)

customer_changes_table = (
    f"{catalog_name}.bronze.bronze_customer_changes"
)

account_table = (
    f"{catalog_name}.bronze.bronze_accounts"
)

account_changes_table = (
    f"{catalog_name}.bronze.bronze_account_changes"
)

# Validation output tables
valid_schema = f"{catalog_name}.silver"

quarantine_path = (
    f"{base_path}/quarantine/bronze_validation"
)

print("Customer table:", customer_table)
print("Account table:", account_table)
print("Quarantine path:", quarantine_path)

# COMMAND ----------

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.silver"
)

dbutils.fs.mkdirs(quarantine_path)

print("Silver schema and quarantine folder are ready.")

# COMMAND ----------

bronze_customers = spark.table(customer_table)
bronze_customer_changes = spark.table(customer_changes_table)

bronze_accounts = spark.table(account_table)
bronze_account_changes = spark.table(account_changes_table)

print("CUSTOMER MASTER")
bronze_customers.printSchema()

print("CUSTOMER CHANGES")
bronze_customer_changes.printSchema()

print("ACCOUNT MASTER")
bronze_accounts.printSchema()

print("ACCOUNT CHANGES")
bronze_account_changes.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce

# COMMAND ----------

def add_null_validation(
    df,
    mandatory_columns
):
    """
    Identifies records with null or blank
    mandatory columns.
    """

    null_conditions = []

    for column_name in mandatory_columns:

        condition = (
            F.col(column_name).isNull()
            | (
                F.trim(
                    F.col(column_name).cast("string")
                ) == ""
            )
        )

        null_conditions.append(condition)

    invalid_condition = reduce(
        lambda x, y: x | y,
        null_conditions
    )

    return (
        df.withColumn(
            "null_validation_failed",
            invalid_condition
        )
    )

# COMMAND ----------

def add_duplicate_validation(
    df,
    key_columns
):

    window_spec = (
        Window
        .partitionBy(*key_columns)
        .orderBy(
            F.col("ingestion_timestamp").desc(),
            F.col("source_file_path").desc()
        )
    )

    return (
        df.withColumn(
            "duplicate_rank",
            F.row_number().over(window_spec)
        )
        .withColumn(
            "duplicate_validation_failed",
            F.col("duplicate_rank") > 1
        )
    )

# COMMAND ----------

def add_duplicate_validation(
    df,
    key_columns
):

    window_spec = (
        Window
        .partitionBy(*key_columns)
        .orderBy(
            F.col("ingestion_timestamp").desc(),
            F.col("source_file_path").desc()
        )
    )

    return (
        df.withColumn(
            "duplicate_rank",
            F.row_number().over(window_spec)
        )
        .withColumn(
            "duplicate_validation_failed",
            F.col("duplicate_rank") > 1
        )
    )

# COMMAND ----------

customer_mandatory_columns = [
    "customer_id",
    "customer_name",
    "customer_age",
    "customer_city"
]

customer_segment_values = [
    "STANDARD",
    "PREMIUM",
    "VIP"
]

customer_status_values = [
    "ACTIVE",
    "INACTIVE"
]

kyc_status_values = [
    "VERIFIED",
    "PENDING"
]

# COMMAND ----------

customer_validated = add_null_validation(
    bronze_customers,
    customer_mandatory_columns
)

customer_validated = add_duplicate_validation(
    customer_validated,
    ["customer_id"]
)

customer_validated = (
    customer_validated
        .withColumn(
            "segment_validation_failed",
            ~F.col("customer_segment").isin(
                customer_segment_values
            )
        )
        .withColumn(
            "status_validation_failed",
            ~F.col("customer_status").isin(
                customer_status_values
            )
        )
        .withColumn(
            "kyc_validation_failed",
            ~F.col("kyc_status").isin(
                kyc_status_values
            )
        )
)

# COMMAND ----------

customer_validated = (
    customer_validated
        .withColumn(
            "is_valid",
            ~(
                F.col("null_validation_failed")
                | F.col("duplicate_validation_failed")
                | F.col("segment_validation_failed")
                | F.col("status_validation_failed")
                | F.col("kyc_validation_failed")
            )
        )
        .withColumn(
            "validation_timestamp",
            F.current_timestamp()
        )
)

# COMMAND ----------

valid_customers = (
    customer_validated
        .filter(F.col("is_valid"))
        .drop(
            "null_validation_failed",
            "duplicate_validation_failed",
            "duplicate_rank",
            "segment_validation_failed",
            "status_validation_failed",
            "kyc_validation_failed",
            "is_valid"
        )
)

invalid_customers = (
    customer_validated
        .filter(~F.col("is_valid"))
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("null_validation_failed"),
                    F.lit("MANDATORY_FIELD_MISSING")
                ),
                F.when(
                    F.col("duplicate_validation_failed"),
                    F.lit("DUPLICATE_CUSTOMER_ID")
                ),
                F.when(
                    F.col("segment_validation_failed"),
                    F.lit("INVALID_CUSTOMER_SEGMENT")
                ),
                F.when(
                    F.col("status_validation_failed"),
                    F.lit("INVALID_CUSTOMER_STATUS")
                ),
                F.when(
                    F.col("kyc_validation_failed"),
                    F.lit("INVALID_KYC_STATUS")
                )
            )
        )
)

# COMMAND ----------

print("Valid customers:", valid_customers.count())
print("Invalid customers:", invalid_customers.count())

# COMMAND ----------

customer_changes_validated = add_null_validation(
    bronze_customer_changes,
    [
        "customer_id",
        "customer_name",
        "effective_timestamp",
        "operation_type"
    ]
)

customer_changes_validated = add_duplicate_validation(
    customer_changes_validated,
    [
        "customer_id",
        "effective_timestamp",
        "operation_type"
    ]
)

customer_changes_validated = (
    customer_changes_validated
        .withColumn(
            "operation_validation_failed",
            ~F.col("operation_type").isin(
                "INSERT",
                "UPDATE",
                "DELETE"
            )
        )
        .withColumn(
            "is_valid",
            ~(
                F.col("null_validation_failed")
                | F.col("duplicate_validation_failed")
                | F.col("operation_validation_failed")
            )
        )
        .withColumn(
            "validation_timestamp",
            F.current_timestamp()
        )
)

# COMMAND ----------

valid_customer_changes = (
    customer_changes_validated
        .filter(F.col("is_valid"))
        .drop(
            "null_validation_failed",
            "duplicate_validation_failed",
            "duplicate_rank",
            "operation_validation_failed",
            "is_valid"
        )
)

invalid_customer_changes = (
    customer_changes_validated
        .filter(~F.col("is_valid"))
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("null_validation_failed"),
                    F.lit("MANDATORY_FIELD_MISSING")
                ),
                F.when(
                    F.col("duplicate_validation_failed"),
                    F.lit("DUPLICATE_CUSTOMER_EVENT")
                ),
                F.when(
                    F.col("operation_validation_failed"),
                    F.lit("INVALID_OPERATION_TYPE")
                )
            )
        )
)

# COMMAND ----------

print(
    "Valid customer changes:",
    valid_customer_changes.count()
)

print(
    "Invalid customer changes:",
    invalid_customer_changes.count()
)

# COMMAND ----------

def resolve_column(df, candidates):
    for name in candidates:
        if name in df.columns:
            return name

    raise ValueError(
        f"None of these columns exist: {candidates}. "
        f"Available columns: {df.columns}"
    )

account_id_col = resolve_column(
    bronze_accounts,
    ["account_id"]
)

account_customer_col = resolve_column(
    bronze_accounts,
    ["customer_id"]
)

account_type_col = resolve_column(
    bronze_accounts,
    ["account_type"]
)

account_status_col = resolve_column(
    bronze_accounts,
    ["account_status", "status"]
)

account_balance_col = resolve_column(
    bronze_accounts,
    ["account_balance", "balance"]
)

print("Account ID:", account_id_col)
print("Customer ID:", account_customer_col)
print("Account type:", account_type_col)
print("Account status:", account_status_col)
print("Account balance:", account_balance_col)

# COMMAND ----------

account_validated = add_null_validation(
    bronze_accounts,
    [
        account_id_col,
        account_customer_col,
        account_type_col,
        account_status_col,
        account_balance_col
    ]
)

account_validated = add_duplicate_validation(
    account_validated,
    [account_id_col]
)

account_validated = (
    account_validated
        .withColumn(
            "account_type_validation_failed",
            ~F.col(account_type_col).isin(
                "SAVINGS",
                "CURRENT",
                "SALARY"
            )
        )
        .withColumn(
            "account_status_validation_failed",
            ~F.col(account_status_col).isin(
                "ACTIVE",
                "DORMANT",
                "CLOSED"
            )
        )
        .withColumn(
            "balance_validation_failed",
            F.col(account_balance_col) < 0
        )
)

# COMMAND ----------

customer_ids = (
    bronze_customers
        .select("customer_id")
        .distinct()
)

account_validated = (
    account_validated
        .join(
            customer_ids.withColumn(
                "customer_found",
                F.lit(True)
            ),
            account_validated[account_customer_col]
            == customer_ids["customer_id"],
            "left"
        )
        .withColumn(
            "referential_validation_failed",
            F.col("customer_found").isNull()
        )
        .drop(
            "customer_id",
            "customer_found"
        )
)

# COMMAND ----------

account_validated = (
    account_validated
        .withColumn(
            "is_valid",
            ~(
                F.col("null_validation_failed")
                | F.col("duplicate_validation_failed")
                | F.col("account_type_validation_failed")
                | F.col("account_status_validation_failed")
                | F.col("balance_validation_failed")
                | F.col("referential_validation_failed")
            )
        )
        .withColumn(
            "validation_timestamp",
            F.current_timestamp()
        )
)

# COMMAND ----------

valid_accounts = (
    account_validated
        .filter(F.col("is_valid"))
        .drop(
            "null_validation_failed",
            "duplicate_validation_failed",
            "duplicate_rank",
            "account_type_validation_failed",
            "account_status_validation_failed",
            "balance_validation_failed",
            "referential_validation_failed",
            "is_valid"
        )
)

invalid_accounts = (
    account_validated
        .filter(~F.col("is_valid"))
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("null_validation_failed"),
                    F.lit("MANDATORY_FIELD_MISSING")
                ),
                F.when(
                    F.col("duplicate_validation_failed"),
                    F.lit("DUPLICATE_ACCOUNT_ID")
                ),
                F.when(
                    F.col("account_type_validation_failed"),
                    F.lit("INVALID_ACCOUNT_TYPE")
                ),
                F.when(
                    F.col("account_status_validation_failed"),
                    F.lit("INVALID_ACCOUNT_STATUS")
                ),
                F.when(
                    F.col("balance_validation_failed"),
                    F.lit("NEGATIVE_ACCOUNT_BALANCE")
                ),
                F.when(
                    F.col("referential_validation_failed"),
                    F.lit("CUSTOMER_NOT_FOUND")
                )
            )
        )
)

# COMMAND ----------

print("Valid accounts:", valid_accounts.count())
print("Invalid accounts:", invalid_accounts.count())

# COMMAND ----------

account_changes_id_col = resolve_column(
    bronze_account_changes,
    ["account_id"]
)

account_changes_customer_col = resolve_column(
    bronze_account_changes,
    ["customer_id"]
)

account_changes_status_col = resolve_column(
    bronze_account_changes,
    ["account_status", "status"]
)

account_changes_balance_col = resolve_column(
    bronze_account_changes,
    ["account_balance", "balance"]
)

account_changes_validated = add_null_validation(
    bronze_account_changes,
    [
        account_changes_id_col,
        account_changes_customer_col,
        account_changes_status_col,
        account_changes_balance_col,
        "effective_timestamp",
        "operation_type"
    ]
)

account_changes_validated = add_duplicate_validation(
    account_changes_validated,
    [
        account_changes_id_col,
        "effective_timestamp",
        "operation_type"
    ]
)

account_changes_validated = (
    account_changes_validated
        .withColumn(
            "operation_validation_failed",
            ~F.col("operation_type").isin(
                "INSERT",
                "UPDATE",
                "DELETE"
            )
        )
        .withColumn(
            "account_status_validation_failed",
            ~F.col(account_changes_status_col).isin(
                "ACTIVE",
                "DORMANT",
                "CLOSED"
            )
        )
        .withColumn(
            "balance_validation_failed",
            F.col(account_changes_balance_col) < 0
        )
)

# COMMAND ----------

customer_reference = (
    bronze_customers
        .select(
            F.col("customer_id").alias("_ref_customer_id")
        )
        .distinct()
        .withColumn(
            "_customer_found",
            F.lit(True)
        )
)

account_changes_validated = (
    account_changes_validated
        .join(
            customer_reference,
            account_changes_validated[
                account_changes_customer_col
            ] == customer_reference["_ref_customer_id"],
            "left"
        )
        .withColumn(
            "referential_validation_failed",
            F.col("_customer_found").isNull()
        )
        .drop(
            "_ref_customer_id",
            "_customer_found"
        )
)

# COMMAND ----------

account_changes_validated = (
    account_changes_validated
        .withColumn(
            "is_valid",
            ~(
                F.col("null_validation_failed")
                | F.col("duplicate_validation_failed")
                | F.col("operation_validation_failed")
                | F.col("account_status_validation_failed")
                | F.col("balance_validation_failed")
                | F.col("referential_validation_failed")
            )
        )
        .withColumn(
            "validation_timestamp",
            F.current_timestamp()
        )
)

# COMMAND ----------

valid_account_changes = (
    account_changes_validated
        .filter(F.col("is_valid"))
        .drop(
            "null_validation_failed",
            "duplicate_validation_failed",
            "duplicate_rank",
            "operation_validation_failed",
            "account_status_validation_failed",
            "balance_validation_failed",
            "referential_validation_failed",
            "is_valid"
        )
)

invalid_account_changes = (
    account_changes_validated
        .filter(~F.col("is_valid"))
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("null_validation_failed"),
                    F.lit("MANDATORY_FIELD_MISSING")
                ),
                F.when(
                    F.col("duplicate_validation_failed"),
                    F.lit("DUPLICATE_ACCOUNT_EVENT")
                ),
                F.when(
                    F.col("operation_validation_failed"),
                    F.lit("INVALID_OPERATION_TYPE")
                ),
                F.when(
                    F.col("account_status_validation_failed"),
                    F.lit("INVALID_ACCOUNT_STATUS")
                ),
                F.when(
                    F.col("balance_validation_failed"),
                    F.lit("NEGATIVE_ACCOUNT_BALANCE")
                ),
                F.when(
                    F.col("referential_validation_failed"),
                    F.lit("CUSTOMER_NOT_FOUND")
                )
            )
        )
)

# COMMAND ----------

print(
    "Valid account changes:",
    valid_account_changes.count()
)

print(
    "Invalid account changes:",
    invalid_account_changes.count()
)

# COMMAND ----------

print(
    "Valid account changes:",
    valid_account_changes.count()
)

print(
    "Invalid account changes:",
    invalid_account_changes.count()
)

# COMMAND ----------

customer_reference = (
    bronze_customers
        .select(
            F.col("customer_id").alias("_ref_customer_id")
        )
        .distinct()
        .withColumn("_customer_found", F.lit(True))
)

account_validated = (
    account_validated
        .join(
            customer_reference,
            account_validated[account_customer_col]
            == customer_reference["_ref_customer_id"],
            "left"
        )
        .withColumn(
            "referential_validation_failed",
            F.col("_customer_found").isNull()
        )
        .drop(
            "_ref_customer_id",
            "_customer_found"
        )
)

# COMMAND ----------

validation_outputs = {
    "valid_customers": valid_customers,
    "invalid_customers": invalid_customers,

    "valid_customer_changes": valid_customer_changes,
    "invalid_customer_changes": invalid_customer_changes,

    "valid_accounts": valid_accounts,
    "invalid_accounts": invalid_accounts,

    "valid_account_changes": valid_account_changes,
    "invalid_account_changes": invalid_account_changes
}

# COMMAND ----------

for output_name, output_df in validation_outputs.items():

    target_table = (
        f"{catalog_name}.silver.{output_name}"
    )

    (
        output_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
    )

    print(
        f"Saved {output_name}: "
        f"{output_df.count()} records"
    )

# COMMAND ----------

audit_rows = []

audit_datasets = {
    "customers": (
        bronze_customers,
        valid_customers,
        invalid_customers
    ),
    "customer_changes": (
        bronze_customer_changes,
        valid_customer_changes,
        invalid_customer_changes
    ),
    "accounts": (
        bronze_accounts,
        valid_accounts,
        invalid_accounts
    ),
    "account_changes": (
        bronze_account_changes,
        valid_account_changes,
        invalid_account_changes
    )
}

for dataset_name, frames in audit_datasets.items():

    source_df, valid_df, invalid_df = frames

    total_count = source_df.count()
    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    audit_rows.append((
        dataset_name,
        total_count,
        valid_count,
        invalid_count,
        "SUCCESS" if invalid_count == 0 else "COMPLETED_WITH_ERRORS"
    ))

# COMMAND ----------

audit_schema = [
    "dataset_name",
    "total_records",
    "valid_records",
    "invalid_records",
    "validation_status"
]

audit_df = (
    spark.createDataFrame(
        audit_rows,
        audit_schema
    )
    .withColumn(
        "validation_timestamp",
        F.current_timestamp()
    )
)

display(audit_df)

# COMMAND ----------

audit_table = (
    f"{catalog_name}.control.bronze_validation_audit"
)

(
    audit_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(audit_table)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM main.control.bronze_validation_audit;

# COMMAND ----------

spark.sql("SELECT * FROM main.silver.invalid_customers").display()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     customer_segment,
# MAGIC     customer_city,
# MAGIC     customer_status
# MAGIC FROM main.silver.valid_customers
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Check All Validation Counts
# MAGIC %sql
# MAGIC SELECT 'Valid Customers' AS dataset, COUNT(*) AS total
# MAGIC FROM main.silver.valid_customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Invalid Customers', COUNT(*)
# MAGIC FROM main.silver.invalid_customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Valid Accounts', COUNT(*)
# MAGIC FROM main.silver.valid_accounts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Invalid Accounts', COUNT(*)
# MAGIC FROM main.silver.invalid_accounts;

# COMMAND ----------

# DBTITLE 1,Create a sample invalid customer records
test_bad_customers = [
    (
        None,
        "Test Customer",
        30,
        "STANDARD",
        "Mumbai",
        "ACTIVE",
        "VERIFIED"
    ),
    (
        "CUST9999",
        None,
        25,
        "PREMIUM",
        "Pune",
        "ACTIVE",
        "VERIFIED"
    ),
    (
        "CUST9998",
        "Invalid Age",
        None,
        "STANDARD",
        "Delhi",
        "ACTIVE",
        "VERIFIED"
    ),
    (
        "CUST9997",
        "Invalid Segment",
        35,
        "GOLD",
        "Mumbai",
        "ACTIVE",
        "VERIFIED"
    )
]

test_schema = """
    customer_id STRING,
    customer_name STRING,
    age INT,
    customer_segment STRING,
    city STRING,
    customer_status STRING,
    kyc_status STRING
"""

test_df = spark.createDataFrame(
    test_bad_customers,
    test_schema
)

display(test_df)

# COMMAND ----------

test_validated = add_null_validation(
    test_df,
    [
        "customer_id",
        "customer_name",
        "age",
        "city"
    ]
)

test_validated = (
    test_validated
        .withColumn(
            "segment_validation_failed",
            ~F.col("customer_segment").isin(
                "STANDARD",
                "PREMIUM",
                "VIP"
            )
        )
        .withColumn(
            "is_valid",
            ~(
                F.col("null_validation_failed")
                | F.col("segment_validation_failed")
            )
        )
)

display(
    test_validated.select(
        "customer_id",
        "customer_name",
        "age",
        "customer_segment",
        "null_validation_failed",
        "segment_validation_failed",
        "is_valid"
    )
)

# COMMAND ----------

