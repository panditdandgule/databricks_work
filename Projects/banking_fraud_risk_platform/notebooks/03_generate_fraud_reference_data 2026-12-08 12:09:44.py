# Databricks notebook source
# Notebook: 03_generate_fraud_reference_data
# Part of the Banking Fraud Risk Platform

# COMMAND ----------


# ============================================
# Notebook 03: Generate Fraud Reference Data
# ============================================

import random
from datetime import datetime, date, timedelta

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DateType,
    TimestampType,
    BooleanType
)

random.seed(300)

print("Libraries imported successfully")


# COMMAND ----------


# Project configuration

dbutils.widgets.text(
    "catalog_name",
    "main",
    "Unity Catalog Name"
)

catalog_name = dbutils.widgets.get("catalog_name")

base_path = (
    f"/Volumes/{catalog_name}/bronze/project_files"
)

fraud_reference_path = (
    f"{base_path}/source/fraud_reference"
)

print("Fraud reference path:")
print(fraud_reference_path)


# COMMAND ----------


# Read account master from Notebook 02

account_master_path = (
    f"{base_path}/source/accounts/account_master"
)

account_df = (
    spark.read
    .format("parquet")
    .load(account_master_path)
)

print("Account records:", account_df.count())

account_df.select(
    "account_id",
    "customer_id",
    "account_status"
).show(10, truncate=False)


# COMMAND ----------


merchant_risk_schema = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("merchant_category", StringType(), False),
    StructField("merchant_risk_level", StringType(), False),
    StructField("merchant_risk_score", IntegerType(), False),
    StructField("is_blocked", BooleanType(), False),
    StructField("effective_date", DateType(), False),
    StructField("last_updated_timestamp", TimestampType(), False)
])

print("Merchant risk schema created")


# COMMAND ----------


# Merchant reference configuration

merchant_ids = [
    f"MER{1001 + i}"
    for i in range(50)
]

merchant_categories = [
    "GROCERY",
    "RESTAURANT",
    "ELECTRONICS",
    "TRAVEL",
    "ONLINE_RETAIL",
    "FUEL",
    "JEWELLERY"
]

high_risk_merchants = set(
    random.sample(merchant_ids, 10)
)

blocked_merchants = set(
    random.sample(list(high_risk_merchants), 3)
)

merchant_rows = []

current_timestamp = datetime.now()

for merchant_id in merchant_ids:

    merchant_category = random.choice(
        merchant_categories
    )

    if merchant_id in blocked_merchants:

        risk_level = "CRITICAL"
        risk_score = random.randint(90, 100)
        is_blocked = True

    elif merchant_id in high_risk_merchants:

        risk_level = "HIGH"
        risk_score = random.randint(70, 89)
        is_blocked = False

    else:

        risk_level = random.choice(
            ["LOW", "MEDIUM"]
        )

        if risk_level == "LOW":
            risk_score = random.randint(0, 29)
        else:
            risk_score = random.randint(30, 59)

        is_blocked = False

    merchant_row = {
        "merchant_id": merchant_id,
        "merchant_category": merchant_category,
        "merchant_risk_level": risk_level,
        "merchant_risk_score": risk_score,
        "is_blocked": is_blocked,
        "effective_date": date.today(),
        "last_updated_timestamp": current_timestamp
    }

    merchant_rows.append(merchant_row)

merchant_risk_df = spark.createDataFrame(
    merchant_rows,
    schema=merchant_risk_schema
)

print("Merchant risk records:", merchant_risk_df.count())


# COMMAND ----------


merchant_risk_df.orderBy(
    "merchant_risk_score",
    ascending=False
).show(15, truncate=False)


# COMMAND ----------


blocked_account_schema = StructType([
    StructField("account_id", StringType(), False),
    StructField("block_reason", StringType(), False),
    StructField("block_status", StringType(), False),
    StructField("effective_date", DateType(), False),
    StructField("expiry_date", DateType(), True),
    StructField("last_updated_timestamp", TimestampType(), False)
])

print("Blocked account schema created")


# COMMAND ----------


# Generate blocked account reference

existing_account_ids = [
    row["account_id"]
    for row in account_df.select("account_id").collect()
]

blocked_account_ids = random.sample(
    existing_account_ids,
    10
)

block_reasons = [
    "SUSPECTED_FRAUD",
    "CUSTOMER_REQUEST",
    "RISK_REVIEW",
    "COMPLIANCE_HOLD"
]

blocked_account_rows = []

for account_id in blocked_account_ids:

    effective_date = date.today()

    blocked_account_row = {
        "account_id": account_id,
        "block_reason": random.choice(block_reasons),
        "block_status": "BLOCKED",
        "effective_date": effective_date,
        "expiry_date": None,
        "last_updated_timestamp": current_timestamp
    }

    blocked_account_rows.append(
        blocked_account_row
    )

blocked_account_df = spark.createDataFrame(
    blocked_account_rows,
    schema=blocked_account_schema
)

print(
    "Blocked account records:",
    blocked_account_df.count()
)


# COMMAND ----------


location_risk_schema = StructType([
    StructField("transaction_location", StringType(), False),
    StructField("location_risk_level", StringType(), False),
    StructField("location_risk_score", IntegerType(), False),
    StructField("is_high_risk_location", BooleanType(), False),
    StructField("effective_date", DateType(), False)
])

print("Location risk schema created")


# COMMAND ----------


# Location risk reference

locations = [
    "Mumbai",
    "Pune",
    "Delhi",
    "Bengaluru",
    "Hyderabad",
    "Chennai"
]

high_risk_locations = set(
    random.sample(locations, 2)
)

location_rows = []

for location in locations:

    if location in high_risk_locations:

        risk_level = "HIGH"
        risk_score = random.randint(70, 89)
        is_high_risk = True

    else:

        risk_level = random.choice(
            ["LOW", "MEDIUM"]
        )

        if risk_level == "LOW":
            risk_score = random.randint(0, 29)
        else:
            risk_score = random.randint(30, 59)

        is_high_risk = False

    location_row = {
        "transaction_location": location,
        "location_risk_level": risk_level,
        "location_risk_score": risk_score,
        "is_high_risk_location": is_high_risk,
        "effective_date": date.today()
    }

    location_rows.append(location_row)

location_risk_df = spark.createDataFrame(
    location_rows,
    schema=location_risk_schema
)

print("Location risk records:", location_risk_df.count())

location_risk_df.show(truncate=False)


# COMMAND ----------


fraud_rule_schema = StructType([
    StructField("rule_id", StringType(), False),
    StructField("rule_name", StringType(), False),
    StructField("rule_description", StringType(), False),
    StructField("threshold_amount", DoubleType(), True),
    StructField("threshold_count", IntegerType(), True),
    StructField("window_minutes", IntegerType(), True),
    StructField("severity", StringType(), False),
    StructField("is_active", BooleanType(), False)
])

print("Fraud rule schema created")


# COMMAND ----------


# Fraud rule reference data

fraud_rule_rows = [

    {
        "rule_id": "FR001",
        "rule_name": "HIGH_VALUE_TRANSACTION",
        "rule_description": "Transaction amount exceeds configured threshold",
        "threshold_amount": 100000.0,
        "threshold_count": None,
        "window_minutes": None,
        "severity": "HIGH",
        "is_active": True
    },

    {
        "rule_id": "FR002",
        "rule_name": "BLOCKED_ACCOUNT",
        "rule_description": "Transaction originated from a blocked account",
        "threshold_amount": None,
        "threshold_count": None,
        "window_minutes": None,
        "severity": "CRITICAL",
        "is_active": True
    },

    {
        "rule_id": "FR003",
        "rule_name": "BLOCKED_MERCHANT",
        "rule_description": "Transaction involves a blocked merchant",
        "threshold_amount": None,
        "threshold_count": None,
        "window_minutes": None,
        "severity": "CRITICAL",
        "is_active": True
    },

    {
        "rule_id": "FR004",
        "rule_name": "HIGH_RISK_MERCHANT",
        "rule_description": "Transaction involves a high-risk merchant",
        "threshold_amount": None,
        "threshold_count": None,
        "window_minutes": None,
        "severity": "HIGH",
        "is_active": True
    },

    {
        "rule_id": "FR005",
        "rule_name": "TRANSACTION_VELOCITY",
        "rule_description": "Customer performs multiple transactions in a short window",
        "threshold_amount": None,
        "threshold_count": 5,
        "window_minutes": 10,
        "severity": "HIGH",
        "is_active": True
    },

    {
        "rule_id": "FR006",
        "rule_name": "HIGH_RISK_LOCATION",
        "rule_description": "Transaction occurs in a location marked high risk for simulation",
        "threshold_amount": None,
        "threshold_count": None,
        "window_minutes": None,
        "severity": "MEDIUM",
        "is_active": True
    }
]

fraud_rules_df = spark.createDataFrame(
    fraud_rule_rows,
    schema=fraud_rule_schema
)

print("Fraud rules created:", fraud_rules_df.count())

fraud_rules_df.show(truncate=False)


# COMMAND ----------


risk_threshold_schema = StructType([
    StructField("risk_category", StringType(), False),
    StructField("minimum_score", IntegerType(), False),
    StructField("maximum_score", IntegerType(), False),
    StructField("recommended_action", StringType(), False)
])

print("Risk threshold schema created")


# COMMAND ----------


risk_threshold_rows = [

    {
        "risk_category": "LOW",
        "minimum_score": 0,
        "maximum_score": 29,
        "recommended_action": "ALLOW"
    },

    {
        "risk_category": "MEDIUM",
        "minimum_score": 30,
        "maximum_score": 59,
        "recommended_action": "MONITOR"
    },

    {
        "risk_category": "HIGH",
        "minimum_score": 60,
        "maximum_score": 79,
        "recommended_action": "REVIEW"
    },

    {
        "risk_category": "CRITICAL",
        "minimum_score": 80,
        "maximum_score": 100,
        "recommended_action": "INVESTIGATE"
    }
]

risk_threshold_df = spark.createDataFrame(
    risk_threshold_rows,
    schema=risk_threshold_schema
)

risk_threshold_df.show(truncate=False)


# COMMAND ----------


# Define reference dataset paths

merchant_risk_path = (
    f"{fraud_reference_path}/merchant_risk"
)

blocked_accounts_path = (
    f"{fraud_reference_path}/blocked_accounts"
)

location_risk_path = (
    f"{fraud_reference_path}/location_risk"
)

fraud_rules_path = (
    f"{fraud_reference_path}/fraud_rules"
)

risk_thresholds_path = (
    f"{fraud_reference_path}/risk_thresholds"
)

print("Reference paths configured")


# COMMAND ----------


merchant_risk_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(merchant_risk_path)

print("Merchant risk data written")


# COMMAND ----------


blocked_account_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(blocked_accounts_path)

print("Blocked account data written")


# COMMAND ----------


location_risk_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(location_risk_path)

print("Location risk data written")


# COMMAND ----------


fraud_rules_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(fraud_rules_path)

print("Fraud rules written")


# COMMAND ----------


risk_threshold_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(risk_thresholds_path)

print("Risk thresholds written")


# COMMAND ----------


# Read reference datasets from storage

merchant_risk_source_df = (
    spark.read
    .format("parquet")
    .load(merchant_risk_path)
)

blocked_accounts_source_df = (
    spark.read
    .format("parquet")
    .load(blocked_accounts_path)
)

location_risk_source_df = (
    spark.read
    .format("parquet")
    .load(location_risk_path)
)

fraud_rules_source_df = (
    spark.read
    .format("parquet")
    .load(fraud_rules_path)
)

risk_thresholds_source_df = (
    spark.read
    .format("parquet")
    .load(risk_thresholds_path)
)

print(
    "Merchant risk:",
    merchant_risk_source_df.count()
)

print(
    "Blocked accounts:",
    blocked_accounts_source_df.count()
)

print(
    "Location risk:",
    location_risk_source_df.count()
)

print(
    "Fraud rules:",
    fraud_rules_source_df.count()
)

print(
    "Risk thresholds:",
    risk_thresholds_source_df.count()
)


# COMMAND ----------


# Validate merchant reference keys

merchant_duplicate_count = (
    merchant_risk_source_df.count()
    - merchant_risk_source_df
        .select("merchant_id")
        .distinct()
        .count()
)

# Validate blocked account keys

blocked_account_duplicate_count = (
    blocked_accounts_source_df.count()
    - blocked_accounts_source_df
        .select("account_id")
        .distinct()
        .count()
)

# Validate location reference keys

location_duplicate_count = (
    location_risk_source_df.count()
    - location_risk_source_df
        .select("transaction_location")
        .distinct()
        .count()
)

print("Merchant duplicates:", merchant_duplicate_count)
print("Blocked account duplicates:", blocked_account_duplicate_count)
print("Location duplicates:", location_duplicate_count)

assert merchant_duplicate_count == 0
assert blocked_account_duplicate_count == 0
assert location_duplicate_count == 0


# COMMAND ----------


# Final validation

assert merchant_risk_source_df.count() == 50
assert blocked_accounts_source_df.count() == 10
assert location_risk_source_df.count() == 6
assert fraud_rules_source_df.count() == 6
assert risk_thresholds_source_df.count() == 4

assert merchant_duplicate_count == 0
assert blocked_account_duplicate_count == 0
assert location_duplicate_count == 0

print("======================================")
print("Notebook 03 completed successfully")
print("======================================")

print("Merchant reference records: 50")
print("Blocked account records: 10")
print("Location risk records: 6")
print("Fraud rules: 6")
print("Risk thresholds: 4")
print("Storage format: Parquet")
print("Storage: ADLS Gen2 project volume")


# COMMAND ----------

