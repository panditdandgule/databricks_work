# Databricks notebook source
# Notebook: 02_generate_customer_account_data
# Part of the Banking Fraud Risk Platform

# COMMAND ----------

# MAGIC %run "../notebooks/00_project_setup 2026-12-08 12:09:00"

# COMMAND ----------


# ============================================
# Notebook 02: Generate Customer & Account Data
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
    TimestampType
)

random.seed(100)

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

customer_source_path = (
    f"{base_path}/source/customers"
)

account_source_path = (
    f"{base_path}/source/accounts"
)

print("Customer source:", customer_source_path)
print("Account source:", account_source_path)


# COMMAND ----------

from pyspark.sql.types import *

customer_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), False),
    StructField("customer_age", IntegerType(), True),
    StructField("customer_segment", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_status", StringType(), True),
    StructField("kyc_status", StringType(), True),
    StructField("customer_created_date", DateType(), True),

    # CDC columns
    StructField("operation_type", StringType(), False),
    StructField("effective_timestamp", TimestampType(), False)
])

print("Customer schema created")


# COMMAND ----------


from datetime import datetime,date,timedelta
import random
# Customer generation configuration

number_of_customers = 100

customer_ids = [
    f"CUST{1001 + i}"
    for i in range(number_of_customers)
]

customer_names = [
    "Aarav",
    "Riya",
    "Aditya",
    "Priya",
    "Rahul",
    "Sneha",
    "Vikram",
    "Ananya",
    "Karan",
    "Meera"
]

cities = [
    "Mumbai",
    "Pune",
    "Delhi",
    "Bengaluru",
    "Hyderabad",
    "Chennai"
]

segments = [
    "STANDARD",
    "PREMIUM",
    "VIP"
]

customer_rows = []

current_time = datetime.now()

for customer_id in customer_ids:

    customer_name = (
        random.choice(customer_names)
        + " "
        + f"Customer{customer_id[-4:]}"
    )

    customer_age = random.randint(21, 70)

    customer_segment = random.choices(
        segments,
        weights=[70, 25, 5],
        k=1
    )[0]

    customer_city = random.choice(cities)

    customer_status = random.choices(
        ["ACTIVE", "INACTIVE"],
        weights=[95, 5],
        k=1
    )[0]

    kyc_status = random.choices(
        ["VERIFIED", "PENDING"],
        weights=[95, 5],
        k=1
    )[0]

    created_date = (
        date.today()
        - timedelta(days=random.randint(30, 3000))
    )

    customer_row = {
        "customer_id": customer_id,
        "customer_name": customer_name,
        "customer_age": customer_age,
        "customer_segment": customer_segment,
        "customer_city": customer_city,
        "customer_status": customer_status,
        "kyc_status": kyc_status,
        "customer_created_date": created_date,

        "operation_type": "INSERT",
        "effective_timestamp": current_time
    }

    customer_rows.append(customer_row)

print("Customers generated:", len(customer_rows))


# COMMAND ----------


customer_df = spark.createDataFrame(
    customer_rows,
    schema=customer_schema
)

customer_df.printSchema()

customer_df.show(10, truncate=False)


# COMMAND ----------


account_schema = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("account_type", StringType(), False),
    StructField("account_balance", DoubleType(), True),
    StructField("account_currency", StringType(), False),
    StructField("account_status", StringType(), False),
    StructField("account_open_date", DateType(), True),
    StructField("branch_id", StringType(), True),

    # CDC columns
    StructField("operation_type", StringType(), False),
    StructField("effective_timestamp", TimestampType(), False)
])

print("Account schema created")


# COMMAND ----------


# Account generation configuration

number_of_accounts = 100

account_ids = [
    f"ACC{2001 + i}"
    for i in range(number_of_accounts)
]

account_types = [
    "SAVINGS",
    "CURRENT",
    "SALARY"
]

account_statuses = [
    "ACTIVE",
    "DORMANT",
    "CLOSED"
]

account_rows = []

for i, account_id in enumerate(account_ids):

    # Assign an existing customer as account owner
    customer_id = random.choice(customer_ids)

    account_type = random.choice(account_types)

    account_balance = round(
        random.uniform(1000, 500000),
        2
    )

    account_status = random.choices(
        account_statuses,
        weights=[90, 7, 3],
        k=1
    )[0]

    account_open_date = (
        date.today()
        - timedelta(days=random.randint(30, 2500))
    )

    branch_id = (
        f"BR{random.randint(100, 120)}"
    )

    account_row = {
        "account_id": account_id,
        "customer_id": customer_id,
        "account_type": account_type,
        "account_balance": account_balance,
        "account_currency": "INR",
        "account_status": account_status,
        "account_open_date": account_open_date,
        "branch_id": branch_id,

        "operation_type": "INSERT",
        "effective_timestamp": current_time
    }

    account_rows.append(account_row)

print("Accounts generated:", len(account_rows))


# COMMAND ----------


account_df = spark.createDataFrame(
    account_rows,
    schema=account_schema
)

account_df.printSchema()

account_df.show(10, truncate=False)


# COMMAND ----------


# Generate customer updates

customer_change_rows = []

customer_lookup = {
    row["customer_id"]: row
    for row in customer_rows
}

customers_to_update = random.sample(
    customer_ids,
    20
)

for customer_id in customers_to_update:

    original = customer_lookup[customer_id]

    updated = original.copy()

    updated["customer_city"] = random.choice(cities)

    updated["customer_segment"] = random.choice(
        ["STANDARD", "PREMIUM", "VIP"]
    )

    updated["customer_status"] = random.choice(
        ["ACTIVE", "INACTIVE"]
    )

    updated["operation_type"] = "UPDATE"

    updated["effective_timestamp"] = (
        current_time + timedelta(minutes=5)
    )

    customer_change_rows.append(updated)

customer_changes_df = spark.createDataFrame(
    customer_change_rows,
    schema=customer_schema
)

print(
    "Customer change records:",
    customer_changes_df.count()
)


# COMMAND ----------


# Generate account updates

account_change_rows = []

account_lookup = {
    row["account_id"]: row
    for row in account_rows
}

accounts_to_update = random.sample(
    account_ids,
    15
)

for account_id in accounts_to_update:

    original = account_lookup[account_id]

    updated = original.copy()

    updated["account_balance"] = round(
        original["account_balance"]
        + random.uniform(-5000, 15000),
        2
    )

    updated["account_status"] = random.choice(
        ["ACTIVE", "DORMANT", "CLOSED"]
    )

    updated["operation_type"] = "UPDATE"

    updated["effective_timestamp"] = (
        current_time + timedelta(minutes=10)
    )

    account_change_rows.append(updated)

account_changes_df = spark.createDataFrame(
    account_change_rows,
    schema=account_schema
)

print(
    "Account change records:",
    account_changes_df.count()
)


# COMMAND ----------


# Customer source paths

customer_master_path = (
    f"{customer_source_path}/customer_master"
)

customer_changes_path = (
    f"{customer_source_path}/customer_changes"
)

# Account source paths

account_master_path = (
    f"{account_source_path}/account_master"
)

account_changes_path = (
    f"{account_source_path}/account_changes"
)


# COMMAND ----------


customer_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(customer_master_path)

print("Customer master written successfully")


# COMMAND ----------


customer_changes_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(customer_changes_path)

print("Customer changes written successfully")


# COMMAND ----------


account_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(account_master_path)

print("Account master written successfully")


# COMMAND ----------


account_changes_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(account_changes_path)

print("Account changes written successfully")


# COMMAND ----------


# Read customer and account files back from storage

customer_source_df = (
    spark.read
    .format("parquet")
    .load(customer_master_path)
)

customer_change_source_df = (
    spark.read
    .format("parquet")
    .load(customer_changes_path)
)

account_source_df = (
    spark.read
    .format("parquet")
    .load(account_master_path)
)

account_change_source_df = (
    spark.read
    .format("parquet")
    .load(account_changes_path)
)

print("Customer master:", customer_source_df.count())
print("Customer changes:", customer_change_source_df.count())

print("Account master:", account_source_df.count())
print("Account changes:", account_change_source_df.count())


# COMMAND ----------


# Find accounts whose customer does not exist

invalid_accounts_df = (
    account_source_df
    .join(
        customer_source_df.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
)

invalid_account_count = invalid_accounts_df.count()

print(
    "Accounts with invalid customer IDs:",
    invalid_account_count
)

assert invalid_account_count == 0


# COMMAND ----------


# Final notebook validation

assert customer_source_df.count() == 100
assert customer_change_source_df.count() == 20

assert account_source_df.count() == 100
assert account_change_source_df.count() == 15

assert invalid_account_count == 0

print("===================================")
print("Notebook 02 completed successfully")
print("===================================")

print("Customer master records: 100")
print("Customer change records: 20")
print("Account master records: 100")
print("Account change records: 15")
print("Storage format: Parquet")
print("Storage: ADLS Gen2 project volume")


# COMMAND ----------

