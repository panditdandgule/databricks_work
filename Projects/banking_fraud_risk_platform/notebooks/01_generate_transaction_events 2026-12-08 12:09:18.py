# Databricks notebook source
# Notebook: 01_generate_transaction_events
# Part of the Banking Fraud Risk Platform

# COMMAND ----------


# ============================================
# Notebook 01: Generate Transaction Events
# ============================================

import random
from datetime import datetime, timedelta

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    BooleanType,
    IntegerType
)

# Reproducible random data
random.seed(42)

print("Libraries imported successfully")


# COMMAND ----------


transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("account_id", StringType(), False),

    StructField("transaction_amount", DoubleType(), False),
    StructField("transaction_currency", StringType(), False),

    StructField("transaction_type", StringType(), False),
    StructField("transaction_channel", StringType(), False),

    StructField("merchant_id", StringType(), True),
    StructField("transaction_location", StringType(), True),

    StructField("transaction_timestamp", TimestampType(), False),

    StructField("transaction_status", StringType(), False),

    StructField("source_system", StringType(), False),

    StructField("source_fraud_label", BooleanType(), False),

    StructField("batch_id", StringType(), False)
])

print("Transaction schema created")


# COMMAND ----------


# Transaction generation configuration

number_of_transactions = 1000

customer_ids = [
    f"CUST{1001 + i}"
    for i in range(100)
]

account_ids = [
    f"ACC{2001 + i}"
    for i in range(100)
]

channels = [
    "UPI",
    "ATM",
    "MOBILE",
    "ONLINE",
    "BRANCH"
]

transaction_types = [
    "DEBIT",
    "CREDIT",
    "TRANSFER"
]

locations = [
    "Mumbai",
    "Pune",
    "Delhi",
    "Bengaluru",
    "Hyderabad",
    "Chennai"
]

source_systems = [
    "CORE_BANKING",
    "CARD_SYSTEM",
    "MOBILE_BANKING"
]

transaction_rows = []

current_time = datetime.now()

for i in range(number_of_transactions):

    transaction_id = f"TXN{100001 + i}"

    customer_id = random.choice(customer_ids)
    account_id = random.choice(account_ids)

    # Normal transaction amount
    amount = round(
        random.uniform(100, 20000),
        2
    )

    # Generate some high-value transactions
    if random.random() < 0.05:
        amount = round(
            random.uniform(50000, 200000),
            2
        )

    # Simulated fraud ground truth
    fraud_label = False

    if amount >= 100000 and random.random() < 0.5:
        fraud_label = True

    # Transaction timestamp:
    # Most transactions are within the last 7 days.
    # Some are older to simulate late-arriving data.

    if random.random() < 0.05:

        transaction_time = (
            current_time
            - timedelta(days=random.randint(8, 30))
        )

    else:

        transaction_time = (
            current_time
            - timedelta(
                days=random.randint(0, 7),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59)
            )
        )

    transaction_status = random.choices(
        ["SUCCESS", "FAILED", "PENDING"],
        weights=[90, 7, 3],
        k=1
    )[0]

    row = {
        "transaction_id": transaction_id,
        "customer_id": customer_id,
        "account_id": account_id,

        "transaction_amount": float(amount),
        "transaction_currency": "INR",

        "transaction_type": random.choice(
            transaction_types
        ),

        "transaction_channel": random.choice(
            channels
        ),

        "merchant_id": (
            f"MER{random.randint(1001, 1050)}"
        ),

        "transaction_location": random.choice(
            locations
        ),

        "transaction_timestamp": transaction_time,

        "transaction_status": transaction_status,

        "source_system": random.choice(
            source_systems
        ),

        "source_fraud_label": fraud_label,

        "batch_id": (
            f"BATCH{(i // 350) + 1:03d}"
        )
    }

    transaction_rows.append(row)

print(
    "Generated transaction records:",
    len(transaction_rows)
)


# COMMAND ----------


# Convert Python records into a Spark DataFrame

transactions_df = spark.createDataFrame(
    transaction_rows,
    schema=transaction_schema
)

print("DataFrame created successfully")

transactions_df.printSchema()


# COMMAND ----------


# Create intentional duplicate transactions

duplicate_rows = []

for row in transaction_rows[:10]:

    duplicate_row = row.copy()

    # Same transaction ID, but delivered in a later batch
    duplicate_row["batch_id"] = "BATCH003"

    duplicate_rows.append(duplicate_row)

transaction_rows.extend(duplicate_rows)

transactions_df = spark.createDataFrame(
    transaction_rows,
    schema=transaction_schema
)

print("Total records including duplicates:",
      transactions_df.count())


# COMMAND ----------


# Basic data validation

total_records = transactions_df.count()

distinct_transactions = (
    transactions_df
    .select("transaction_id")
    .distinct()
    .count()
)

duplicate_count = (
    total_records - distinct_transactions
)

print("Total records:", total_records)
print("Distinct transactions:", distinct_transactions)
print("Duplicate records:", duplicate_count)


# COMMAND ----------


# High-value transaction check

transactions_df.filter(
    transactions_df.transaction_amount >= 100000
).select(
    "transaction_id",
    "transaction_amount",
    "transaction_channel",
    "transaction_location"
).show(20, truncate=False)


# COMMAND ----------


# Write transaction batches
transaction_source_path='/Volumes/main/bronze/project_files/source/transactions/'
batch_paths = {
    "BATCH001": (
        f"{transaction_source_path}/batch_001"
    ),
    "BATCH002": (
        f"{transaction_source_path}/batch_002"
    ),
    "BATCH003": (
        f"{transaction_source_path}/batch_003"
    )
}

for batch_id, batch_path in batch_paths.items():

    batch_df = transactions_df.filter(
        transactions_df.batch_id == batch_id
    )

    batch_count = batch_df.count()

    batch_df.write \
        .format("parquet") \
        .mode("overwrite") \
        .save(batch_path)

    print(
        f"{batch_id} written successfully. "
        f"Records: {batch_count}"
    )


# COMMAND ----------


# Read generated Parquet files

source_df = (
    spark.read
    .format("parquet")
    .option("recursiveFileLookup", "true")
    .load(transaction_source_path)
)

print("Records read from ADLS Gen2:", source_df.count())

source_df.show(10, truncate=False)


# COMMAND ----------


# Transaction summary

from pyspark.sql.functions import (
    count,
    sum,
    avg,
    max,
    min
)

transaction_summary = (
    source_df
    .groupBy("transaction_channel")
    .agg(
        count("*").alias("transaction_count"),
        sum("transaction_amount").alias("total_amount"),
        avg("transaction_amount").alias("average_amount"),
        max("transaction_amount").alias("maximum_amount")
    )
    .orderBy("transaction_channel")
)

transaction_summary.show(truncate=False)


# COMMAND ----------


# Final project validation

assert source_df.count() == 1010

assert (
    source_df.select("transaction_id").distinct().count()
    == 1000
)

print("Notebook 01 completed successfully")
print("Source records: 1010")
print("Distinct transactions: 1000")
print("Intentional duplicates: 10")
print("Source format: Parquet")
print("Storage: ADLS Gen2 project volume")


# COMMAND ----------

