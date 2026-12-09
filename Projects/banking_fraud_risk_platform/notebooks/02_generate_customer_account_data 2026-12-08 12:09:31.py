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

