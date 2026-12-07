# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
cdc_path = "/Volumes/workspace/banking/banking_project_data/landing/customer_cdc/"

dbutils.fs.mkdirs(cdc_path)

cdc_data = """customer_id,customer_name,city,status,operation,sequence_num
101,Amit Sharma,Pune,ACTIVE,INSERT,1
102,Neha Patil,Mumbai,ACTIVE,INSERT,2
101,Amit Sharma,Mumbai,ACTIVE,UPDATE,3
102,Neha Patil,Pune,ACTIVE,UPDATE,4
101,Amit Sharma,Mumbai,ACTIVE,DELETE,5
"""

dbutils.fs.put(
    cdc_path + "customer_cdc_001.csv",
    cdc_data,
    True
)

# COMMAND ----------

display(dbutils.fs.ls(cdc_path))

# COMMAND ----------

cdc_path = (
    "/Volumes/workspace/banking/"
    "banking_project_data/landing/customer_bitemporal_cdc/"
)

dbutils.fs.mkdirs(cdc_path)

cdc_data = """customer_id,customer_name,city,status,operation,effective_at,recorded_at
101,Amit Sharma,Pune,ACTIVE,INSERT,2026-01-01 00:00:00,2026-01-02 09:00:00
101,Amit Sharma,Mumbai,ACTIVE,UPDATE,2026-01-10 00:00:00,2026-01-13 10:00:00
101,Amit Sharma,Thane,ACTIVE,UPDATE,2026-01-05 00:00:00,2026-01-15 11:00:00
101,Amit Sharma,Nashik,ACTIVE,UPDATE,2026-01-05 00:00:00,2026-01-20 12:00:00
"""

dbutils.fs.put(
    cdc_path + "customer_bitemporal_001.csv",
    cdc_data,
    True
)

# COMMAND ----------

