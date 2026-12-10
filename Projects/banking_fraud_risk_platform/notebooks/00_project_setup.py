# Databricks notebook source
# Notebook: 00_project_setup
# Part of the Banking Fraud Risk Platform

# COMMAND ----------


# ============================================
# Notebook 00: Project Setup
# ============================================

# Project configuration

dbutils.widgets.text(
    "catalog_name",
    "main",
    "Unity Catalog Name"
)

dbutils.widgets.text(
    "project_name",
    "banking_fraud_risk_platform",
    "Project Name"
)

catalog_name = dbutils.widgets.get("catalog_name")
project_name = dbutils.widgets.get("project_name")

print("Project Name:", project_name)
print("Catalog Name:", catalog_name)


# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog_name}")
spark.sql(f"USE CATALOG {catalog_name}")

# COMMAND ----------


# Validate catalog name

catalogs_df = spark.sql("SHOW CATALOGS")

catalogs_df.show(truncate=False)

catalog_names = [
    row.catalog for row in catalogs_df.collect()
]

if catalog_name not in catalog_names:
    raise Exception(
        f"Catalog '{catalog_name}' does not exist "
        "or you do not have permission to access it."
    )

print("Catalog validation successful")


# COMMAND ----------


# Create project schemas

schema_names = [
    "bronze",
    "silver",
    "gold",
    "control"
]

for schema_name in schema_names:

    spark.sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS
        {catalog_name}.{schema_name}
        """
    )

    print(f"Schema created or already exists: {schema_name}")


# COMMAND ----------

# Create a Unity Catalog Volume

spark.sql(f"""CREATE VOLUME IF NOT EXISTS {catalog_name}.bronze.project_files """)

print("Project volume created or already exists")

# COMMAND ----------


# Project storage paths

base_path = (
    f"/Volumes/{catalog_name}/bronze/project_files"
)

folders = [
    "source/transactions",
    "source/customers",
    "source/accounts",
    "source/fraud_reference",

    "checkpoints/transactions",
    "checkpoints/customers",

    "schemas/transactions",
    "schemas/customers",

    "quarantine"
]

for folder in folders:

    folder_path = f"{base_path}/{folder}"

    dbutils.fs.mkdirs(folder_path)

    print("Created:", folder_path)


# COMMAND ----------




# COMMAND ----------


# Verify project setup

print("Project:", project_name)
print("Catalog:", catalog_name)

print("\nSchemas:")

spark.sql(
    f"SHOW SCHEMAS IN {catalog_name}"
).show(truncate=False)

print("\nProject storage:")

dbutils.fs.ls(base_path)

print("\nProject setup completed successfully")


# COMMAND ----------

