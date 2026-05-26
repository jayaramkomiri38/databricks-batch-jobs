# Databricks notebook source
# MAGIC %md
# MAGIC # Data Validation Notebook
# MAGIC This notebook validates processed data quality

# COMMAND

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

# COMMAND

spark = SparkSession.getActiveSession()

print("Data Quality Validation")
print("=" * 50)

# COMMAND

# MAGIC %md
# MAGIC ## Load Processed Data

# COMMAND

df = spark.read.parquet("/mnt/data/processed/customers")
print(f"Total records: {df.count()}")

# COMMAND

# MAGIC %md
# MAGIC ## Null Value Check

# COMMAND

null_check = df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns])
print("Null value counts:")
null_check.display()

# COMMAND

# MAGIC %md
# MAGIC ## Duplicate Check

# COMMAND

total_rows = df.count()
unique_rows = df.drop_duplicates().count()
duplicates = total_rows - unique_rows

print(f"Total rows: {total_rows}")
print(f"Unique rows: {unique_rows}")
print(f"Duplicate rows: {duplicates}")

# COMMAND

# MAGIC %md
# MAGIC ## Data Type Check

# COMMAND

df.printSchema()

# COMMAND

# MAGIC %md
# MAGIC ## Sample Data

# COMMAND

print("Sample of processed data:")
df.limit(10).display()
