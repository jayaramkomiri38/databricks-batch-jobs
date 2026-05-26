# Databricks notebook source
# MAGIC %md
# MAGIC # Batch ETL Processing Notebook
# MAGIC This notebook demonstrates batch ETL processing in Databricks

# COMMAND

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, sum as spark_sum
import logging

# COMMAND

# Setup logging
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

print("Initializing Spark Session...")
spark = SparkSession.getActiveSession()

# COMMAND

# MAGIC %md
# MAGIC ## Step 1: Read Source Data

# COMMAND

# Read customer data
df_customers = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/mnt/data/raw/customers")
print(f"Customer data loaded: {df_customers.count()} rows")
df_customers.display()

# COMMAND

# Read sales data
df_sales = spark.read.format("parquet").load("/mnt/data/raw/sales")
print(f"Sales data loaded: {df_sales.count()} rows")
df_sales.display()

# COMMAND

# MAGIC %md
# MAGIC ## Step 2: Data Cleaning and Transformation

# COMMAND

# Remove nulls and duplicates from customers
df_customers_clean = df_customers.dropna().drop_duplicates()
print(f"After cleaning: {df_customers_clean.count()} rows")

# COMMAND

# MAGIC %md
# MAGIC ## Step 3: Data Aggregation

# COMMAND

# Aggregate sales by customer
df_sales_agg = df_sales.groupBy("customer_id").agg(
    spark_sum("amount").alias("total_spent"),
    count("*").alias("transaction_count")
).orderBy(col("total_spent").desc())

print(f"Aggregated sales: {df_sales_agg.count()} unique customers")
df_sales_agg.display()

# COMMAND

# MAGIC %md
# MAGIC ## Step 4: Join and Finalize

# COMMAND

# Join customer and aggregated sales data
df_result = df_customers_clean.join(df_sales_agg, "customer_id", "left")
print(f"Final result: {df_result.count()} rows")
df_result.display()

# COMMAND

# MAGIC %md
# MAGIC ## Step 5: Write Output

# COMMAND

# Write to parquet
df_result.write.mode("overwrite").parquet("/mnt/data/processed/customer_sales_summary")
print("Data written successfully!")
