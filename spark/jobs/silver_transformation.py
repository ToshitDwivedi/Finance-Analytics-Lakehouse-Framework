"""
Silver Layer Transformation
Cleans and validates data from Bronze, applies business logic
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper, trim, when, current_timestamp
from pyspark.sql.types import DecimalType

# Initialize Spark
spark = SparkSession.builder \
    .appName("Silver-Layer-Transformation") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minio123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

print("=== Silver Layer Transformation Started ===")

# 1. Suppliers - Master Data governance
print("\nTransforming suppliers...")
suppliers = spark.read.format("delta").load("s3a://bronze/suppliers")
suppliers_clean = suppliers \
    .dropna(subset=["supplier_id", "supplier_name"]) \
    .withColumn("category", upper(trim(col("category")))) \
    .withColumn("payment_terms", upper(trim(col("payment_terms")))) \
    .withColumn("processing_timestamp", current_timestamp()) \
    .drop("ingestion_timestamp", "source_file")

suppliers_clean.write.format("delta").mode("overwrite").save("s3a://silver/suppliers")
print(f"[SUCCESS] Suppliers: {suppliers_clean.count():,} records")

# 2. Budgets - Cost Control Data
print("\nTransforming budgets...")
budgets = spark.read.format("delta").load("s3a://bronze/budgets")
budgets_clean = budgets \
    .dropna(subset=["cost_center", "month"]) \
    .withColumn("cost_center", upper(trim(col("cost_center")))) \
    .withColumn("budget_amount", col("budget_amount").cast(DecimalType(12, 2))) \
    .withColumn("processing_timestamp", current_timestamp()) \
    .drop("ingestion_timestamp", "source_file")

budgets_clean.write.format("delta").mode("overwrite").save("s3a://silver/budgets")
print(f"[SUCCESS] Budgets: {budgets_clean.count():,} records")

# 3. Transactions - Spend Data Standardization
print("\nTransforming transactions...")
transactions = spark.read.format("delta").load("s3a://bronze/transactions")
transactions_clean = transactions \
    .dropna(subset=["transaction_id", "supplier_id"]) \
    .withColumn("status", upper(trim(col("status")))) \
    .filter(col("status").isin(["POSTED", "PENDING", "DISPUTED"])) \
    .withColumn("amount", col("amount").cast(DecimalType(12, 2))) \
    .filter(col("amount") > 0) \
    .withColumn("processing_timestamp", current_timestamp()) \
    .drop("ingestion_timestamp", "source_file")

transactions_clean.write.format("delta").mode("overwrite").save("s3a://silver/transactions")
print(f"[SUCCESS] Transactions: {transactions_clean.count():,} records")

print("\n=== Silver Layer Transformation Complete ===")
spark.stop()
