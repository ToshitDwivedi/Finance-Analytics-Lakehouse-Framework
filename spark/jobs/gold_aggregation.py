"""
Gold Layer Aggregation - Finance KPIs
Creates Executive Financial Dashboards & Spend Analytics
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, countDistinct, avg, max as _max, date_format, current_timestamp, to_date

# Initialize Spark
spark = SparkSession.builder \
    .appName("Gold-Layer-Aggregation-Finance") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minio123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

print("=== Gold Layer (Finance KPIs) Started ===")

# Load silver tables
suppliers = spark.read.format("delta").load("s3a://silver/suppliers")
budgets = spark.read.format("delta").load("s3a://silver/budgets")
transactions = spark.read.format("delta").load("s3a://silver/transactions")

# 1. Total Spend by Supplier
print("\nCreating supplier_spend_analysis...")
supplier_spend = transactions.filter(col("status") == "POSTED") \
    .join(suppliers, "supplier_id") \
    .groupBy("supplier_id", "supplier_name", "category", "risk_score") \
    .agg(
        _sum("amount").alias("total_spend"),
        count("transaction_id").alias("transaction_count"),
        avg("amount").alias("avg_transaction_size")
    ) \
    .withColumn("created_at", current_timestamp())

supplier_spend.write.format("delta").mode("overwrite").save("s3a://gold/supplier_spend_analysis")
print(f"[SUCCESS] Supplier Spend Analysis: {supplier_spend.count():,} records")

# 2. Cost Center Variance (Budget vs Actuals)
# Note: Simplified join logic for demo (aggregating transactions to month level first)
print("\nCreating budget_variance...")
monthly_spend = transactions.filter(col("status") == "POSTED") \
    .withColumn("month", date_format(col("transaction_date"), "yyyy-MM-01")) \
    .groupBy("cost_center", "month") \
    .agg(_sum("amount").alias("actual_spend"))

# Normalize budget month format if needed (assuming budgets.month is 'YYYY-MM-DD')
budget_agg = budgets.groupBy("cost_center", "month") \
    .agg(_sum("budget_amount").alias("planned_budget"))

variance = monthly_spend.join(budget_agg, ["cost_center", "month"], "outer") \
    .na.fill(0) \
    .withColumn("variance", col("planned_budget") - col("actual_spend")) \
    .withColumn("utilization_pct", (col("actual_spend") / col("planned_budget")) * 100) \
    .withColumn("created_at", current_timestamp())

variance.write.format("delta").mode("overwrite").save("s3a://gold/budget_variance")
print(f"[SUCCESS] Budget Variance: {variance.count():,} records")

# 3. Monthly Spend Trends (Executive view)
print("\nCreating executive_spend_trends...")
spend_trends = transactions.filter(col("status") == "POSTED") \
    .withColumn("month", date_format(col("transaction_date"), "yyyy-MM")) \
    .groupBy("month") \
    .agg(
        _sum("amount").alias("total_spend"),
        count("transaction_id").alias("transaction_volume"),
        countDistinct("supplier_id").alias("active_suppliers")
    ) \
    .orderBy("month") \
    .withColumn("created_at", current_timestamp())

spend_trends.write.format("delta").mode("overwrite").save("s3a://gold/executive_spend_trends")
print(f"[SUCCESS] Executive Spend Trends: {spend_trends.count():,} records")

print("\n=== Gold Layer (Finance KPIs) Complete ===")
spark.stop()
