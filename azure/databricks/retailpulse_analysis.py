# Databricks notebook source
dbutils.widgets.text("lake_root", "", "Lakehouse root")

# COMMAND ----------

from pyspark.sql import functions as F

lake_root = dbutils.widgets.get("lake_root").strip().rstrip("/")
if not lake_root:
    raise ValueError("Set the lake_root widget to the ADLS lakehouse path, then run again")

daily_sales = spark.read.parquet(f"{lake_root}/gold/daily_sales")
product_performance = spark.read.parquet(f"{lake_root}/gold/product_performance")

# COMMAND ----------

display(daily_sales.orderBy(F.col("order_date").desc(), "category", "city"))

# COMMAND ----------

category_sales = (
    daily_sales.groupBy("category")
    .agg(
        F.sum("units_sold").alias("units_sold"),
        F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
    )
    .orderBy(F.col("gross_revenue").desc())
)
display(category_sales)

# COMMAND ----------

display(product_performance.orderBy(F.col("gross_revenue").desc()).limit(10))
