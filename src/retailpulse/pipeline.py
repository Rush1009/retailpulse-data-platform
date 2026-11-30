"""Build bronze, silver, and gold retail data products with local PySpark."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LOGGER = logging.getLogger("retailpulse.pipeline")
MAX_REJECTION_RATE = 0.10

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)
PRODUCT_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("list_price", DoubleType(), True),
    ]
)
ORDER_ITEM_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("order_status", StringType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)


def _normalize_root(root: str | Path) -> str:
    value = str(root).rstrip("/")
    if value.startswith(("abfss://", "wasbs://", "s3a://")):
        return value
    return str(Path(value).resolve())


def _join_root(root: str, *parts: str) -> str:
    if root.startswith(("abfss://", "wasbs://", "s3a://")):
        return "/".join((root.rstrip("/"), *(part.strip("/") for part in parts)))
    return str(Path(root).joinpath(*parts))


def _source_files(raw_root: str, entity: str) -> list[str] | str:
    if raw_root.startswith(("abfss://", "wasbs://", "s3a://")):
        # Spark resolves this glob on the remote filesystem.
        return _join_root(raw_root, "business_date=*", f"{entity}.jsonl")
    files = sorted(Path(raw_root).glob(f"business_date=*/{entity}.jsonl"))
    if not files:
        raise FileNotFoundError(f"No {entity}.jsonl batches found under {raw_root}")
    return [str(path) for path in files]


def _read_source(
    spark: SparkSession, raw_root: str, entity: str, schema: StructType
) -> DataFrame:
    source = (
        spark.read.schema(schema)
        .option("mode", "PERMISSIVE")
        .json(_source_files(raw_root, entity))
    )
    if raw_root.startswith(("abfss://", "wasbs://", "s3a://")):
        return source.withColumn("_source_file", F.col("_metadata.file_path"))
    return source.withColumn("_source_file", F.input_file_name())


def _write_parquet(dataframe: DataFrame, path: str) -> None:
    dataframe.write.mode("overwrite").parquet(path)


def _read_sql(sql_root: str | Path, name: str) -> str:
    return (Path(sql_root) / "gold" / name).read_text(encoding="utf-8").strip()


def _count(dataframe: DataFrame) -> int:
    return int(dataframe.count())


def run_pipeline(
    raw_root: str | Path,
    lake_root: str | Path,
    sql_root: str | Path | None = None,
) -> dict[str, object]:
    """Run a deterministic full refresh and return row-count metrics."""
    raw_root = _normalize_root(raw_root)
    lake_root = _normalize_root(lake_root)
    if sql_root is None:
        sql_root = str(Path(__file__).resolve().parents[2] / "sql")
    bronze_root = _join_root(lake_root, "bronze")
    silver_root = _join_root(lake_root, "silver")
    gold_root = _join_root(lake_root, "gold")
    quarantine_root = _join_root(lake_root, "quality", "quarantine")

    remote_storage = raw_root.startswith(("abfss://", "wasbs://", "s3a://"))
    if remote_storage:
        spark = SparkSession.builder.getOrCreate()
    else:
        spark = (
            SparkSession.builder.appName("RetailPulseLakehouse")
            .master(os.getenv("SPARK_MASTER", "local[*]"))
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
    try:
        customers_raw = _read_source(spark, raw_root, "customers", CUSTOMER_SCHEMA)
        products_raw = _read_source(spark, raw_root, "products", PRODUCT_SCHEMA)
        items_raw = _read_source(spark, raw_root, "order_items", ORDER_ITEM_SCHEMA)
        source_counts = {
            "customers": _count(customers_raw),
            "products": _count(products_raw),
            "order_items": _count(items_raw),
        }

        for entity, dataframe in (
            ("customers", customers_raw),
            ("products", products_raw),
            ("order_items", items_raw),
        ):
            _write_parquet(dataframe, _join_root(bronze_root, entity))

        customers_norm = (
            customers_raw.withColumn("full_name", F.trim("full_name"))
            .withColumn("email", F.lower(F.trim("email")))
            .withColumn("city", F.initcap(F.trim("city")))
        )
        customers_invalid = customers_norm.filter(
            F.col("customer_id").isNull()
            | F.col("full_name").isNull()
            | (F.length("full_name") == 0)
            | F.col("email").isNull()
            | (~F.col("email").contains("@"))
            | F.col("updated_at").isNull()
        ).withColumn("rejection_reason", F.lit("invalid_customer_fields"))
        # Use a row-level validity predicate because a file can contain both valid and invalid rows.
        customers_valid_candidates = customers_norm.filter(
            F.col("customer_id").isNotNull()
            & F.col("full_name").isNotNull()
            & (F.length("full_name") > 0)
            & F.col("email").isNotNull()
            & F.col("email").contains("@")
            & F.col("updated_at").isNotNull()
        )
        customer_window = Window.partitionBy("customer_id").orderBy(
            F.col("updated_at").desc(), F.col("_source_file").desc()
        )
        customers_silver = (
            customers_valid_candidates.withColumn("_row_num", F.row_number().over(customer_window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )

        products_norm = (
            products_raw.withColumn("product_name", F.trim("product_name"))
            .withColumn("category", F.initcap(F.trim("category")))
        )
        products_invalid = products_norm.filter(
            F.col("product_id").isNull()
            | F.col("product_name").isNull()
            | (F.length("product_name") == 0)
            | F.col("category").isNull()
            | F.col("list_price").isNull()
            | (F.col("list_price") < 0)
        ).withColumn("rejection_reason", F.lit("invalid_product_fields"))
        products_valid = products_norm.filter(
            F.col("product_id").isNotNull()
            & F.col("product_name").isNotNull()
            & (F.length("product_name") > 0)
            & F.col("category").isNotNull()
            & F.col("list_price").isNotNull()
            & (F.col("list_price") >= 0)
        )
        product_window = Window.partitionBy("product_id").orderBy(F.col("_source_file").desc())
        products_silver = (
            products_valid.withColumn("_row_num", F.row_number().over(product_window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )

        items_norm = items_raw.withColumn("order_status", F.upper(F.trim("order_status")))
        allowed_statuses = ("COMPLETED", "SHIPPED", "CANCELLED", "RETURNED")
        items_invalid = items_norm.filter(
            F.col("order_item_id").isNull()
            | F.col("order_id").isNull()
            | F.col("customer_id").isNull()
            | F.col("product_id").isNull()
            | F.col("quantity").isNull()
            | (F.col("quantity") <= 0)
            | F.col("unit_price").isNull()
            | (F.col("unit_price") < 0)
            | F.col("order_ts").isNull()
            | F.col("updated_at").isNull()
            | (~F.col("order_status").isin(*allowed_statuses))
        ).withColumn("rejection_reason", F.lit("invalid_order_item_fields"))
        items_valid = items_norm.filter(
            F.col("order_item_id").isNotNull()
            & F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("product_id").isNotNull()
            & F.col("quantity").isNotNull()
            & (F.col("quantity") > 0)
            & F.col("unit_price").isNotNull()
            & (F.col("unit_price") >= 0)
            & F.col("order_ts").isNotNull()
            & F.col("updated_at").isNotNull()
            & F.col("order_status").isin(*allowed_statuses)
        )
        item_window = Window.partitionBy("order_item_id").orderBy(
            F.col("updated_at").desc(), F.col("_source_file").desc()
        )
        items_deduped = (
            items_valid.withColumn("_row_num", F.row_number().over(item_window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )
        valid_customer_ids = customers_silver.select("customer_id").distinct()
        valid_product_ids = products_silver.select("product_id").distinct()
        customer_matched_items = items_deduped.join(
            valid_customer_ids, on="customer_id", how="left_semi"
        )
        orphan_items = (
            items_deduped.join(valid_customer_ids, on="customer_id", how="left_anti")
            .withColumn("rejection_reason", F.lit("unknown_customer"))
        )
        product_orphans = (
            customer_matched_items.join(valid_product_ids, on="product_id", how="left_anti")
            .withColumn("rejection_reason", F.lit("unknown_product"))
        )
        items_silver = (
            customer_matched_items
            .join(valid_product_ids, on="product_id", how="left_semi")
        )

        for name, dataframe in (
            ("customers", customers_silver),
            ("products", products_silver),
            ("order_items", items_silver),
        ):
            _write_parquet(dataframe, _join_root(silver_root, name))

        fact = (
            items_silver.join(
                customers_silver.select("customer_id", "full_name", "email", "city"),
                on="customer_id",
                how="inner",
            )
            .join(
                products_silver.select("product_id", "product_name", "category"),
                on="product_id",
                how="inner",
            )
            .withColumn("line_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
        )
        fact.createOrReplaceTempView("fact_order_items")
        customers_silver.createOrReplaceTempView("silver_customers")
        daily_sales = spark.sql(_read_sql(sql_root, "daily_sales.sql"))
        product_performance = spark.sql(_read_sql(sql_root, "product_performance.sql"))
        customer_360 = spark.sql(_read_sql(sql_root, "customer_360.sql"))

        _write_parquet(fact, _join_root(gold_root, "fact_order_items"))
        _write_parquet(daily_sales, _join_root(gold_root, "daily_sales"))
        _write_parquet(product_performance, _join_root(gold_root, "product_performance"))
        _write_parquet(customer_360, _join_root(gold_root, "customer_360"))

        quarantine = {
            "customers": customers_invalid,
            "products": products_invalid,
            "order_items_invalid": items_invalid,
            "order_items_unknown_customer": orphan_items,
            "order_items_unknown_product": product_orphans,
        }
        rejected_counts: dict[str, int] = {}
        for name, dataframe in quarantine.items():
            count = _count(dataframe)
            rejected_counts[name] = count
            _write_parquet(dataframe, _join_root(quarantine_root, name))

        accepted_count = _count(items_silver)
        rejected_order_count = (
            rejected_counts["order_items_invalid"]
            + rejected_counts["order_items_unknown_customer"]
            + rejected_counts["order_items_unknown_product"]
        )
        input_order_count = source_counts["order_items"]
        rejection_rate = rejected_order_count / input_order_count if input_order_count else 0.0
        if accepted_count == 0:
            raise ValueError("Quality gate failed: no valid order items were produced")
        if rejection_rate > MAX_REJECTION_RATE:
            raise ValueError(
                f"Quality gate failed: order-item rejection rate {rejection_rate:.2%} exceeds "
                f"{MAX_REJECTION_RATE:.0%}"
            )

        metrics: dict[str, object] = {
            "pipeline": "retailpulse_lakehouse",
            "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "raw_rows": source_counts,
            "deduplicated_rows": {
                "customers": _count(customers_valid_candidates) - _count(customers_silver),
                "products": _count(products_valid) - _count(products_silver),
                "order_items": _count(items_valid) - _count(items_deduped),
            },
            "silver_rows": {
                "customers": _count(customers_silver),
                "products": _count(products_silver),
                "order_items": accepted_count,
            },
            "quarantined_rows": rejected_counts,
            "order_item_rejection_rate": round(rejection_rate, 6),
            "gold_rows": {
                "fact_order_items": _count(fact),
                "daily_sales": _count(daily_sales),
                "product_performance": _count(product_performance),
                "customer_360": _count(customer_360),
            },
            "quality_gate": "passed",
        }
        metrics_path = _join_root(lake_root, "quality", "run_metrics")
        if lake_root.startswith(("abfss://", "wasbs://", "s3a://")):
            spark.createDataFrame([(json.dumps(metrics),)], ["value"]).write.mode("overwrite").text(
                metrics_path
            )
        else:
            local_metrics_path = Path(lake_root) / "quality" / "run_metrics.json"
            local_metrics_path.parent.mkdir(parents=True, exist_ok=True)
            local_metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        LOGGER.info("RetailPulse run complete: %s", metrics)
        return metrics
    finally:
        if not remote_storage:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw"))
    parser.add_argument("--lake-root", type=Path, default=Path("data/lake"))
    parser.add_argument("--sql-root", type=Path, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_pipeline(args.raw_root, args.lake_root, args.sql_root)


if __name__ == "__main__":
    main()
