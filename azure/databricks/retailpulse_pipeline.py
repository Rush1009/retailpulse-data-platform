# Databricks notebook source
"""ADF entry point for the RetailPulse PySpark lakehouse pipeline."""

import json
import sys

dbutils.widgets.text("raw_root", "")
dbutils.widgets.text("lake_root", "")
dbutils.widgets.text("repo_root", "")

raw_root = dbutils.widgets.get("raw_root").strip()
lake_root = dbutils.widgets.get("lake_root").strip()
repo_root = dbutils.widgets.get("repo_root").rstrip("/")
if not raw_root or not lake_root or not repo_root:
    raise ValueError("raw_root, lake_root, and repo_root notebook parameters are required")

sys.path.insert(0, f"{repo_root}/src")
from retailpulse.pipeline import run_pipeline  # noqa: E402

metrics = run_pipeline(
    raw_root=raw_root,
    lake_root=lake_root,
    sql_root=f"{repo_root}/sql",
)
dbutils.notebook.exit(
    json.dumps(
        {
            "quality_gate": metrics["quality_gate"],
            "silver_rows": metrics["silver_rows"],
            "gold_rows": metrics["gold_rows"],
            "order_item_rejection_rate": metrics["order_item_rejection_rate"],
        }
    )
)
