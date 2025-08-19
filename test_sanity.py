#!/usr/bin/env python3
"""
Sanity test script for Day-5 features validation.
"""

import os
import json
import time
import duckdb
import pandas as pd
import subprocess

BUCKET = "gde-crypto-lake-athirathb13"
BASE = f"s3://{BUCKET}/crypto_prices"
PART = "ingestion_date=2025-08-19"

print("== AWS Identity ==")
try:
    result = subprocess.check_output(["aws", "sts", "get-caller-identity"]).decode()
    print(result)
except Exception as e:
    print("AWS CLI not available here (ok if relying on DuckDB httpfs).", e)

print("\n== DuckDB Connection & S3 Setup ==")
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_region='us-east-2';")

# Use environment variables for AWS credentials (more secure)
aws_access_key = os.environ.get('AWS_ACCESS_KEY_ID')
aws_secret_key = os.environ.get('AWS_SECRET_ACCESS_KEY')

if aws_access_key and aws_secret_key:
    con.execute(f"SET s3_access_key_id='{aws_access_key}';")
    con.execute(f"SET s3_secret_access_key='{aws_secret_key}';")
    print("✅ DuckDB configured with S3 access using environment variables")
else:
    print("⚠️  AWS credentials not found in environment variables")
    print("   Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables")

print("\n== List partition files ==")
try:
    files_df = con.execute(f"SELECT * FROM glob('{BASE}/{PART}/*.parquet')").fetchdf()
    print(files_df)
except Exception as e:
    print(f"Could not list files: {e}")

print("\n== Peek data ==")
try:
    data_df = con.execute(f"SELECT * FROM read_parquet('{BASE}/{PART}/*.parquet') LIMIT 5").fetchdf()
    print(data_df)
except Exception as e:
    print(f"Could not read data: {e}")

print("\n== Check for duplicates ==")
try:
    dupe_check = con.execute(f"""
    SELECT 
        COUNT(*) as total_rows,
        COUNT(DISTINCT symbol) as unique_symbols,
        COUNT(*) - COUNT(DISTINCT symbol) as duplicates
    FROM read_parquet('{BASE}/{PART}/*.parquet')
    """).fetchone()
    print(f"Total rows: {dupe_check[0]}, Unique symbols: {dupe_check[1]}, Duplicates: {dupe_check[2]}")
except Exception as e:
    print(f"Could not check duplicates: {e}")

print("\n== Check metrics ==")
try:
    metrics_df = con.execute(f"""
    SELECT 
        dag_run_id, 
        task_id, 
        input_rows, 
        output_rows, 
        execution_time_seconds, 
        success 
    FROM read_parquet('{BASE}/metrics/date=2025-08-19/*.parquet') 
    ORDER BY created_at DESC 
    LIMIT 3
    """).fetchdf()
    print(metrics_df)
except Exception as e:
    print(f"Could not read metrics: {e}")

print("\n== Check watermark ==")
try:
    watermark_data = con.execute(f"SELECT * FROM read_json_auto('{BASE}/_state/watermark.json')").fetchone()
    print(f"Current watermark: {watermark_data[0]}")
except Exception as e:
    print(f"Could not read watermark: {e}")

con.close()
print("\n✅ Sanity test completed!")
