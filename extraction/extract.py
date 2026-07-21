"""
extract.py
----------
Batch extraction layer: pulls tables out of the Postgres OLTP database,
lands them locally as Parquet under data/bronze/<table>/extract_date=.../,
then pushes each extract up to a Databricks Unity Catalog Volume using the
Databricks CLI.

This mimics a real nightly batch ETL job. Two extraction strategies are used:

  - FULL   : re-snapshot the whole table every run. Used for small,
             rarely-changing reference tables (categories, warehouses).
  - INCREMENTAL (watermark column) : only rows where `updated_at` is newer
             than the last recorded watermark. Used for mutable tables
             (customers, products, inventory, orders).
  - INCREMENTAL (id watermark) : only rows with a PK greater than the last
             recorded max id. Used for append-only tables with no
             updated_at column (order_items).

Usage:
    python extract.py                  # extract all configured tables
    python extract.py --table orders   # extract a single table
    python extract.py --reset-state    # forget all watermarks (full re-pull)

Requires the Databricks CLI to already be installed and configured
(`databricks configure --token`) — see README.md for setup steps.
"""

import os
import json
import argparse
import subprocess
from datetime import datetime, date
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STATE_FILE = Path(__file__).resolve().parent / "state" / "watermarks.json"
LOCAL_BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

DATABRICKS_CATALOG = os.getenv("DATABRICKS_CATALOG", "ecommerce")
DATABRICKS_SCHEMA = os.getenv("DATABRICKS_SCHEMA", "bronze")
DATABRICKS_VOLUME = os.getenv("DATABRICKS_VOLUME", "raw_landing")

# ------------------------------------------------------------------
# Table extraction config
#   mode: "full" | "incremental_ts" | "incremental_id"
#   watermark_col: column used to filter/track progress
# ------------------------------------------------------------------
TABLE_CONFIG = {
    "categories": {"mode": "full"},
    "warehouses": {"mode": "full"},
    "products":   {"mode": "incremental_ts", "watermark_col": "updated_at", "pk": "product_id"},
    "customers":  {"mode": "incremental_ts", "watermark_col": "updated_at", "pk": "customer_id"},
    "inventory":  {"mode": "incremental_ts", "watermark_col": "updated_at", "pk": None},
    "orders":     {"mode": "incremental_ts", "watermark_col": "updated_at", "pk": "order_id"},
    "order_items": {"mode": "incremental_id", "watermark_col": "order_item_id", "pk": "order_item_id"},
}


def build_connection_url(user, password, host, port, dbname):
    encoded_user = quote_plus(user)
    encoded_password = quote_plus(password)
    return f"postgresql+psycopg2://{encoded_user}:{encoded_password}@{host}:{port}/{dbname}"


def get_engine():
    user = os.getenv("DB_USER", "postgres")
    password = os.getenv("DB_PASSWORD", "postgres")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    dbname = os.getenv("DB_NAME", "ecommerce")
    url = build_connection_url(user, password, host, port, dbname)
    return create_engine(url)


def load_state():
    if STATE_FILE.exists():
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    return {}


def save_state(state):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2, default=str)


def build_query(table, config, state):
    if config["mode"] == "full":
        return f"SELECT * FROM {table}"

    if config["mode"] == "incremental_ts":
        watermark_col = config["watermark_col"]
        last_value = state.get(table, {}).get("last_watermark")
        if last_value:
            return (
                f"SELECT * FROM {table} "
                f"WHERE {watermark_col} > '{last_value}' "
                f"ORDER BY {watermark_col}"
            )
        return f"SELECT * FROM {table} ORDER BY {watermark_col}"

    if config["mode"] == "incremental_id":
        id_col = config["watermark_col"]
        last_id = state.get(table, {}).get("last_watermark", 0)
        return f"SELECT * FROM {table} WHERE {id_col} > {last_id} ORDER BY {id_col}"

    raise ValueError(f"Unknown extraction mode for {table}: {config['mode']}")


def update_watermark(table, config, df, state):
    if config["mode"] == "full":
        return  # no watermark to track

    watermark_col = config["watermark_col"]
    if df.empty:
        return  # nothing new, leave watermark untouched

    new_watermark = df[watermark_col].max()
    state.setdefault(table, {})["last_watermark"] = new_watermark
    state[table]["last_extracted_at"] = datetime.now().isoformat()


def extract_table(engine, table, config, state, extract_date):
    query = build_query(table, config, state)
    print(f"[{table}] running: {query}")
    df = pd.read_sql(query, engine)
    print(f"[{table}] pulled {len(df)} rows")

    if df.empty and config["mode"] != "full":
        print(f"[{table}] no new rows, skipping write/upload")
        return

    local_dir = LOCAL_BRONZE_DIR / table / f"extract_date={extract_date}"
    local_dir.mkdir(parents=True, exist_ok=True)
    local_file = local_dir / "data.parquet"
    df.to_parquet(local_file, index=False)
    print(f"[{table}] wrote {local_file}")

    update_watermark(table, config, df, state)
    upload_to_databricks(table, extract_date, local_dir)


def upload_to_databricks(table, extract_date, local_dir):
    remote_path = (
        f"dbfs:/Volumes/{DATABRICKS_CATALOG}/{DATABRICKS_SCHEMA}/{DATABRICKS_VOLUME}/"
        f"{table}/extract_date={extract_date}"
    )
    cmd = ["databricks", "fs", "cp", "-r", str(local_dir), remote_path, "--overwrite"]
    print(f"[{table}] uploading -> {remote_path}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"[{table}] UPLOAD FAILED:\n{result.stderr}")
    else:
        print(f"[{table}] upload complete")


def run(tables_to_run):
    state = load_state()
    engine = get_engine()
    extract_date = date.today().isoformat()

    for table in tables_to_run:
        config = TABLE_CONFIG[table]
        extract_table(engine, table, config, state, extract_date)

    save_state(state)
    print("Extraction cycle complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract OLTP tables into the bronze landing zone")
    parser.add_argument("--table", choices=list(TABLE_CONFIG.keys()),
                         help="Extract a single table instead of all configured tables")
    parser.add_argument("--reset-state", action="store_true",
                         help="Clear all watermarks (forces a full re-pull on next run)")
    args = parser.parse_args()

    if args.reset_state:
        save_state({})
        print("Watermark state cleared.")

    tables = [args.table] if args.table else list(TABLE_CONFIG.keys())
    run(tables)