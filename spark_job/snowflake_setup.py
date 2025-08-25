"""
snowflake_setup.py
Helper to bootstrap Snowflake objects for the MVP.
Creates DB, schema, tables if they don’t exist.
Optionally seeds catalog/events from CSV files.
"""

import os
import csv
import snowflake.connector

# print(os.getenv("SNOWFLAKE_DATABASE"))

# --- Environment defaults ---
SF_DB = os.getenv("SNOWFLAKE_DATABASE")
SF_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")  # optional
SF_ROLE = os.getenv("SNOWFLAKE_ROLE")            # optional

# --- Connect ---
def sf_conn():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=SF_WAREHOUSE if SF_WAREHOUSE else None,
        role=SF_ROLE if SF_ROLE else None,
    )

# --- DDLs ---

DDL_WAREHOUSE = f"""
CREATE WAREHOUSE IF NOT EXISTS DEMO_WH
  WITH WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;
"""

DDL_CATALOG = f"""
CREATE TABLE IF NOT EXISTS {SF_DB}.{SF_SCHEMA}.CATALOG (
  item_id STRING PRIMARY KEY,
  category STRING,
  price NUMBER(10,2),
  margin FLOAT,
  in_stock BOOLEAN
);
"""

DDL_EVENTS = f"""
CREATE TABLE IF NOT EXISTS {SF_DB}.{SF_SCHEMA}.EVENTS (
  user_id STRING,
  item_id STRING,
  event_type STRING,
  ts TIMESTAMP_NTZ
);
"""

DDL_CATEGORY_SCORES = f"""
CREATE TABLE IF NOT EXISTS {SF_DB}.{SF_SCHEMA}.CATEGORY_ITEM_SCORES (
  category STRING,
  item_id STRING,
  score FLOAT,
  updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  PRIMARY KEY (category, item_id)
);
"""

def ensure_warehouse():
    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(DDL_WAREHOUSE)
        print("[INFO] Warehouse DEMO_WH ensured.")
    finally:
        cur.close()
        conn.close()

def ensure_snowflake_objects():
    """Create DB, schema, and core tables if not exist."""
    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {SF_DB}")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_DB}.{SF_SCHEMA}")
        cur.execute(f"USE DATABASE {SF_DB}")
        cur.execute(f"USE SCHEMA {SF_SCHEMA}")
        if SF_WAREHOUSE:
            cur.execute(f"USE WAREHOUSE {SF_WAREHOUSE}")
        if SF_ROLE:
            cur.execute(f"USE ROLE {SF_ROLE}")

        cur.execute(DDL_CATALOG)
        cur.execute(DDL_EVENTS)
        cur.execute(DDL_CATEGORY_SCORES)
    finally:
        cur.close()
        conn.close()

def seed_catalog_from_csv(csv_path="data/catalog.csv"):
    """Seed catalog table with CSV rows if empty."""
    if not os.path.exists(csv_path):
        print(f"[WARN] Catalog file {csv_path} not found.")
        return
    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"SELECT COUNT(*) FROM {SF_DB}.{SF_SCHEMA}.CATALOG")
        (count,) = cur.fetchone()
        if count and count > 0:
            print("[INFO] Catalog already populated, skipping seed.")
            return

        rows = []
        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                rows.append((
                    r["item_id"],
                    r["category"],
                    float(r["price"]),
                    float(r["margin"]),
                    str(r["in_stock"]).lower() in ("true","1","t","yes","y")
                ))
        if rows:
            cur.executemany(
                f"INSERT INTO {SF_DB}.{SF_SCHEMA}.CATALOG "
                "(item_id, category, price, margin, in_stock) VALUES (%s,%s,%s,%s,%s)",
                rows
            )
            conn.commit()
            print(f"[INFO] Seeded {len(rows)} rows into CATALOG.")
    finally:
        cur.close()
        conn.close()


def seed_events_from_csv(csv_path="data/seed_events.csv"):
    """Insert only NEW events by MERGE on (user_id, item_id, event_type, ts)."""

    if not os.path.exists(csv_path):
        print(f"[WARN] Events file {csv_path} not found."); return

    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"USE DATABASE {SF_DB}")
        cur.execute(f"USE SCHEMA {SF_SCHEMA}")
        if SF_WAREHOUSE: cur.execute(f"USE WAREHOUSE {SF_WAREHOUSE}")

        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            inserted = 0
            for r in reader:
                cur.execute(
                    f"""
                    MERGE INTO {SF_DB}.{SF_SCHEMA}.EVENTS t
                    USING (SELECT %s AS user_id, %s AS item_id, %s AS event_type, %s AS ts) s
                    ON  t.user_id    = s.user_id
                    AND t.item_id    = s.item_id
                    AND t.event_type = s.event_type
                    AND t.ts         = s.ts
                    WHEN NOT MATCHED THEN
                      INSERT (user_id, item_id, event_type, ts)
                      VALUES (s.user_id, s.item_id, s.event_type, s.ts)
                    """,
                    (r["user_id"], r["item_id"], r["event_type"], r["ts"])
                )
                # No need to count matches; only new rows get inserted.
                inserted += 1  # for logging only
        conn.commit()
        print(f"[INFO] CSV events upserted via MERGE on natural keys (dedup). {inserted} rows affected.")
    finally:
        cur.close()
        conn.close()


# ensure_warehouse()

# ensure_snowflake_objects()

# seed_catalog_from_csv()

# seed_events_from_csv()  