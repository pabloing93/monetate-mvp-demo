from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum as spark_sum
from snowflake_setup import (
    ensure_warehouse,
    ensure_snowflake_objects,
    seed_catalog_from_csv,
    seed_events_from_csv,
)
import snowflake.connector
import os

def compute_popularity(events_df, catalog_df):
    weighted = events_df.withColumn(
        "weight",
        when(col("event_type") == "view", 1)
        .when(col("event_type") == "add_to_cart", 3)
        .when(col("event_type") == "purchase", 5)
        .otherwise(0),
    )
    agg = weighted.groupBy("item_id").agg(spark_sum("weight").alias("score"))
    return agg.join(catalog_df.select("item_id", "category"), "item_id", "left") \
              .select("category", "item_id", "score")

# ---------------------------
# Spark session (quiet logs)
# ---------------------------
spark = (
    SparkSession.builder
    .appName("PopularityJob")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# ---------------------------
# Snowflake connection utils
# ---------------------------
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "DEMO")
SF_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "RECS")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")  # recommended: DEMO_WH
SF_ROLE = os.getenv("SNOWFLAKE_ROLE")

def sf_conn():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=SF_WAREHOUSE if SF_WAREHOUSE else None,
        role=SF_ROLE if SF_ROLE else None,
    )

# ---------------------------
# Bootstrap & optional seed
# ---------------------------

print("[INFO] Ensuring Snowflake objects...")
ensure_warehouse()
ensure_snowflake_objects()

print("[INFO] Seeding catalog if empty (from data/catalog.csv)...")
seed_catalog_from_csv("data/catalog.csv")

# Optional: store raw events copy in Snowflake (good for audits / recompute)
print("[INFO] Seeding events if you want a persistent copy in Snowflake...")
seed_events_from_csv("data/seed_events.csv")

# ---------------------------
# Extract from Snowflake
# ---------------------------
def fetch_table_as_spark_df(query, cols):
    """
    Lightweight extractor using the Snowflake Python Connector.
    For MVP-scale data, this is fine (no extra Spark Snowflake connector jars).
    """
    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"USE DATABASE {SF_DB}")
        cur.execute(f"USE SCHEMA {SF_SCHEMA}")
        if SF_WAREHOUSE:
            cur.execute(f"USE WAREHOUSE {SF_WAREHOUSE}")
        if SF_ROLE:
            cur.execute(f"USE ROLE {SF_ROLE}")

        cur.execute(query)
        rows = cur.fetchall()
    finally:
        cur.close(); conn.close()

    # Create Spark DataFrame from local rows
    return spark.createDataFrame(rows, cols)

# Get catalog from Snowflake
catalog_df = fetch_table_as_spark_df(
    query=f"SELECT item_id, category, price, margin, in_stock FROM {SF_DB}.{SF_SCHEMA}.CATALOG",
    cols=["item_id", "category", "price", "margin", "in_stock"],
)

# Prefer events already in Snowflake (if you seeded them).
# If not, you can still read local CSV to kickstart:
#   events_df = spark.read.csv("/data/seed_events.csv", header=True, inferSchema=True)
# But per your request, we'll EXTRACT from Snowflake EVENTS:
events_df = fetch_table_as_spark_df(
    query=f"SELECT user_id, item_id, event_type, ts FROM {SF_DB}.{SF_SCHEMA}.EVENTS",
    cols=["user_id", "item_id", "event_type", "ts"],
)

# If EVENTS is empty (first run), fall back to local CSV so you can compute something:
# If EVENTS is empty (first run), fall back to local CSV so you can compute something:
if events_df.rdd.isEmpty():
    print("[WARN] Snowflake EVENTS is empty. Falling back to /data/seed_events.csv for the first run.")
    events_df = spark.read.csv("/data/seed_events.csv", header=True, inferSchema=True)

# ---------------------------
# Transform: popularity score
# ---------------------------
# weighted = events_df.withColumn(
#     "weight",
#     when(col("event_type") == "view", 1)
#     .when(col("event_type") == "add_to_cart", 3)
#     .when(col("event_type") == "purchase", 5)
#     .otherwise(0),
# )

# agg = (
#     weighted.groupBy("item_id")
#     .agg(spark_sum("weight").alias("score"))
# )

# # Join with catalog for category
# scores = agg.join(catalog_df.select("item_id", "category"), on="item_id", how="left") \
#             .select("category", "item_id", "score")

scores = compute_popularity(events_df, catalog_df)

# ---------------------------
# Load: MERGE into Snowflake
# ---------------------------
def upsert_category_scores(df):
    """
    Iterates rows and MERGEs into CATEGORY_ITEM_SCORES.
    For MVP size, row-by-row MERGE is fine.
    """
    rows = [tuple(r) for r in df.collect()]
    if not rows:
        print("[INFO] No scores to upsert.")
        return

    conn = sf_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"USE DATABASE {SF_DB}")
        cur.execute(f"USE SCHEMA {SF_SCHEMA}")
        if SF_WAREHOUSE:
            cur.execute(f"USE WAREHOUSE {SF_WAREHOUSE}")
        if SF_ROLE:
            cur.execute(f"USE ROLE {SF_ROLE}")

        for (category, item_id, score) in rows:
            cur.execute(
                f"""
                MERGE INTO {SF_DB}.{SF_SCHEMA}.CATEGORY_ITEM_SCORES t
                USING (SELECT %s AS category, %s AS item_id, %s AS score) s
                ON t.category = s.category AND t.item_id = s.item_id
                WHEN MATCHED THEN UPDATE SET t.score = s.score, t.updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT (category, item_id, score) VALUES (s.category, s.item_id, s.score)
                """,
                (category, item_id, float(score) if score is not None else 0.0)
            )
        conn.commit()
        print(f"[INFO] Upserted {len(rows)} rows into CATEGORY_ITEM_SCORES.")
    finally:
        cur.close(); conn.close()

upsert_category_scores(scores)

spark.stop()
print("[INFO] Popularity job finished.")