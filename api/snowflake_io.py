import os
import snowflake.connector

def get_connection():
    conn = snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        database=os.getenv("SNOWFLAKE_DATABASE", "DEMO"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RECS"),
    )
    return conn

def get_category_scores(category, limit=10):
    conn = get_connection()
    cur = conn.cursor()
    query = f"""
        SELECT s.item_id, s.score, c.margin, c.in_stock
        FROM CATEGORY_ITEM_SCORES s
        JOIN CATALOG c ON s.item_id = c.item_id
        WHERE s.category = %s
        ORDER BY s.score DESC
        LIMIT {limit}
    """
    cur.execute(query, (category,))
    rows = cur.fetchall()
    cur.close()
    conn.close()

    # Convert to dicts for API
    return [
        {
            "item_id": r[0],
            "score_before": float(r[1]),
            "margin": float(r[2]),
            "in_stock": bool(r[3]),
        }
        for r in rows
    ]
