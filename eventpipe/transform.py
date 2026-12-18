"""The events table -> analytics tables ("gold"), each one SQL statement.

    sessions    one row per session (a user's events with no gap over 30 minutes)
    daily       per UTC date: events, active users, sessions started, purchases, revenue
    funnel      sessions that reached each step: any event, product view, cart, purchase
    retention   per signup cohort and day offset: how many of the cohort were active
    products    revenue and conversion per product
"""
import pathlib

import duckdb

from . import SESSION_GAP_MS
from .compact import events_glob

DAY = "CAST(to_timestamp({col} / 1000) AT TIME ZONE 'UTC' AS DATE)"

SESSIONS = f"""
WITH ordered AS (
    SELECT *, ts - lag(ts) OVER (PARTITION BY user_id ORDER BY ts, event_id) AS gap FROM events
), numbered AS (
    SELECT *, sum(CASE WHEN gap IS NULL OR gap > {SESSION_GAP_MS} THEN 1 ELSE 0 END)
                  OVER (PARTITION BY user_id ORDER BY ts, event_id) AS session_no
    FROM ordered
)
SELECT user_id, session_no,
       min(ts) AS start_ts, max(ts) AS end_ts, count(*) AS events,
       {DAY.format(col="min(ts)")} AS start_date,
       bool_or(type = 'product_view') AS viewed_product,
       bool_or(type = 'add_to_cart')  AS added_to_cart,
       bool_or(type = 'purchase')     AS purchased,
       CAST(round(coalesce(sum(amount), 0) * 100) AS BIGINT) AS revenue_cents
FROM numbered GROUP BY user_id, session_no
"""

DAILY = f"""
WITH by_event AS (
    SELECT {DAY.format(col="ts")} AS date, count(*) AS events, count(DISTINCT user_id) AS active_users,
           count(*) FILTER (WHERE type = 'purchase') AS purchases,
           CAST(round(coalesce(sum(amount), 0) * 100) AS BIGINT) AS revenue_cents
    FROM events GROUP BY 1
), by_session AS (
    SELECT start_date AS date, count(*) AS sessions FROM sessions GROUP BY 1
)
SELECT e.date, e.events, e.active_users, coalesce(s.sessions, 0) AS sessions, e.purchases, e.revenue_cents
FROM by_event e LEFT JOIN by_session s USING (date) ORDER BY e.date
"""

FUNNEL = """
SELECT * FROM (VALUES
    (1, 'session',      (SELECT count(*) FROM sessions)),
    (2, 'product_view', (SELECT count(*) FROM sessions WHERE viewed_product)),
    (3, 'add_to_cart',  (SELECT count(*) FROM sessions WHERE added_to_cart)),
    (4, 'purchase',     (SELECT count(*) FROM sessions WHERE purchased))
) AS t(step, name, sessions) ORDER BY step
"""

RETENTION = f"""
WITH active AS (
    SELECT DISTINCT user_id, {DAY.format(col="ts")} AS date FROM events
), cohort AS (
    SELECT user_id, min(date) AS cohort_date FROM active GROUP BY user_id
), size AS (
    SELECT cohort_date, count(*) AS cohort_size FROM cohort GROUP BY cohort_date
)
SELECT c.cohort_date, date_diff('day', c.cohort_date, a.date) AS day_offset, count(*) AS users, s.cohort_size
FROM active a JOIN cohort c USING (user_id) JOIN size s USING (cohort_date)
GROUP BY 1, 2, 4 ORDER BY 1, 2
"""

PRODUCTS = """
SELECT product_id,
       count(*) FILTER (WHERE type = 'product_view') AS views,
       count(*) FILTER (WHERE type = 'add_to_cart')  AS carts,
       count(*) FILTER (WHERE type = 'purchase')     AS purchases,
       CAST(round(coalesce(sum(amount), 0) * 100) AS BIGINT) AS revenue_cents
FROM events WHERE product_id IS NOT NULL AND product_id <> ''
GROUP BY product_id ORDER BY revenue_cents DESC, product_id
"""

TABLES = (("daily", DAILY), ("funnel", FUNNEL), ("retention", RETENTION), ("products", PRODUCTS))


def connect(warehouse) -> duckdb.DuckDBPyConnection:
    """A connection with `events` as a view over the Parquet partitions."""
    con = duckdb.connect()
    con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{events_glob(warehouse)}')")
    return con


def build_sessions(warehouse) -> int:
    gold = pathlib.Path(warehouse) / "gold"
    gold.mkdir(parents=True, exist_ok=True)
    con = connect(warehouse)
    con.execute(f"COPY ({SESSIONS}) TO '{gold / 'sessions.parquet'}' (FORMAT PARQUET)")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{gold / 'sessions.parquet'}')").fetchone()[0]
    con.close()
    return n


def build_table(warehouse, name: str) -> int:
    """Build one gold table. Needs the sessions table to exist."""
    gold = pathlib.Path(warehouse) / "gold"
    con = connect(warehouse)
    con.execute(f"CREATE VIEW sessions AS SELECT * FROM read_parquet('{gold / 'sessions.parquet'}')")
    con.execute(f"COPY ({dict(TABLES)[name]}) TO '{gold / (name + '.parquet')}' (FORMAT PARQUET)")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{gold / (name + '.parquet')}')").fetchone()[0]
    con.close()
    return n


def read(warehouse, name: str):
    """A gold table as a pandas DataFrame."""
    con = duckdb.connect()
    df = con.execute(f"SELECT * FROM read_parquet('{pathlib.Path(warehouse) / 'gold' / (name + '.parquet')}')").df()
    con.close()
    return df
