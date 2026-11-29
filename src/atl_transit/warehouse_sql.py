"""SQL that publishes Spark-written load tables into the warehouse's raw schema, atomically.

Two patterns:
  * full refresh (GTFS static):        TRUNCATE target; INSERT all rows from the load table
  * lookback-window refresh (realtime): DELETE target rows in the window; INSERT the window
Both run inside one transaction, so readers see the old data or the new data, never a mix.
TRUNCATE (not DROP) keeps the table, so dbt views built on it stay valid.
The INSERT adds any column the load table has and the target lacks (schema evolution: a new column from
Spark appears without a manual migration) and copies by column name, so column order never matters.
"""

from __future__ import annotations

INDEXES = {
    "raw.gtfs_stop_times": ["(trip_id, stop_sequence)"],
    "raw.gtfs_trips": ["(trip_id)"],
    "raw.gtfs_stops": ["(stop_id)"],
    "raw.rt_stop_arrivals": ["(service_date)", "(trip_id, stop_sequence)"],
    "raw.rt_vehicle_pings": ["(event_date)"],
    "raw.rt_arrival_gps_check": ["(service_date)"],
}


def _index_sql(table: str) -> list[str]:
    name = table.split(".")[1]
    return [
        f"CREATE INDEX IF NOT EXISTS {name}_{i}_idx ON {table} {cols}"
        for i, cols in enumerate(INDEXES.get(table, []))
    ]


def _evolve_and_insert_sql(target: str, load: str) -> str:
    """One DO block: ALTER TABLE target ADD COLUMN for each load-table column it lacks, then INSERT by name."""
    load_cols = (f"FROM pg_attribute a WHERE a.attrelid = '{load}'::regclass AND a.attnum > 0 "
                 "AND NOT a.attisdropped")
    return f"""DO $evolve$
DECLARE r record; cols text;
BEGIN
  FOR r IN SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS typ {load_cols}
           AND NOT EXISTS (SELECT 1 FROM pg_attribute t WHERE t.attrelid = '{target}'::regclass
                           AND t.attname = a.attname AND NOT t.attisdropped)
  LOOP
    EXECUTE format('ALTER TABLE {target} ADD COLUMN %I %s', r.attname, r.typ);
  END LOOP;
  SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum) INTO cols {load_cols};
  EXECUTE format('INSERT INTO {target} (%s) SELECT %s FROM {load}', cols, cols);
END $evolve$"""


def full_refresh_sql(target: str, load: str) -> list[str]:
    return [
        f"CREATE TABLE IF NOT EXISTS {target} (LIKE {load})",
        f"TRUNCATE {target}",
        _evolve_and_insert_sql(target, load),
        *_index_sql(target),
        f"DROP TABLE {load}",
        f"ANALYZE {target}",
    ]


def window_refresh_sql(target: str, load: str, date_column: str) -> list[str]:
    """Expects one bound parameter: the cutoff date (%(cutoff)s)."""
    return [
        f"CREATE TABLE IF NOT EXISTS {target} (LIKE {load})",
        f"DELETE FROM {target} WHERE {date_column} >= %(cutoff)s",
        _evolve_and_insert_sql(target, load),
        *_index_sql(target),
        f"DROP TABLE {load}",
        f"ANALYZE {target}",
    ]


def run_in_transaction(conn, statements: list[str], params: dict | None = None) -> None:
    try:
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt, params if "%(" in stmt else None)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
