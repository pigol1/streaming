"""Flink SQL job: 1-min tumbling counts of add_to_cart / checkout per product, allowlisted pages only."""
import argparse
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

DEFAULT_PAGES = "/home,/product,/cart,/checkout"


def source_ddl(path, streaming):
    monitor = "'source.monitor-interval' = '1s'," if streaming else ""
    return f"""
    CREATE TABLE clicks (
      event_id STRING, event_type STRING, page STRING, product_id STRING,
      quantity INT, price DOUBLE, user_id STRING, session_id STRING,
      ts TIMESTAMP_LTZ(3),
      WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
    ) WITH (
      'connector' = 'filesystem',
      'path' = '{os.path.abspath(path)}',
      'format' = 'json',
      {monitor}
      'json.ignore-parse-errors' = 'true',
      'json.timestamp-format.standard' = 'ISO-8601'
    )"""


def agg_query(pages):
    allow = ", ".join("'" + p.strip().replace("'", "''") + "'" for p in pages)
    return f"""
    SELECT window_start, window_end, product_id, event_type,
           COUNT(*) AS events, SUM(quantity) AS units, ROUND(SUM(quantity * price), 2) AS `value`
    FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
    WHERE '/' || SPLIT_INDEX(SPLIT_INDEX(page, '?', 0), '/', 1) IN ({allow})
      AND event_type IN ('add_to_cart', 'checkout')
    GROUP BY window_start, window_end, product_id, event_type"""


def make_env(path, streaming):
    settings = EnvironmentSettings.in_streaming_mode() if streaming else EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(settings)
    conf = t_env.get_config()
    # ponytail: parallelism 1 keeps watermarks simple for a local demo; raise with a real source like Kafka
    conf.set("parallelism.default", "1")
    conf.set("table.exec.source.idle-timeout", "10 s")
    conf.set("table.local-time-zone", "UTC")
    t_env.execute_sql(source_ddl(path, streaming))
    return t_env


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--in", dest="path", default="data/events")
    p.add_argument("--pages", default=DEFAULT_PAGES, help="comma-separated top-level pages to keep")
    a = p.parse_args(argv)

    os.makedirs(a.path, exist_ok=True)
    t_env = make_env(a.path, streaming=True)
    t_env.execute_sql("""
    CREATE TABLE console (
      window_start TIMESTAMP(3), window_end TIMESTAMP(3), product_id STRING, event_type STRING,
      events BIGINT, units INT, `value` DOUBLE
    ) WITH ('connector' = 'print')""")
    print(f"watching {os.path.abspath(a.path)} for pages {a.pages}; first window prints ~1 min after data starts", flush=True)
    t_env.execute_sql("INSERT INTO console " + agg_query(a.pages.split(","))).wait()


if __name__ == "__main__":
    main()
