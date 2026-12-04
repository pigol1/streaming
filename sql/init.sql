-- Init script for the Flink SQL Client. Run it from the repo root:
--   $(brew --prefix apache-flink)/libexec/bin/sql-client.sh -i sql/init.sql
-- Keep this DDL in step with source_ddl() in job.py.
-- Run queries in-process, so no cluster on :8081 is needed.
SET 'execution.target' = 'local';
SET 'execution.runtime-mode' = 'streaming';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'parallelism.default' = '1';
SET 'table.exec.source.idle-timeout' = '10 s';
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE clicks (
  event_id STRING, event_type STRING, page STRING, product_id STRING,
  quantity INT, price DOUBLE, user_id STRING, session_id STRING,
  ts TIMESTAMP_LTZ(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'filesystem',
  'path' = 'data/events',
  'format' = 'json',
  'source.monitor-interval' = '1s',
  'json.ignore-parse-errors' = 'true',
  'json.timestamp-format.standard' = 'ISO-8601'
);
