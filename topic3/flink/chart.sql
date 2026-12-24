SET 'pipeline.name' = 'topic3-chart-events';
SET 'parallelism.default' = '1';
CREATE TABLE chart_source (
  symbol STRING, kind STRING, timestamp_ms BIGINT, ingested_ms BIGINT,
  event_time STRING, trade_id STRING, venue STRING, open_price DOUBLE,
  high_price DOUBLE, low_price DOUBLE, close_price DOUBLE, volume DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'chart-events', 'format' = 'json',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'topic3-chart-events', 'scan.startup.mode' = 'earliest-offset'
);
CREATE TABLE chart_sink WITH (
  'connector' = 'kafka', 'topic' = 'chart-analytics', 'format' = 'json',
  'properties.bootstrap.servers' = 'redpanda:9092'
) LIKE chart_source (EXCLUDING OPTIONS);
INSERT INTO chart_sink SELECT * FROM chart_source
WHERE kind IN ('tick', '1d') AND close_price > 0 AND volume >= 0;
