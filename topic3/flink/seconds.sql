SET 'pipeline.name' = 'topic3-stock-seconds';
SET 'table.exec.state.ttl' = '24 h';
SET 'parallelism.default' = '1';
CREATE TABLE seconds_source (
  symbol STRING, timestamp_ms BIGINT, ingested_ms BIGINT, run_id STRING,
  feed STRING, open_price DOUBLE, high_price DOUBLE, low_price DOUBLE,
  close_price DOUBLE, volume DOUBLE, pt AS PROCTIME()
) WITH (
  'connector' = 'kafka', 'topic' = 'stock-seconds',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'topic3-stock-seconds',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
CREATE TABLE seconds_sink (
  symbol STRING, timestamp_ms BIGINT, ingested_ms BIGINT, run_id STRING,
  feed STRING, open_price DOUBLE, high_price DOUBLE, low_price DOUBLE,
  close_price DOUBLE, volume DOUBLE, sma20 DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'second-analytics',
  'properties.bootstrap.servers' = 'redpanda:9092', 'format' = 'json'
);
CREATE TABLE seconds_sma50 (
  symbol STRING, timestamp_ms BIGINT, ingested_ms BIGINT, run_id STRING, sma50 DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'second-sma50',
  'properties.bootstrap.servers' = 'redpanda:9092', 'format' = 'json'
);
EXECUTE STATEMENT SET
BEGIN
INSERT INTO seconds_sink
SELECT symbol, timestamp_ms, ingested_ms, run_id, feed, open_price, high_price, low_price,
       close_price, volume, CASE WHEN COUNT(*) OVER w = 20 THEN AVG(close_price) OVER w END
FROM seconds_source
WINDOW w AS (PARTITION BY run_id, symbol ORDER BY pt ROWS BETWEEN 19 PRECEDING AND CURRENT ROW);
INSERT INTO seconds_sma50
SELECT symbol, timestamp_ms, ingested_ms, run_id,
       CASE WHEN COUNT(*) OVER w = 50 THEN AVG(close_price) OVER w END
FROM seconds_source
WINDOW w AS (PARTITION BY run_id, symbol ORDER BY pt ROWS BETWEEN 49 PRECEDING AND CURRENT ROW);
END;
