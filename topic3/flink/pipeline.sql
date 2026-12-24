-- v0.1: SQL streaming. Topic đầu vào/đầu ra dùng JSON.
-- Dùng processing time để có kết quả ngay cả khi thị trường thưa giao dịch.
-- Producer bảo đảm thứ tự bar tăng dần theo từng `symbol` trong mỗi run_id.
-- Đếm số bar để không gọi trung bình thiếu mẫu là SMA20/SMA50.
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.exec.state.ttl' = '24 h';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'topic3-stock-news';
CREATE TABLE stock_prices (
  `symbol` STRING, timestamp_ms BIGINT, ingested_ms BIGINT,
  run_id STRING, `mode` STRING, feed STRING,
  open_price DOUBLE, high_price DOUBLE, low_price DOUBLE,
  close_price DOUBLE, volume DOUBLE,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'stock-prices',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json',
  'properties.group.id' = 'topic3-stock_prices',
  'scan.startup.mode' = 'earliest-offset'
);
CREATE TABLE market_news (
  article_id STRING, `symbol` STRING, headline STRING, `source` STRING,
  `url` STRING, timestamp_ms BIGINT, ingested_ms BIGINT,
  sentiment DOUBLE, `mode` STRING, run_id STRING,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'market-news',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json',
  'properties.group.id' = 'topic3-market_news',
  'scan.startup.mode' = 'earliest-offset'
);
CREATE TABLE price_analytics (
  `symbol` STRING, timestamp_ms BIGINT, ingested_ms BIGINT,
  run_id STRING, `mode` STRING, feed STRING,
  open_price DOUBLE, high_price DOUBLE, low_price DOUBLE,
  close_price DOUBLE, volume DOUBLE,
  samples20 BIGINT, sma20 DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'price-analytics',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json'
);
CREATE TABLE price_sma50 (
  `symbol` STRING, timestamp_ms BIGINT, run_id STRING, `mode` STRING,
  samples50 BIGINT, sma50 DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'price-sma50',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json'
);
CREATE TABLE news_analytics (
  article_id STRING, `symbol` STRING, headline STRING, `source` STRING,
  `url` STRING, timestamp_ms BIGINT, ingested_ms BIGINT,
  sentiment DOUBLE, `mode` STRING, run_id STRING,
  sentiment_label STRING, samples10 BIGINT, avg_sentiment_10 DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'news-analytics',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json'
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO price_analytics
SELECT `symbol`, timestamp_ms, ingested_ms, run_id, `mode`, feed,
       open_price, high_price, low_price, close_price, volume,
       COUNT(*) OVER w,
       CASE WHEN COUNT(*) OVER w = 20 THEN AVG(close_price) OVER w ELSE CAST(NULL AS DOUBLE) END
FROM stock_prices
WINDOW w AS (PARTITION BY run_id, `symbol` ORDER BY pt ROWS BETWEEN 19 PRECEDING AND CURRENT ROW);

INSERT INTO price_sma50
SELECT `symbol`, timestamp_ms, run_id, `mode`,
       COUNT(*) OVER w,
       CASE WHEN COUNT(*) OVER w = 50 THEN AVG(close_price) OVER w ELSE CAST(NULL AS DOUBLE) END
FROM stock_prices
WINDOW w AS (PARTITION BY run_id, `symbol` ORDER BY pt ROWS BETWEEN 49 PRECEDING AND CURRENT ROW);

INSERT INTO news_analytics
SELECT article_id, `symbol`, headline, `source`, `url`, timestamp_ms, ingested_ms,
       sentiment, `mode`, run_id,
       CASE WHEN sentiment >= 0.05 THEN 'positive'
            WHEN sentiment <= -0.05 THEN 'negative'
            ELSE 'neutral' END,
       COUNT(*) OVER w, AVG(sentiment) OVER w
FROM market_news
WINDOW w AS (PARTITION BY run_id, `symbol` ORDER BY pt ROWS BETWEEN 9 PRECEDING AND CURRENT ROW);
END;
