-- Bảng phía speed layer (tuần 4). Chạy tự động lần đầu container clickhouse khởi động (volume trống), sau
-- 01_gold_batch_view.sql. Volume đã có dữ liệu thì chạy tay (mọi lệnh đều IF NOT EXISTS):
--   docker exec -i clickhouse clickhouse-client -u bigdata --password ... --multiquery \
--       < infra/clickhouse/init/02_speed_layer.sql
-- Hợp đồng cột: docs/gold_schema.md mục 5. Mọi thời gian là UTC.

CREATE DATABASE IF NOT EXISTS bigdata;

-- Real-time view: mỗi dòng = một sự kiện giá (có giá) đã chấm 3 luật, do jobs/price_stream.py ghi.
-- price_serving (tuần 5) gom bảng này theo (date, platform, product_key, sku_id) cho phần event_time >= cutoff
-- (bigdata.serving_cutoff) rồi UNION ALL với price_batch_daily. Lọc ingest_source != 'test' (sự kiện tiêm thử).
-- Micro-batch chạy lại sau sự cố có thể ghi trùng: ReplacingMergeTree gộp theo khoá ORDER BY (có event_id),
-- đọc chính xác thì dùng FINAL.
CREATE TABLE IF NOT EXISTS bigdata.price_realtime
(
    event_id        String,
    date            Date,                          -- ngày UTC của event_time
    event_time      DateTime64(3, 'UTC'),
    platform        LowCardinality(String),
    product_key     String,
    sku_id          String,                        -- '' khi sự kiện không có sku_id (như price_batch_daily)
    product_id      String,
    master_id       Nullable(String),              -- từ Gold product_master; null nếu chưa có trong Gold
    name_raw        String,
    price_current   Int64,
    price_original  Nullable(Int64),
    discount_pct    Nullable(Float64),
    in_stock        Nullable(UInt8),
    is_anomaly      UInt8,
    anomaly_score   Float64,                       -- 0..1, điểm lớn nhất trong các luật vi phạm
    anomaly_reason  String,                        -- mã luật cách nhau dấu phẩy, '' nếu bình thường
    ingest_source   LowCardinality(String),        -- live | replay | test
    kafka_time      DateTime64(3, 'UTC'),          -- lúc message vào Kafka
    processed_time  DateTime64(3, 'UTC'),          -- lúc speed layer chấm xong
    latency_sec     Float64                        -- processed_time - event_time (live), - kafka_time (replay)
)
ENGINE = ReplacingMergeTree(processed_time)
PARTITION BY date
ORDER BY (platform, product_key, sku_id, event_time, event_id);

-- Cảnh báo: một dòng mỗi alert_id. price_stream ghi status='new'; verify_alerts (mỗi đêm, sau khi batch
-- dựng xong) ghi phiên bản mới status='confirmed' hoặc 'false_positive' với updated_at mới hơn.
-- Luôn đọc bằng FINAL để thấy trạng thái mới nhất.
-- Chống báo lặp: cùng một SKU chỉ có cảnh báo mới khi có luật mới hoặc giá đổi thêm >= 5% trong 24 giờ
-- (config/anomaly_rules.json, alert_cooldown); price_realtime.is_anomaly vẫn đánh dấu từng sự kiện.
CREATE TABLE IF NOT EXISTS bigdata.price_alerts
(
    alert_id          String,                      -- uuid5 từ event_id: cố định, chạy lại không sinh id mới
    event_id          String,
    date              Date,
    event_time        DateTime64(3, 'UTC'),
    alert_time        DateTime64(3, 'UTC'),        -- lúc speed layer phát cảnh báo
    platform          LowCardinality(String),
    product_key       String,                      -- lưu lâu dài theo product_key (master_id có thể đổi)
    sku_id            String,
    product_id        String,
    master_id         Nullable(String),
    name_raw          String,
    price_current     Int64,
    price_original    Nullable(Int64),
    discount_pct      Nullable(Float64),
    baseline_median   Nullable(Float64),           -- M, MAD, Mo của price_baseline lúc chấm
    baseline_mad      Nullable(Float64),
    baseline_original Nullable(Float64),
    market_median     Nullable(Float64),           -- trung vị giá sàn khác (luật 2), null nếu không có
    market_platforms  UInt8,
    anomaly_score     Float64,
    anomaly_reason    String,
    ingest_source     LowCardinality(String),
    latency_sec       Float64,
    status            LowCardinality(String),      -- new | confirmed | false_positive
    verify_reason     String,                      -- luật vẫn vi phạm khi chấm lại bằng dữ liệu batch
    verified_at       Nullable(DateTime64(3, 'UTC')),
    updated_at        DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY date
ORDER BY alert_id;

-- Thống kê cửa sổ trượt 1 giờ và 24 giờ tính tới hiện tại, cho mỗi SKU có sự kiện thật (bỏ 'test').
-- View tính lúc truy vấn trên price_realtime: luôn đúng kể cả khi micro-batch chạy lại, không tốn bộ nhớ Spark.
--   SELECT * FROM bigdata.price_window_stats WHERE window_size = '1h' AND platform = 'tgdd'
CREATE VIEW IF NOT EXISTS bigdata.price_window_stats AS
SELECT
    tupleElement(w, 1)                          AS window_size,
    platform,
    product_key,
    sku_id,
    any(master_id)                              AS master_id,
    count()                                     AS event_count,
    min(price_current)                          AS price_min,
    max(price_current)                          AS price_max,
    avg(price_current)                          AS price_avg,
    argMax(price_current, event_time)           AS price_last,
    sum(is_anomaly)                             AS anomaly_count,
    max(event_time)                             AS last_event_time
FROM bigdata.price_realtime FINAL
ARRAY JOIN [('1h', 3600), ('24h', 86400)] AS w
WHERE ingest_source != 'test'
  AND date >= toDate(now64(3, 'UTC') - INTERVAL 1 DAY)     -- chỉ đọc partition 2 ngày gần nhất
  AND event_time >= now64(3, 'UTC') - toIntervalSecond(tupleElement(w, 2))
GROUP BY window_size, platform, product_key, sku_id;
