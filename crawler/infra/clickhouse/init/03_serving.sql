-- View phục vụ (Lambda): batch view trước cutoff + real-time view từ cutoff
CREATE OR REPLACE VIEW bigdata.price_serving AS
SELECT
    date, platform, product_key, sku_id, master_id, name,
    price_min, price_max, price_avg, price_median, price_last,
    n_obs,
    'batch' AS source
FROM bigdata.price_batch_daily
WHERE date < toDate((SELECT max(cutoff) FROM bigdata.serving_cutoff WHERE view_name = 'price'))

UNION ALL

SELECT
    date, platform, product_key, sku_id,
    any(master_id) AS master_id,
    any(name_raw) AS name,
    min(price_current) AS price_min,
    max(price_current) AS price_max,
    avg(price_current) AS price_avg,
    median(price_current) AS price_median,
    argMax(price_current, event_time) AS price_last,
    toUInt32(count()) AS n_obs,
    'realtime' AS source
FROM bigdata.price_realtime
WHERE ingest_source != 'test'
  AND event_time >= (SELECT max(cutoff) FROM bigdata.serving_cutoff WHERE view_name = 'price')
GROUP BY date, platform, product_key, sku_id;
