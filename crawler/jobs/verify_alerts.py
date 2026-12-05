"""verify_alerts: đối soát cảnh báo của speed layer bằng dữ liệu batch, mỗi đêm (tuần 4).

Lambda: speed layer chấm nhanh trên dữ liệu chưa đủ (giá sàn khác trong Redis, Gold của hôm trước). Sau khi
batch dựng xong Silver và Gold, job này chấm lại mọi cảnh báo status='new' của các ngày Silver đã phủ, bằng
CÙNG công thức (common/anomaly_rules.py):

  - sự kiện lấy lại từ Silver theo event_id (không có trong Silver: false_positive, NOT_IN_SILVER),
  - M, MAD, Mo từ Gold price_baseline mới nhất,
  - giá sàn khác: giá cuối cùng của từng sàn cùng master_id (Gold product_master mới nhất) trong
    freshness_hours trước event_time, lấy từ Silver (đủ mọi sàn, kể cả sự kiện tới muộn).

Còn vi phạm ít nhất một luật -> confirmed, không -> false_positive. Ghi phiên bản mới của dòng (updated_at mới
hơn) vào ClickHouse price_alerts (ReplacingMergeTree, đọc FINAL), rồi lưu bản sao các ngày vừa đối soát sang
HDFS Delta /datalake/gold/price_alerts (lịch sử cảnh báo nằm cả trên kho phân tán, không chỉ trong ClickHouse).
Cảnh báo của sự kiện tiêm thử (ingest_source='test') bỏ qua.

Chạy sau price_baseline (spark/nightly_batch.sh, DAG nightly_batch):
    bash spark/submit.sh --name verify-alerts --ui-port 4044 --mem 1536m jobs/verify_alerts.py
"""

from __future__ import annotations

import argparse
import logging
from datetime import date, datetime, timedelta, timezone

from common import anomaly_rules as ar
from common.speed_io import ClickHouseHTTP, ch_datetime

log = logging.getLogger("verify_alerts")

ALERT_COLS = ["alert_id", "event_id", "date", "event_time", "alert_time", "platform", "product_key", "sku_id",
              "product_id", "master_id", "name_raw", "price_current", "price_original", "discount_pct",
              "baseline_median", "baseline_mad", "baseline_original", "market_median", "market_platforms",
              "anomaly_score", "anomaly_reason", "ingest_source", "latency_sec", "status", "verify_reason",
              "verified_at", "updated_at"]
NOT_IN_SILVER = "NOT_IN_SILVER"


def verify_one(alert: dict, silver_event: dict | None, baseline: ar.Baseline | None, market: list[int] | None,
               config: dict, now: datetime) -> dict:
    """Phiên bản mới của một dòng price_alerts sau khi chấm lại (hàm thuần, có test)."""
    out = dict(alert)
    if silver_event is None:
        status, reasons = "false_positive", NOT_IN_SILVER
    else:
        v = ar.evaluate(silver_event["price_current"], silver_event["price_original"],
                        silver_event["discount_pct"], baseline, market, config)
        status, reasons = ("confirmed" if v.is_anomaly else "false_positive"), v.reason_str
    out.update(status=status, verify_reason=reasons, verified_at=ch_datetime(now), updated_at=ch_datetime(now))
    return out


def load_pending(ch: ClickHouseHTTP, date_to: date) -> list[dict]:
    cols = ", ".join(ALERT_COLS)
    return ch.query_rows(
        f"SELECT {cols} FROM bigdata.price_alerts FINAL "
        f"WHERE status = 'new' AND ingest_source != 'test' AND date <= '{date_to.isoformat()}' ORDER BY alert_id")


def main(argv=None):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="Verify speed-layer alerts against batch Silver/Gold")
    p.add_argument("--silver-root", default="/datalake/silver")
    p.add_argument("--gold-root", default="/datalake/gold")
    p.add_argument("--rules-config", default="/app/config/anomaly_rules.json")
    p.add_argument("--clickhouse-url", default="http://clickhouse:8123")
    p.add_argument("--date-to", type=date.fromisoformat,
                   help="chỉ đối soát cảnh báo tới ngày này (mặc định: ngày mới nhất trong Silver)")
    args = p.parse_args(argv)
    config = ar.load_config(args.rules_config)
    fresh = timedelta(hours=config["rules"]["cheaper_than_market"]["freshness_hours"])

    spark = SparkSession.builder.appName("verify_alerts").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.format("delta").load(f"{args.silver_root}/price")
    date_to = args.date_to or silver.agg(F.max("date")).first()[0]
    ch = ClickHouseHTTP(args.clickhouse_url)
    pending = load_pending(ch, date_to)
    log.info("%d pending alerts up to %s", len(pending), date_to)
    if not pending:
        spark.stop()
        return

    # Sự kiện gốc trong Silver (chỉ quét partition các ngày có cảnh báo)
    days = sorted({a["date"] for a in pending})
    ids = spark.createDataFrame([(a["event_id"],) for a in pending], "event_id string")
    events = {r.event_id: r.asDict() for r in
              silver.where(F.col("date").isin(days)).join(ids, "event_id")
              .select("event_id", "price_current", "price_original", "discount_pct").collect()}

    # Baseline mới nhất
    keys = spark.createDataFrame([(a["product_key"], a["sku_id"]) for a in pending], "product_key string, sku_id string")
    baselines = {(r.product_key, r.sku_id): ar.Baseline(r.status, r.median_price, r.mad, r.median_price_original)
                 for r in spark.read.format("delta").load(f"{args.gold_root}/price_baseline")
                 .join(keys.distinct(), ["product_key", "sku_id"])
                 .select("product_key", "sku_id", "status", "median_price", "mad", "median_price_original").collect()}

    # Giá sàn khác: cảnh báo -> master_id hiện tại -> sản phẩm cùng cụm ở sàn khác -> giá cuối trong cửa sổ
    master = spark.read.format("delta").load(f"{args.gold_root}/product_master").select(
        "product_key", "platform", "master_id", "cluster_size")
    alerts_df = spark.createDataFrame(
        [(a["alert_id"], a["product_key"], a["platform"],
          datetime.strptime(a["event_time"][:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc))
         for a in pending], "alert_id string, product_key string, platform string, event_time timestamp")
    clustered = (alerts_df.join(master.where("cluster_size >= 2").select("product_key", "master_id"), "product_key"))
    peers = master.select("master_id", F.col("product_key").alias("peer_key"), F.col("platform").alias("peer_platform"))
    silver_days = sorted({d for x in days for d in (x, (date.fromisoformat(x) - timedelta(days=1)).isoformat())})
    peer_prices = (silver.where(F.col("date").isin(silver_days) & F.col("price_current").isNotNull())
                   .select(F.col("product_key").alias("peer_key"), "price_current",
                           F.col("event_time").alias("peer_time")))
    window_s = int(fresh.total_seconds())
    market_rows = (clustered.join(peers, "master_id").where(F.col("peer_platform") != F.col("platform"))
                   .join(peer_prices, "peer_key")
                   .where((F.col("peer_time") <= F.col("event_time"))
                          & (F.col("peer_time") >= F.col("event_time") - F.expr(f"INTERVAL {window_s} SECONDS")))
                   .groupBy("alert_id", "peer_platform")
                   .agg(F.max_by("price_current", "peer_time").alias("price"))
                   .collect())
    market: dict[str, list[int]] = {}
    for r in market_rows:
        market.setdefault(r.alert_id, []).append(int(r.price))
    clustered_ids = {r.alert_id for r in clustered.select("alert_id").collect()}

    now = datetime.now(timezone.utc)
    updated = [verify_one(a, events.get(a["event_id"]), baselines.get((a["product_key"], a["sku_id"])),
                          market.get(a["alert_id"], []) if a["alert_id"] in clustered_ids else None, config, now)
               for a in pending]
    ch.insert_rows("price_alerts", updated)
    n_conf = sum(u["status"] == "confirmed" for u in updated)
    n_missing = sum(u["verify_reason"] == NOT_IN_SILVER for u in updated)
    log.info("Verified %d alerts: confirmed %d, false_positive %d (not in Silver %d)",
             len(updated), n_conf, len(updated) - n_conf, n_missing)

    # Bản sao lên HDFS: thay trọn các ngày vừa đối soát bằng trạng thái mới nhất trong ClickHouse
    archive = ch.query_rows(
        f"SELECT {', '.join(ALERT_COLS)} FROM bigdata.price_alerts FINAL "
        f"WHERE date IN ({', '.join(repr(d) for d in days)}) ORDER BY alert_id")
    ts_cols = ("event_time", "alert_time", "verified_at", "updated_at")
    # JSON của ClickHouse ghi Float64 nguyên (20000000) thành số nguyên: ép về float cho cột double của Spark
    float_cols = ("discount_pct", "baseline_median", "baseline_mad", "baseline_original", "market_median",
                  "anomaly_score", "latency_sec")
    for a in archive:
        for c in float_cols:
            a[c] = None if a[c] is None else float(a[c])
        for c in ts_cols:
            a[c] = None if a[c] is None else (datetime.strptime(a[c][:23], "%Y-%m-%d %H:%M:%S.%f")
                                              .replace(tzinfo=timezone.utc))
        a["date"] = date.fromisoformat(a["date"])
    schema = ("alert_id string, event_id string, date date, event_time timestamp, alert_time timestamp, "
              "platform string, product_key string, sku_id string, product_id string, master_id string, "
              "name_raw string, price_current long, price_original long, discount_pct double, "
              "baseline_median double, baseline_mad double, baseline_original double, market_median double, "
              "market_platforms int, anomaly_score double, anomaly_reason string, ingest_source string, "
              "latency_sec double, status string, verify_reason string, verified_at timestamp, "
              "updated_at timestamp")
    df = spark.createDataFrame([tuple(a[c] for c in ALERT_COLS) for a in archive], schema)
    out = f"{args.gold_root}/price_alerts"
    (df.write.format("delta").mode("overwrite").partitionBy("date")
     .option("replaceWhere", f"date IN ({', '.join(repr(d) for d in days)})").save(out))
    log.info("Archived %d alerts of %d days -> %s", len(archive), len(days), out)
    spark.stop()


if __name__ == "__main__":
    main()
