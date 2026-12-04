"""price_stream: speed layer, chấm giá bất thường gần thời gian thực (tuần 4).

    Kafka raw.price (+ test.price) ─► bỏ trùng event_id (watermark 10 phút) ─► micro-batch 10 giây:
        normalize_price (common/normalize.py, CÙNG hàm với batch) ─► lỗi: dlq.invalid
        tra Gold product_master, price_baseline (nạp lại mỗi 10 phút) + Redis price:last:{master_id}
        chấm 3 luật (common/anomaly_rules.py, gold_schema.md mục 8)
        ─► ClickHouse price_realtime (mọi sự kiện có giá)
        ─► cảnh báo đã qua chống báo lặp: ClickHouse price_alerts + Kafka alerts.price
        ─► Redis price:last (chỉ ghi khi mới hơn), alert:last (trạng thái chống báo lặp)

Chạy ở Spark local mode trong container driver riêng: mọi xử lý nằm ở driver (micro-batch nhỏ, cần gọi
ClickHouse/Redis), nên không giữ executor của worker; kafka_to_bronze và lịch chạy đêm vẫn đủ tài nguyên.
Checkpoint vẫn ở HDFS. Cách chạy, cổng, RAM: README-4.md.

    bash spark/submit.sh --name price-stream --detach --ui-port 4043 --mem 1536m \
        --conf spark.master=local[2] --conf spark.driver.memory=1g jobs/price_stream.py

Sự kiện cũ hơn watermark (replay_producer gửi lại event của ngày trước) bị bỏ ở bước bỏ trùng: speed layer
chỉ lo dữ liệu mới, phần cũ đã có batch layer (Silver dựng lại từ Bronze).
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from common import anomaly_rules as ar
from common.normalize import BAD_JSON, normalize_price
from common.speed_io import HSET_IF_NEWER_LUA, ClickHouseHTTP, RedisClient, RedisError, ch_datetime

log = logging.getLogger("price_stream")

TEST_TOPIC = "test.price"
TEST_SOURCE = "test"


# ---------------------------------------------------------------------------------------------------------
# Phần thuần (không Spark/Kafka/ClickHouse/Redis): test trong tests/test_speed_layer.py
# ---------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Message:
    """Một message Kafka sau bước bỏ trùng."""
    raw: str | None
    topic: str
    partition: int
    offset: int
    kafka_time: datetime
    ingest_source: str


@dataclass(frozen=True)
class MasterInfo:
    master_id: str
    cluster_size: int


@dataclass
class GoldRef:
    master: dict[str, MasterInfo] = field(default_factory=dict)            # product_key -> cụm
    baseline: dict[tuple[str, str], ar.Baseline] = field(default_factory=dict)   # (product_key, sku_id)


@dataclass
class Scored:
    row: dict                      # dòng silver_price từ normalize_price
    msg: Message
    sku_id: str
    master: MasterInfo | None
    baseline: ar.Baseline | None
    verdict: ar.Verdict


def utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def normalize_messages(messages: list[Message]) -> tuple[list[tuple[dict, Message]], list[dict], int]:
    """-> (dòng hợp lệ có giá, bản ghi dlq.invalid, số dòng hợp lệ nhưng không có giá).

    Dòng MISSING_PRICE/ZERO_PRICE hợp lệ nhưng giá null: không chấm, không ghi price_realtime (batch view
    price_batch_daily cũng bỏ giá null), chỉ đếm."""
    valid, dlq, no_price = [], [], 0
    for m in messages:
        try:
            event = json.loads(m.raw) if m.raw is not None else None
            if not isinstance(event, dict):
                raise ValueError("not a JSON object")
        except (TypeError, ValueError):
            event, row, errors = {}, None, [BAD_JSON]
        else:
            row, errors = normalize_price(event)
        if errors:
            event_id = event.get("event_id")
            dlq.append({
                "event_id": event_id if isinstance(event_id, str) else None,
                "platform": event.get("platform") if isinstance(event.get("platform"), str) else None,
                "dq_errors": errors, "raw": m.raw, "topic": m.topic, "kafka_partition": m.partition,
                "kafka_offset": m.offset, "kafka_time": ar.iso_utc(m.kafka_time),
                "ingest_source": m.ingest_source, "detected_by": "price_stream",
            })
        elif row["price_current"] is None:
            no_price += 1
        else:
            valid.append((row, m))
    return valid, dlq, no_price


def score_events(valid: list[tuple[dict, Message]], gold: GoldRef, price_maps: dict[str, dict[str, str]],
                 config: dict) -> tuple[list[Scored], dict[tuple[str, str], tuple[int, str]]]:
    """Chấm các sự kiện theo thứ tự event_time.

    price_maps: {master_id: {sàn: "giá|ISO"}} đọc từ Redis, được cập nhật tại chỗ khi gặp giá mới hơn để
    sự kiện sau trong cùng micro-batch thấy giá của sự kiện trước. Sự kiện test không cập nhật.
    Trả (danh sách đã chấm, {(master_id, sàn): (giá, ISO)} cần ghi Redis).
    """
    fresh_h = config["rules"]["cheaper_than_market"]["freshness_hours"]
    scored, updates = [], {}
    for row, m in sorted(valid, key=lambda rm: rm[0]["event_time"]):
        pk, platform, ev_time = row["product_key"], row["platform"], utc(row["event_time"])
        sku = row["sku_id"] or ""
        master = gold.master.get(pk)
        baseline = gold.baseline.get((pk, sku))
        market = None
        pmap = None
        if master is not None and master.cluster_size >= 2:
            pmap = price_maps.setdefault(master.master_id, {})
            market = ar.fresh_market_prices(pmap, platform, ev_time, fresh_h)
        verdict = ar.evaluate(row["price_current"], row["price_original"], row["discount_pct"], baseline,
                              market, config)
        scored.append(Scored(row, m, sku, master, baseline, verdict))

        if pmap is not None and m.ingest_source != TEST_SOURCE:
            cur = ar.parse_last_price(pmap.get(platform))
            if cur is None or cur[1] < ev_time:
                pmap[platform] = ar.format_last_price(row["price_current"], ev_time)
                updates[(master.master_id, platform)] = (row["price_current"], ar.iso_utc(ev_time))
    return scored, updates


def select_alerts(scored: list[Scored], states: dict[str, str | None], config: dict
                  ) -> tuple[list[Scored], dict[str, str]]:
    """Chọn sự kiện bất thường được phát cảnh báo (chống báo lặp, ar.should_alert).

    states: {alert:last:...: JSON lần báo trước} đọc từ Redis, cập nhật tại chỗ trong micro-batch.
    Sự kiện test luôn được báo và không ghi trạng thái (không làm câm cảnh báo của dữ liệu thật).
    Trả (sự kiện được báo, {khoá: trạng thái mới} cần ghi Redis)."""
    chosen, new_states = [], {}
    for s in scored:
        if not s.verdict.is_anomaly:
            continue
        if s.msg.ingest_source == TEST_SOURCE:
            chosen.append(s)
            continue
        key = ar.alert_state_key(s.row["product_key"], s.sku_id)
        ev_time = utc(s.row["event_time"])
        if ar.should_alert(states.get(key), s.row["event_id"], s.verdict.reasons, s.row["price_current"],
                           ev_time, config):
            chosen.append(s)
            state = ar.format_alert_state(s.row["event_id"], s.verdict.reasons, s.row["price_current"], ev_time)
            states[key] = new_states[key] = state
    return chosen, new_states


def latency_sec(s: Scored, processed: datetime) -> float:
    """Trễ đầu-cuối: từ lúc crawler thấy giá (event_time) tới lúc chấm xong. Sự kiện replay có event_time cũ
    nên đo từ lúc vào Kafka."""
    ref = utc(s.msg.kafka_time) if s.msg.ingest_source == "replay" else utc(s.row["event_time"])
    return max(0.0, round((processed - ref).total_seconds(), 3))


def realtime_row(s: Scored, processed: datetime) -> dict:
    r, v = s.row, s.verdict
    return {
        "event_id": r["event_id"], "date": r["date"].isoformat(), "event_time": ch_datetime(r["event_time"]),
        "platform": r["platform"], "product_key": r["product_key"], "sku_id": s.sku_id,
        "product_id": r["product_id"], "master_id": s.master.master_id if s.master else None,
        "name_raw": r["name_raw"] or "", "price_current": r["price_current"],
        "price_original": r["price_original"], "discount_pct": r["discount_pct"],
        "in_stock": None if r["in_stock"] is None else int(bool(r["in_stock"])),
        "is_anomaly": int(v.is_anomaly), "anomaly_score": v.score, "anomaly_reason": v.reason_str,
        "ingest_source": s.msg.ingest_source, "kafka_time": ch_datetime(s.msg.kafka_time),
        "processed_time": ch_datetime(processed), "latency_sec": latency_sec(s, processed),
    }


def alert_id(event_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"alert:{event_id}"))


def alert_row(s: Scored, processed: datetime) -> dict:
    r, v, b = s.row, s.verdict, s.baseline
    return {
        "alert_id": alert_id(r["event_id"]), "event_id": r["event_id"], "date": r["date"].isoformat(),
        "event_time": ch_datetime(r["event_time"]), "alert_time": ch_datetime(processed),
        "platform": r["platform"], "product_key": r["product_key"], "sku_id": s.sku_id,
        "product_id": r["product_id"], "master_id": s.master.master_id if s.master else None,
        "name_raw": r["name_raw"] or "", "price_current": r["price_current"],
        "price_original": r["price_original"], "discount_pct": r["discount_pct"],
        "baseline_median": b.median_price if b else None, "baseline_mad": b.mad if b else None,
        "baseline_original": b.median_price_original if b else None,
        "market_median": v.market_median, "market_platforms": v.market_platforms,
        "anomaly_score": v.score, "anomaly_reason": v.reason_str, "ingest_source": s.msg.ingest_source,
        "latency_sec": latency_sec(s, processed), "status": "new", "verify_reason": "", "verified_at": None,
        "updated_at": ch_datetime(processed),
    }


# ---------------------------------------------------------------------------------------------------------
# Phần I/O
# ---------------------------------------------------------------------------------------------------------

class GoldCache:
    """Gold product_master + price_baseline trên driver, nạp lại sau refresh_sec. Gold ghi đè nguyên tử mỗi
    sáng (Delta), nên luôn đọc được một bản đầy đủ. Nạp lỗi (Gold chưa dựng, HDFS tạm lỗi) thì giữ bản cũ;
    chưa có bản nào thì chạy với Gold rỗng: chỉ ghi price_realtime, không chấm luật."""

    def __init__(self, spark, gold_root: str, refresh_sec: float):
        self.spark, self.gold_root, self.refresh_sec = spark, gold_root, refresh_sec
        self.ref = GoldRef()
        self.loaded_at = None

    def get(self) -> GoldRef:
        if self.loaded_at is not None and time.monotonic() - self.loaded_at < self.refresh_sec:
            return self.ref
        try:
            read = self.spark.read.format("delta").load
            master = {r.product_key: MasterInfo(r.master_id, int(r.cluster_size))
                      for r in read(f"{self.gold_root}/product_master")
                      .select("product_key", "master_id", "cluster_size").collect()}
            baseline = {(r.product_key, r.sku_id): ar.Baseline(r.status, r.median_price, r.mad,
                                                               r.median_price_original)
                        for r in read(f"{self.gold_root}/price_baseline")
                        .select("product_key", "sku_id", "status", "median_price", "mad",
                                "median_price_original").collect()}
            self.ref = GoldRef(master, baseline)
            log.info("Gold loaded: %d products, %d baselines", len(master), len(baseline))
        except Exception as exc:     # noqa: BLE001  Gold chưa có hoặc HDFS lỗi: chạy tiếp với bản cũ
            log.warning("Could not load Gold from %s (%s); keeping %d products, %d baselines",
                        self.gold_root, exc, len(self.ref.master), len(self.ref.baseline))
        self.loaded_at = time.monotonic()
        return self.ref


def _redis_try(what: str, fn, default):
    try:
        return fn()
    except (OSError, RedisError) as exc:
        log.warning("Redis %s failed: %s", what, exc)
        return default


def write_kafka(spark, bootstrap: str, topic: str, records: list[tuple[str | None, str]]) -> None:
    if records:
        (spark.createDataFrame(records, "key string, value string").write.format("kafka")
         .option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save())


def process_batch(batch_df, batch_id: int, spark, args, gold_cache: GoldCache, config: dict) -> None:
    from pyspark.sql import functions as F

    # Timestamp đi qua số micro giây: collect() trả datetime naive theo giờ máy của tiến trình Python
    rows = batch_df.select("raw", "topic", "partition", "offset", F.unix_micros("kafka_time").alias("kt"),
                           "ingest_source").collect()
    messages = [Message(r.raw, r.topic, r.partition, r.offset,
                        datetime.fromtimestamp(r.kt / 1_000_000, tz=timezone.utc), r.ingest_source)
                for r in rows]
    if not messages:
        return
    valid, dlq, no_price = normalize_messages(messages)
    gold = gold_cache.get()
    redis = RedisClient(args.redis_host, args.redis_port)

    # 1. Chấm (đọc trước giá sàn khác của mọi cụm có trong micro-batch)
    master_ids = sorted({gold.master[r["product_key"]].master_id for r, _ in valid
                         if r["product_key"] in gold.master and gold.master[r["product_key"]].cluster_size >= 2})
    keys = [f"price:last:{mid}" for mid in master_ids]
    raw_maps = _redis_try("read price:last", lambda: redis.hgetall_many(keys), {})
    price_maps = {mid: raw_maps.get(f"price:last:{mid}", {}) for mid in master_ids}
    scored, price_updates = score_events(valid, gold, price_maps, config)

    # 2. Chống báo lặp
    alert_keys = sorted({ar.alert_state_key(s.row["product_key"], s.sku_id) for s in scored
                         if s.verdict.is_anomaly and s.msg.ingest_source != TEST_SOURCE})
    states = _redis_try("read alert:last", lambda: redis.get_many(alert_keys), {})
    alerts, new_states = select_alerts(scored, states, config)

    # 3. Ghi. ClickHouse/Kafka lỗi thì để micro-batch lỗi: Spark dừng, container tự chạy lại từ checkpoint
    #    (ReplacingMergeTree + alert_id cố định nên ghi lại không ra dòng trùng khi đọc FINAL).
    processed = datetime.now(timezone.utc)
    ch = ClickHouseHTTP(args.clickhouse_url)
    ch.insert_rows("price_realtime", [realtime_row(s, processed) for s in scored])
    alert_rows = [alert_row(s, processed) for s in alerts]
    ch.insert_rows("price_alerts", alert_rows)
    write_kafka(spark, args.bootstrap, args.alerts_topic,
                [(a["product_key"], json.dumps(a, ensure_ascii=False)) for a in alert_rows])
    write_kafka(spark, args.bootstrap, args.dlq_topic, [(None, json.dumps(d, ensure_ascii=False)) for d in dlq])

    ttl = int(config["alert_cooldown"]["hours"] * 3600)
    cmds = [("EVAL", HSET_IF_NEWER_LUA, 1, f"price:last:{mid}", platform, price, iso)
            for (mid, platform), (price, iso) in price_updates.items()]
    cmds += [("SET", k, v, "EX", ttl) for k, v in new_states.items()]
    results = _redis_try("write", lambda: redis.pipeline(cmds), [])
    errors = [r for r in results if isinstance(r, RedisError)]
    if errors:
        log.warning("Batch %d: %d Redis commands failed, first: %s", batch_id, len(errors), errors[0])

    lat = sorted(latency_sec(s, processed) for s in scored if s.msg.ingest_source == "live")
    log.info("Batch %d: %d messages, %d scored, %d no price, %d invalid -> dlq, %d anomalous, %d alerts, "
             "%d price:last updates, live latency p50 %s s max %s s",
             batch_id, len(messages), len(scored), no_price, len(dlq),
             sum(s.verdict.is_anomaly for s in scored), len(alerts), len(price_updates),
             lat[len(lat) // 2] if lat else "-", lat[-1] if lat else "-")


def prepare_stream(kafka_df, config: dict):
    """Cột cần dùng từ message Kafka, bỏ trùng event_id trong khoảng watermark."""
    from pyspark.sql import functions as F

    value = F.col("value").cast("string")
    header_source = F.expr("cast(filter(headers, h -> h.key = 'ingest_source')[0].value as string)")
    return (kafka_df.select(
                value.alias("raw"), "topic", "partition", "offset", F.col("timestamp").alias("kafka_time"),
                F.coalesce(F.get_json_object(value, "$.event_id"),
                           F.concat_ws(":", F.lit("raw"), "topic", "partition", "offset")).alias("event_id"),
                F.coalesce(F.to_timestamp(F.get_json_object(value, "$.event_time")),
                           F.col("timestamp")).alias("event_time"),
                F.when(F.col("topic") == TEST_TOPIC, F.lit(TEST_SOURCE))
                 .otherwise(F.coalesce(header_source, F.lit("live"))).alias("ingest_source"))
            .withWatermark("event_time", f"{config['watermark_minutes']} minutes")
            # Bỏ trùng event_id trong khoảng watermark; state tự dọn (dropDuplicates không có cột thời gian
            # trong khoá sẽ giữ state mãi mãi)
            .dropDuplicatesWithinWatermark(["event_id"]))


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Speed layer: realtime price anomaly detection")
    p.add_argument("--bootstrap", default="kafka:29092")
    p.add_argument("--topics", default=f"raw.price,{TEST_TOPIC}", help="các topic đọc, cách nhau dấu phẩy")
    p.add_argument("--alerts-topic", default="alerts.price")
    p.add_argument("--dlq-topic", default="dlq.invalid")
    p.add_argument("--gold-root", default="/datalake/gold")
    p.add_argument("--checkpoint-dir", default="/checkpoints/price_stream")
    p.add_argument("--rules-config", default="/app/config/anomaly_rules.json")
    p.add_argument("--clickhouse-url", default="http://clickhouse:8123")
    p.add_argument("--redis-host", default="redis")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument("--max-offsets", type=int, default=5000, help="tối đa message mỗi micro-batch")
    p.add_argument("--starting-offsets", default="latest",
                   help="chỉ dùng khi chưa có checkpoint; latest: không chấm lại 3 ngày tồn trong raw.price")
    return p.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    config = ar.load_config(args.rules_config)
    spark = SparkSession.builder.appName("price_stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    gold_cache = GoldCache(spark, args.gold_root, config["gold_refresh_minutes"] * 60)
    gold_cache.get()

    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.bootstrap)
             .option("subscribe", args.topics)
             .option("startingOffsets", args.starting_offsets)
             .option("maxOffsetsPerTrigger", args.max_offsets)
             .option("includeHeaders", "true")
             # Dừng lâu hơn retention của raw.price (3 ngày) thì offset cũ đã bị xoá: chạy tiếp từ offset còn
             # lại thay vì dừng hẳn (phần mất đã có batch layer)
             .option("failOnDataLoss", "false")
             .load())
    stream = prepare_stream(kafka, config)

    query = (stream.writeStream.queryName("price_stream")
             .foreachBatch(lambda df, bid: process_batch(df, bid, spark, args, gold_cache, config))
             .option("checkpointLocation", args.checkpoint_dir)
             .trigger(processingTime=args.trigger)
             .start())
    log.info("price_stream started: topics %s, checkpoint %s", args.topics, args.checkpoint_dir)
    query.awaitTermination()


if __name__ == "__main__":
    main()
