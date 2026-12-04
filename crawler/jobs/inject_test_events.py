"""Tiêm sự kiện giá giả để kiểm tra speed layer (việc 8 tuần 4), rồi đối chiếu kết quả và đo trễ.

Gửi vào topic RIÊNG test.price (không phải raw.price), header ingest_source=test:
  - kafka_to_bronze không đọc test.price -> không lọt vào Bronze, Silver, gói gửi nhóm;
  - price_stream đọc cả hai topic, ghi kết quả với ingest_source='test' (price_window_stats, verify_alerts,
    price_serving bỏ qua); không ghi Redis price:last, không ghi trạng thái chống báo lặp.
Không ghi gì vào Redis (giá sàn khác cho luật 2 lấy từ dữ liệu thật đang có).

Bốn nhóm, sản phẩm thật lấy từ ClickHouse price_batch_daily (ngày batch mới nhất), theo gold_schema.md mục 8:
  hist   10 SKU điện thoại có >= 7 ngày giá: giá giảm 70%              -> HISTORY_DEVIATION_DOWN
  fake   10 SKU có giá gốc: giá bán giữ nguyên, giá gốc nâng lên        -> FAKE_DISCOUNT
  cheap  10 SKU đã ghép, có giá sàn khác trong 24 giờ (Redis):
         giá = 60% trung vị giá sàn khác                                 -> CHEAPER_THAN_MARKET (thường kèm luật 1)
  bad     6 SKU điện thoại: giá x 1000 (> 2 tỉ)                          -> normalize: PRICE_OUT_OF_RANGE, dlq.invalid

Chạy trong WSL (thư mục crawler/, .venv), cần Kafka, ClickHouse, Redis, price_stream đang chạy:
    python -m jobs.inject_test_events                 # tiêm, chờ tối đa 90 giây, in bảng đối chiếu
    python -m jobs.inject_test_events --summary-only  # chỉ in số đo trễ và cảnh báo 24 giờ qua
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import statistics
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from common import anomaly_rules as ar
from common.speed_io import ClickHouseHTTP, RedisClient

log = logging.getLogger("inject_test_events")

TOPIC = "test.price"
GROUPS = {   # nhóm -> (số sự kiện, kết quả mong đợi)
    "hist": (10, ar.HISTORY_DOWN),
    "fake": (10, ar.FAKE_DISCOUNT),
    "cheap": (10, ar.CHEAPER),
    "bad": (6, "DLQ"),
}


def env_from_infra(name: str, default: str) -> str:
    """Biến môi trường, không có thì đọc infra/.env (cùng chỗ docker compose và submit.sh lấy)."""
    if os.environ.get(name):
        return os.environ[name]
    env = Path(__file__).resolve().parent.parent / "infra" / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if line.startswith(f"{name}="):
                return line.split("=", 1)[1].strip()
    return default


def make_event(item: dict, group: str, run_id: str, idx: int, price: int, original: int | None,
               event_time: datetime) -> dict:
    platform, product_id = item["product_key"].split(":", 1)
    return {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"inject:{run_id}:{group}:{idx}")),
        "event_type": "price", "schema_version": 1, "crawler_version": "inject-test",
        "platform": platform, "product_id": product_id, "sku_id": item["sku_id"] or None,
        "url": None, "name_raw": f"[TEST {group}] {item['name']}", "source": "inject_test",
        "price_current": price, "price_current_raw": str(price), "price_original": original,
        "currency": "VND", "in_stock": True, "event_time": ar.iso_utc(event_time),
    }


def pick_products(ch: ClickHouseHTTP, redis: RedisClient, now: datetime) -> dict[str, list[dict]]:
    last = ch.query_rows("SELECT max(date) AS d FROM bigdata.price_batch_daily")[0]["d"]
    # SKU điện thoại >= 5 triệu, có giá >= 7 ngày trong 30 ngày (để price_baseline có status = ok)
    rows = ch.query_rows(f"""
        SELECT platform, product_key, sku_id, argMax(name, date) AS name, argMax(master_id, date) AS master_id,
               median(price_median) AS price,                -- ~ median_price của price_baseline (30 ngày)
               median(price_original_median) AS original     -- ~ median_price_original
        FROM bigdata.price_batch_daily
        WHERE category = 'phone' AND date > toDate('{last}') - 30
        GROUP BY platform, product_key, sku_id
        HAVING uniqExact(date) >= 7 AND max(date) = toDate('{last}') AND price >= 5000000
        ORDER BY cityHash64(product_key, sku_id)
        LIMIT 400""")
    if len(rows) < 30:
        raise SystemExit(f"Only {len(rows)} phone SKUs with >= 7 days in price_batch_daily; need 30")

    with_original = [r for r in rows if r["original"] and r["original"] > r["price"] * 1.05]
    # Luật 2: sản phẩm đã ghép có giá sàn khác còn tươi trong Redis
    clustered = [r for r in rows if r["master_id"]]
    maps = redis.hgetall_many([f"price:last:{r['master_id']}" for r in clustered]) if clustered else {}
    cheap = []
    for r in clustered:
        market = ar.fresh_market_prices(maps.get(f"price:last:{r['master_id']}", {}), r["platform"], now, 24)
        if market:
            cheap.append({**r, "market": int(statistics.median(market))})

    used: set[tuple[str, str]] = set()

    def take(pool: list[dict], n: int) -> list[dict]:
        out = [r for r in pool if (r["product_key"], r["sku_id"]) not in used][:n]
        used.update((r["product_key"], r["sku_id"]) for r in out)
        return out

    picked = {"cheap": take(cheap, 10), "fake": take(with_original, 10)}
    picked["hist"] = take(rows, 10)
    picked["bad"] = take(rows, 6)
    for g, items in picked.items():
        if len(items) < GROUPS[g][0]:
            log.warning("Group %s: only %d products available (want %d)", g, len(items), GROUPS[g][0])
    return picked


def build_events(picked: dict[str, list[dict]], run_id: str, now: datetime) -> list[tuple[str, dict]]:
    events = []
    for group, items in picked.items():
        for i, it in enumerate(items):
            p = int(it["price"])
            if group == "hist":
                ev = make_event(it, group, run_id, i, int(p * 0.30), None, now)
            elif group == "fake":
                # giá bán = trung vị 30 ngày (không giảm thật), giá gốc nâng lên 1,5 lần giá gốc thường:
                # % giảm ghi trên trang >= 33%
                ev = make_event(it, group, run_id, i, p, int(max(p * 1.5, it["original"] * 1.5)), now)
            elif group == "cheap":
                ev = make_event(it, group, run_id, i, int(it["market"] * 0.60), None, now)
            else:
                ev = make_event(it, group, run_id, i, p * 1000, None, now)
            events.append((group, ev))
    return events


def produce(bootstrap: str, events: list[tuple[str, dict]]) -> None:
    from confluent_kafka import Producer

    from common.sink import PRODUCER_CONFIG

    producer = Producer({**PRODUCER_CONFIG, "bootstrap.servers": bootstrap, "client.id": "inject-test"})
    for _, ev in events:
        producer.produce(TOPIC, key=f"{ev['platform']}:{ev['product_id']}".encode(),
                         value=json.dumps(ev, ensure_ascii=False).encode(),
                         headers=[("event_type", b"price"), ("ingest_source", b"test")])
    left = producer.flush(30)
    if left:
        raise SystemExit(f"{left} test events not confirmed by Kafka")


def check(ch: ClickHouseHTTP, events: list[tuple[str, dict]], wait_s: int) -> bool:
    ids = [ev["event_id"] for _, ev in events]
    id_list = ", ".join(f"'{i}'" for i in ids)
    deadline = time.monotonic() + wait_s
    while True:
        seen = {r["event_id"]: r for r in ch.query_rows(
            f"SELECT event_id, anomaly_reason, latency_sec FROM bigdata.price_realtime FINAL "
            f"WHERE event_id IN ({id_list})")}
        alerted = {r["event_id"] for r in ch.query_rows(
            f"SELECT event_id FROM bigdata.price_alerts FINAL WHERE event_id IN ({id_list})")}
        expected_seen = sum(g != "bad" for g, _ in events)
        if len(seen) >= expected_seen or time.monotonic() > deadline:
            break
        time.sleep(5)

    ok_all = True
    print(f"\n{'nhóm':<6} {'mong đợi':<24} {'đạt':>5}  ghi chú")
    for group, (_, expect) in GROUPS.items():
        evs = [ev for g, ev in events if g == group]
        if not evs:
            continue
        if expect == "DLQ":
            hits = sum(ev["event_id"] not in seen for ev in evs)
            note = "không vào price_realtime (normalize loại, gửi dlq.invalid)"
        else:
            hits = sum(ev["event_id"] in alerted and expect in seen.get(ev["event_id"], {}).get("anomaly_reason", "")
                       for ev in evs)
            reasons = sorted({seen[e["event_id"]]["anomaly_reason"] for e in evs if e["event_id"] in seen})
            note = f"anomaly_reason: {reasons}"
        ok_all &= hits == len(evs)
        print(f"{group:<6} {expect:<24} {hits:>2}/{len(evs):<2}  {note}")
    lat = sorted(r["latency_sec"] for r in seen.values())
    if lat:
        print(f"\nTrễ sự kiện tiêm (event_time -> chấm xong): p50 {lat[len(lat) // 2]:.1f} s, max {lat[-1]:.1f} s")
    return ok_all


def summary(ch: ClickHouseHTTP) -> None:
    print("\nTrễ 24 giờ qua theo nguồn (price_realtime):")
    for r in ch.query_rows("""
            SELECT ingest_source, count() AS n, round(quantile(0.5)(latency_sec), 2) AS p50,
                   round(quantile(0.95)(latency_sec), 2) AS p95, round(max(latency_sec), 2) AS max
            FROM bigdata.price_realtime FINAL WHERE event_time >= now() - INTERVAL 1 DAY
            GROUP BY ingest_source ORDER BY ingest_source"""):
        print(f"  {r['ingest_source']:<7} {r['n']:>8} sự kiện  p50 {r['p50']} s  p95 {r['p95']} s  max {r['max']} s")
    print("Cảnh báo 24 giờ qua theo luật và trạng thái (price_alerts):")
    for r in ch.query_rows("""
            SELECT ingest_source, reason, status, count() AS n FROM bigdata.price_alerts FINAL
            ARRAY JOIN splitByChar(',', anomaly_reason) AS reason
            WHERE alert_time >= now() - INTERVAL 1 DAY
            GROUP BY ingest_source, reason, status ORDER BY ingest_source, reason, status"""):
        print(f"  {r['ingest_source']:<7} {r['reason']:<24} {r['status']:<15} {r['n']}")


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="Inject test price events into test.price and check speed layer")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--clickhouse-url", default="http://localhost:8123")
    p.add_argument("--redis-host", default="localhost")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--wait", type=int, default=90, help="giây chờ price_stream xử lý")
    p.add_argument("--summary-only", action="store_true")
    args = p.parse_args(argv)
    ch = ClickHouseHTTP(args.clickhouse_url, user=env_from_infra("CLICKHOUSE_USER", "bigdata"),
                        password=env_from_infra("CLICKHOUSE_PASSWORD", ""))
    if args.summary_only:
        summary(ch)
        return

    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%SZ")
    picked = pick_products(ch, RedisClient(args.redis_host, args.redis_port), now)
    events = build_events(picked, run_id, now)
    produce(args.bootstrap, events)
    log.info("Run %s: sent %d test events to %s, waiting up to %d s", run_id, len(events), TOPIC, args.wait)
    ok = check(ch, events, args.wait)
    summary(ch)
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
