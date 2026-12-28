"""Kiểm thử tải speed layer (tuần 5, việc 3): bơm sự kiện giá giả với tốc độ tăng dần, đo thông lượng và độ trễ.

Đi cùng đường an toàn với inject_test_events: topic RIÊNG test.price, price_stream gắn ingest_source='test':
  - kafka_to_bronze không đọc test.price -> không vào Bronze, Silver, gói gửi nhóm;
  - không ghi Redis price:last, không ghi trạng thái chống báo lặp; price_serving và dashboard bỏ qua.
Sự kiện: SKU thật của ngày batch mới nhất, giá = trung vị ngày đó -> gần như không sinh cảnh báo.
event_id = uuid5("loadtest:<run>:<seq>"), event_time = lúc gửi, name_raw bắt đầu bằng "[LOADTEST <run> s<bậc>]"
để đếm và xoá đúng lượt chạy.

Mỗi bậc gửi đều --step-seconds giây ở một tốc độ. Mỗi 10 giây in: đã gửi, đã chấm, còn tồn, trễ p95 của sự kiện
chấm trong 30 giây gần nhất, RAM container. Dừng tăng bậc khi trễ (p95 hoặc tồn / tốc độ) vượt --max-lag, hoặc RAM
một container vượt --max-mem-pct. Hết bậc: chờ chấm hết (tối đa --drain-seconds), in bảng kết quả, lưu
logs/load_test_<run>.json. Sự kiện test nằm lại trong price_realtime: xoá bằng --cleanup <run> sau khi lấy số.

Chạy (WSL, thư mục crawler/, .venv; cần Kafka, ClickHouse, price-stream đang chạy):
    python -m jobs.load_test --dry-run                        # chỉ chọn SKU, dựng sự kiện, không gửi
    python -m jobs.load_test --rates 50 --step-seconds 30     # chạy thử nhỏ
    python -m jobs.load_test                                  # 50,100,200,400,800,1600 event/giây, 2 phút/bậc
    python -m jobs.load_test --cleanup 20261228T160000Z       # xoá sự kiện của lượt chạy khỏi ClickHouse
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import random
import subprocess
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from common import anomaly_rules as ar
from common.speed_io import ClickHouseHTTP, ch_datetime
from jobs.inject_test_events import TOPIC, env_from_infra

log = logging.getLogger("load_test")

CONTAINERS = ("price-stream", "clickhouse", "kafka")
DEFAULT_RATES = "50,100,200,400,800,1600"
TICK_SECONDS = 10.0
THROUGHPUT_SHIFT_S = 15.0      # ~ một micro-batch 10 giây + thời gian chấm: khung đo thông lượng lùi bấy nhiêu
LOGS_DIR = Path(__file__).resolve().parent.parent / "logs"


# --- phần thuần (test trong tests/test_load_test.py) ---------------------------------------------------------

def parse_rates(text: str) -> list[int]:
    rates = [int(x) for x in text.split(",") if x.strip()]
    if not rates or any(r <= 0 for r in rates):
        raise ValueError(f"rates must be positive integers: {text!r}")
    return rates


def run_prefix(run_id: str) -> str:
    return f"[LOADTEST {run_id} "


def make_event(sku: dict, run_id: str, step: int, seq: int, event_time: datetime) -> dict:
    """Cùng định dạng với inject_test_events.make_event (crawler PriceEvent), giá = trung vị ngày batch."""
    platform, product_id = sku["product_key"].split(":", 1)
    price = int(sku["price"])
    return {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"loadtest:{run_id}:{seq}")),
        "event_type": "price", "schema_version": 1, "crawler_version": "load-test",
        "platform": platform, "product_id": product_id, "sku_id": sku["sku_id"] or None,
        "url": None, "name_raw": f"{run_prefix(run_id)}s{step}] {sku['name']}", "source": "load_test",
        "price_current": price, "price_current_raw": str(price), "price_original": None,
        "currency": "VND", "in_stock": True, "event_time": ar.iso_utc(event_time),
    }


def due(rate: float, elapsed: float) -> int:
    """Số sự kiện phải gửi xong sau `elapsed` giây ở tốc độ `rate` (gửi đều, không dồn cục)."""
    return int(math.floor(rate * max(elapsed, 0.0)))


def run_filter(run_id: str, run_date: str) -> str:
    """Điều kiện WHERE chọn đúng sự kiện của lượt chạy (lọc partition date trước cho nhanh)."""
    return (f"date >= toDate('{run_date}') AND ingest_source = 'test' "
            f"AND startsWith(name_raw, '{run_prefix(run_id)}')")


@dataclass
class Sample:
    t: float                       # time.monotonic()
    wall: str                      # giờ UTC
    sent: int
    processed: int
    p95_recent: float | None       # trễ p95 của sự kiện test chấm trong 30 giây gần nhất
    mem_pct: dict[str, float] = field(default_factory=dict)
    cpu_pct: dict[str, float] = field(default_factory=dict)


@dataclass
class StepResult:
    step: int
    target_rate: int
    seconds: float = 0.0
    sent: int = 0
    send_rate: float = 0.0
    processed_during: int = 0      # sự kiện test chấm xong trong khung bậc lùi THROUGHPUT_SHIFT_S (kể cả tồn bậc trước)
    throughput: float = 0.0
    p50: float | None = None
    p95: float | None = None
    max: float | None = None
    live_p95: float | None = None  # trễ p95 của dữ liệu thật chấm trong cùng khoảng thời gian
    peak_mem_pct: dict[str, float] = field(default_factory=dict)
    peak_cpu_pct: dict[str, float] = field(default_factory=dict)
    start_utc: str = ""
    end_utc: str = ""
    stopped: str = ""


def lag_seconds(sent: int, processed: int, rate: float, p95_recent: float | None) -> float:
    """Ước lượng độ trễ hiện tại: max(p95 vừa đo, tồn / tốc độ gửi)."""
    backlog = max(sent - processed, 0)
    est = backlog / rate if rate > 0 else 0.0
    return max(est, p95_recent or 0.0)


def markdown_table(results: list[StepResult]) -> str:
    def f(x, nd=1):
        return "-" if x is None else f"{x:.{nd}f}"
    lines = ["| Bậc | Mục tiêu (ev/s) | Gửi thực tế (ev/s) | Chấm được (ev/s) | Trễ p50 (s) | p95 (s) | max (s) "
             "| Trễ dữ liệu thật p95 (s) | RAM đỉnh price-stream / ClickHouse / Kafka (%) | Ghi chú |",
             "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |"]
    for r in results:
        mem = " / ".join(f(r.peak_mem_pct.get(c), 0) for c in CONTAINERS)
        lines.append(f"| {r.step} | {r.target_rate} | {f(r.send_rate)} | {f(r.throughput)} | {f(r.p50)} | {f(r.p95)} "
                     f"| {f(r.max)} | {f(r.live_p95)} | {mem} | {r.stopped} |")
    return "\n".join(lines)


# --- ClickHouse, docker --------------------------------------------------------------------------------------

def pick_skus(ch: ClickHouseHTTP, limit: int) -> list[dict]:
    last = ch.query_rows("SELECT max(date) AS d FROM bigdata.price_batch_daily")[0]["d"]
    rows = ch.query_rows(f"""
        SELECT product_key, sku_id, any(name) AS name, toInt64(any(price_median)) AS price
        FROM bigdata.price_batch_daily
        WHERE date = toDate('{last}') AND price_median > 0
        GROUP BY product_key, sku_id
        ORDER BY cityHash64(product_key, sku_id)
        LIMIT {int(limit)}""")
    if not rows:
        raise SystemExit("No SKU in price_batch_daily for the latest batch day")
    log.info("Picked %d SKUs from price_batch_daily %s", len(rows), last)
    return rows


def docker_stats() -> tuple[dict[str, float], dict[str, float]]:
    try:
        out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemPerc}}\t{{.CPUPerc}}",
                              *CONTAINERS], capture_output=True, text=True, timeout=20, check=True).stdout
    except (subprocess.SubprocessError, OSError) as exc:
        log.warning("docker stats failed: %s", exc)
        return {}, {}
    mem, cpu = {}, {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            mem[parts[0]] = float(parts[1].rstrip("%") or 0)
            cpu[parts[0]] = float(parts[2].rstrip("%") or 0)
    return mem, cpu


def container_running(name: str) -> bool:
    out = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", name], capture_output=True, text=True)
    return out.stdout.strip() == "true"


class Monitor(threading.Thread):
    """Mỗi TICK_SECONDS: đếm sự kiện test đã chấm trong ClickHouse, trễ p95 gần nhất, RAM/CPU container.
    Chạy luồng riêng để `docker stats` (~2 giây) không làm khựng nhịp gửi."""

    def __init__(self, ch: ClickHouseHTTP, run_id: str, run_date: str, sent_fn):
        super().__init__(daemon=True)
        self.ch, self.where, self.sent_fn = ch, run_filter(run_id, run_date), sent_fn
        self.samples: list[Sample] = []
        self.lock = threading.Lock()
        self.stop_flag = threading.Event()

    def sample(self) -> Sample:
        sent = self.sent_fn()
        r = self.ch.query_rows(f"""
            SELECT uniqExact(event_id) AS n,
                   quantileIf(0.95)(latency_sec, processed_time >= now64(3) - INTERVAL 30 SECOND) AS p95,
                   countIf(processed_time >= now64(3) - INTERVAL 30 SECOND) AS recent
            FROM bigdata.price_realtime WHERE {self.where}""")[0]
        mem, cpu = docker_stats()
        return Sample(time.monotonic(), ch_datetime(datetime.now(timezone.utc)), sent, int(r["n"]),
                      float(r["p95"]) if r["recent"] else None, mem, cpu)

    def run(self):
        while not self.stop_flag.is_set():
            t0 = time.monotonic()
            try:
                s = self.sample()
                with self.lock:
                    self.samples.append(s)
            except Exception as exc:          # noqa: BLE001  ClickHouse bận: bỏ một nhịp, không dừng kiểm thử
                log.warning("monitor sample failed: %s", exc)
            self.stop_flag.wait(max(TICK_SECONDS - (time.monotonic() - t0), 0.5))

    def latest(self) -> Sample | None:
        with self.lock:
            return self.samples[-1] if self.samples else None

    def between(self, t0: float, t1: float) -> list[Sample]:
        with self.lock:
            return [s for s in self.samples if t0 <= s.t <= t1]


def step_latencies(ch: ClickHouseHTTP, run_id: str, run_date: str) -> dict[int, dict]:
    rows = ch.query_rows(f"""
        SELECT toUInt32(extract(name_raw, '^\\\\[LOADTEST \\\\S+ s(\\\\d+)\\\\]')) AS step,
               uniqExact(event_id) AS n,
               quantile(0.5)(latency_sec) AS p50, quantile(0.95)(latency_sec) AS p95, max(latency_sec) AS max
        FROM bigdata.price_realtime WHERE {run_filter(run_id, run_date)}
        GROUP BY step ORDER BY step""")
    return {int(r["step"]): r for r in rows}


def live_p95(ch: ClickHouseHTTP, start_utc: str, end_utc: str, run_date: str) -> float | None:
    r = ch.query_rows(f"""
        SELECT count() AS n, quantile(0.95)(latency_sec) AS p95 FROM bigdata.price_realtime
        WHERE date >= toDate('{run_date}') AND ingest_source = 'live'
          AND processed_time BETWEEN toDateTime64('{start_utc}', 3, 'UTC') AND toDateTime64('{end_utc}', 3, 'UTC')""")[0]
    return float(r["p95"]) if r["n"] else None


def processed_in_window(ch: ClickHouseHTTP, run_id: str, run_date: str, start_utc: str, end_utc: str,
                        shift_s: float) -> int:
    """Số sự kiện test (mọi bậc của lượt chạy) chấm xong trong [start, end] lùi `shift_s` giây: speed layer chấm
    sau khi gửi ~1 micro-batch, đếm đúng khung gửi thì hụt phần đầu (chạy thử 28/12: 30,7 thay vì ~50 ev/s)."""
    return int(ch.query_rows(f"""
        SELECT uniqExact(event_id) AS n FROM bigdata.price_realtime WHERE {run_filter(run_id, run_date)}
          AND processed_time >= toDateTime64('{start_utc}', 3, 'UTC') + toIntervalMillisecond({int(shift_s * 1000)})
          AND processed_time <  toDateTime64('{end_utc}', 3, 'UTC') + toIntervalMillisecond({int(shift_s * 1000)})
        """)[0]["n"])


def cleanup(ch: ClickHouseHTTP, run_id: str) -> None:
    run_date = datetime.strptime(run_id, "%Y%m%dT%H%M%SZ").strftime("%Y-%m-%d")
    where = run_filter(run_id, run_date)
    for table in ("price_realtime", "price_alerts"):
        before = ch.query_rows(f"SELECT count() AS n FROM bigdata.{table} WHERE {where}")[0]["n"]
        if before:
            ch.execute(f"DELETE FROM bigdata.{table} WHERE {where}", settings={"lightweight_deletes_sync": 2})
        after = ch.query_rows(f"SELECT count() AS n FROM bigdata.{table} WHERE {where}")[0]["n"]
        log.info("cleanup %s: %d rows of run %s -> %d left", table, before, run_id, after)


# --- gửi -----------------------------------------------------------------------------------------------------

class Sender:
    def __init__(self, bootstrap: str):
        from confluent_kafka import Producer

        from common.sink import PRODUCER_CONFIG

        self.producer = Producer({**PRODUCER_CONFIG, "bootstrap.servers": bootstrap, "client.id": "load-test"})
        self.sent = 0
        self.failed = 0

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1

    def send(self, ev: dict) -> None:
        value = json.dumps(ev, ensure_ascii=False).encode()
        key = f"{ev['platform']}:{ev['product_id']}".encode()
        while True:
            try:
                self.producer.produce(TOPIC, key=key, value=value, on_delivery=self._on_delivery,
                                      headers=[("event_type", b"price"), ("ingest_source", b"test")])
                break
            except BufferError:            # hàng đợi producer đầy: đợi broker xác nhận bớt
                self.producer.poll(0.05)
        self.sent += 1
        self.producer.poll(0)

    def flush(self, timeout: float) -> int:
        return self.producer.flush(timeout)


def run_step(sender: Sender, monitor: Monitor, skus: list[dict], run_id: str, step: int, rate: int,
             seconds: float, max_lag: float, max_mem: float, seq0: int, rng: random.Random) -> tuple[StepResult, int]:
    res = StepResult(step=step, target_rate=rate, start_utc=ch_datetime(datetime.now(timezone.utc)))
    t0 = time.monotonic()
    sent0, seq = sender.sent, seq0
    next_check = t0 + TICK_SECONDS
    while True:
        now = time.monotonic()
        elapsed = now - t0
        if elapsed >= seconds:
            break
        target = due(rate, elapsed)
        ts = datetime.now(timezone.utc)
        while sender.sent - sent0 < target:
            sender.send(make_event(rng.choice(skus), run_id, step, seq, ts))
            seq += 1
        if now >= next_check:
            next_check += TICK_SECONDS
            s = monitor.latest()
            if s is not None:
                lag = lag_seconds(s.sent, s.processed, rate, s.p95_recent)
                mem = " ".join(f"{c}={s.mem_pct.get(c, float('nan')):.0f}%" for c in CONTAINERS)
                log.info("step %d (%d ev/s) t=%3.0fs sent %d processed %d backlog %d lag~%.1fs mem %s",
                         step, rate, elapsed, s.sent, s.processed, s.sent - s.processed, lag, mem)
                if lag > max_lag:
                    res.stopped = f"lag {lag:.0f}s > {max_lag:.0f}s"
                    break
                hot = [c for c, v in s.mem_pct.items() if v > max_mem]
                if hot:
                    res.stopped = f"RAM {','.join(hot)} > {max_mem:.0f}%"
                    break
        time.sleep(0.005)
    res.seconds = time.monotonic() - t0
    res.sent = sender.sent - sent0
    res.send_rate = res.sent / res.seconds if res.seconds else 0.0
    res.end_utc = ch_datetime(datetime.now(timezone.utc))
    samples = monitor.between(t0, t0 + res.seconds + TICK_SECONDS)
    if samples:      # thông lượng tính sau khi chấm hết, từ ClickHouse (main, processed_in_window)
        for c in CONTAINERS:
            res.peak_mem_pct[c] = max(s.mem_pct.get(c, 0.0) for s in samples)
            res.peak_cpu_pct[c] = max(s.cpu_pct.get(c, 0.0) for s in samples)
    return res, seq


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="Load test the speed layer through test.price")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--clickhouse-url", default="http://localhost:8123")
    p.add_argument("--rates", default=DEFAULT_RATES, help="event/giây mỗi bậc, cách nhau dấu phẩy")
    p.add_argument("--step-seconds", type=float, default=120)
    p.add_argument("--max-lag", type=float, default=60, help="giây; vượt thì dừng tăng bậc")
    p.add_argument("--max-mem-pct", type=float, default=90, help="%% RAM container; vượt thì dừng tăng bậc")
    p.add_argument("--drain-seconds", type=float, default=300, help="chờ tối đa để chấm hết sự kiện đã gửi")
    p.add_argument("--skus", type=int, default=3000, help="số SKU thật dùng làm mẫu")
    p.add_argument("--dry-run", action="store_true", help="chọn SKU, dựng sự kiện, không gửi")
    p.add_argument("--cleanup", metavar="RUN_ID", help="xoá sự kiện của lượt chạy khỏi price_realtime, price_alerts")
    args = p.parse_args(argv)

    ch = ClickHouseHTTP(args.clickhouse_url, user=env_from_infra("CLICKHOUSE_USER", "bigdata"),
                        password=env_from_infra("CLICKHOUSE_PASSWORD", ""))
    if args.cleanup:
        cleanup(ch, args.cleanup)
        return

    rates = parse_rates(args.rates)
    start = datetime.now(timezone.utc)
    run_id = start.strftime("%Y%m%dT%H%M%SZ")
    run_date = start.strftime("%Y-%m-%d")
    skus = pick_skus(ch, args.skus)
    rng = random.Random(run_id)

    if args.dry_run:
        t0 = time.monotonic()
        evs = [make_event(rng.choice(skus), run_id, 1, i, start) for i in range(20_000)]
        payload = sum(len(json.dumps(e, ensure_ascii=False)) for e in evs)
        dt = time.monotonic() - t0
        log.info("dry-run: built %d events in %.2fs (%.0f ev/s), avg %d bytes; sample:\n%s", len(evs), dt,
                 len(evs) / dt, payload // len(evs), json.dumps(evs[0], ensure_ascii=False, indent=1))
        log.info("plan: rates %s, %.0fs/step -> up to %d events", rates, args.step_seconds,
                 int(sum(rates) * args.step_seconds))
        return

    if not container_running("price-stream"):
        raise SystemExit("price-stream is not running")
    sender = Sender(args.bootstrap)
    monitor = Monitor(ch, run_id, run_date, lambda: sender.sent)
    monitor.start()
    log.info("Run %s: rates %s ev/s, %.0fs/step, topic %s", run_id, rates, args.step_seconds, TOPIC)

    results: list[StepResult] = []
    seq = 0
    try:
        for i, rate in enumerate(rates, start=1):
            res, seq = run_step(sender, monitor, skus, run_id, i, rate, args.step_seconds,
                                args.max_lag, args.max_mem_pct, seq, rng)
            results.append(res)
            log.info("step %d done: sent %d (%.1f ev/s)%s", i, res.sent, res.send_rate,
                     f", STOP: {res.stopped}" if res.stopped else "")
            if res.stopped:
                break
    except KeyboardInterrupt:
        log.warning("Interrupted, stop sending and drain")
        if results:
            results[-1].stopped = results[-1].stopped or "Ctrl+C"
    left = sender.flush(60)
    if left or sender.failed:
        log.warning("Kafka: %d not confirmed, %d failed", left, sender.failed)

    # Chờ chấm hết sự kiện đã gửi
    t_drain = time.monotonic()
    while time.monotonic() - t_drain < args.drain_seconds:
        s = monitor.latest()
        if s is not None and s.processed >= sender.sent - sender.failed and s.t > t_drain:
            break
        time.sleep(2)
    drain_s = time.monotonic() - t_drain
    monitor.stop_flag.set()
    monitor.join(timeout=30)
    final = monitor.sample()
    log.info("drain %.0fs: processed %d / sent %d", drain_s, final.processed, sender.sent)

    lat = step_latencies(ch, run_id, run_date)
    for r in results:
        if r.step in lat:
            r.p50, r.p95, r.max = (float(lat[r.step][k]) for k in ("p50", "p95", "max"))
        r.live_p95 = live_p95(ch, r.start_utc, r.end_utc, run_date)
        r.processed_during = processed_in_window(ch, run_id, run_date, r.start_utc, r.end_utc, THROUGHPUT_SHIFT_S)
        r.throughput = r.processed_during / r.seconds if r.seconds else 0.0

    table = markdown_table(results)
    print("\n" + table)
    print(f"\nRun {run_id}: sent {sender.sent}, processed {final.processed}, Kafka failed {sender.failed}, "
          f"drain {drain_s:.0f}s. Cleanup: python -m jobs.load_test --cleanup {run_id}")
    LOGS_DIR.mkdir(exist_ok=True)
    out = LOGS_DIR / f"load_test_{run_id}.json"
    out.write_text(json.dumps({
        "run_id": run_id, "rates": rates, "step_seconds": args.step_seconds, "max_lag": args.max_lag,
        "sent": sender.sent, "processed": final.processed, "kafka_failed": sender.failed, "drain_seconds": drain_s,
        "steps": [asdict(r) for r in results], "samples": [asdict(s) for s in monitor.samples],
        "table_md": table}, ensure_ascii=False, indent=1), encoding="utf-8")
    log.info("Saved %s", out)


if __name__ == "__main__":
    main()
