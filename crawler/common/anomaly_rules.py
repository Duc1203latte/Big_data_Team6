"""Ba luật giá bất thường của speed layer (docs/gold_schema.md mục 8, đã chốt 22/11/2026).

Hàm thuần, không phụ thuộc Spark/Kafka/ClickHouse/Redis, để test và để dùng chung cho:
  - jobs/price_stream.py   chấm từng sự kiện trong stream
  - jobs/verify_alerts.py  chấm lại cảnh báo bằng dữ liệu batch mỗi đêm

Ký hiệu: p giá bán sự kiện, o giá gốc, d % giảm (normalize.compute_discount_pct);
M, MAD, Mo lấy từ Gold price_baseline (median_price, mad, median_price_original).

  HISTORY_DEVIATION_DOWN/UP  status = ok, |z| >= 3,5 và |p - M| / M >= 20%,
                             z = (p - M) / (1,4826 x max(MAD, 1% x M));            điểm min(1, |z| / 10)
  CHEAPER_THAN_MARKET        sản phẩm đã ghép (cluster_size >= 2), có >= 1 giá sàn khác trong 24 giờ,
                             p / trung vị(giá sàn khác) <= 0,7;                    điểm min(1, (1 - ratio) / 0,7)
  FAKE_DISCOUNT              status = ok, d >= 20, giảm thật (M - p) / M <= 5% và o >= 1,15 x Mo;
                             điểm min(1, d/100 - giảm thật)

is_anomaly = một trong ba luật; anomaly_score = điểm lớn nhất; anomaly_reason = mã luật, cách nhau dấu phẩy.
Ngưỡng nằm trong config/anomaly_rules.json (JSON vì image Spark không có PyYAML).
"""

from __future__ import annotations

import copy
import json
import statistics
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

HISTORY_DOWN = "HISTORY_DEVIATION_DOWN"
HISTORY_UP = "HISTORY_DEVIATION_UP"
CHEAPER = "CHEAPER_THAN_MARKET"
FAKE_DISCOUNT = "FAKE_DISCOUNT"

MAD_SCALE = 1.4826          # MAD x 1,4826 ~ độ lệch chuẩn khi phân phối chuẩn
CHEAPER_SCORE_DIVISOR = 0.7  # hằng số trong công thức điểm luật 2 (gold_schema.md mục 8)

DEFAULT_CONFIG: dict = {
    "watermark_minutes": 10,
    "gold_refresh_minutes": 10,
    "rules": {
        "history_deviation": {"enabled": True, "z_threshold": 3.5, "min_relative_dev": 0.20,
                              "mad_floor_ratio": 0.01},
        "cheaper_than_market": {"enabled": True, "max_ratio": 0.70, "freshness_hours": 24},
        "fake_discount": {"enabled": True, "min_claimed_discount_pct": 20, "max_real_discount": 0.05,
                          "original_inflation_ratio": 1.15},
    },
    # Cùng một SKU chỉ báo lại khi có luật mới, hoặc giá đi thêm >= 5% so với lần báo trước, trong 24 giờ
    "alert_cooldown": {"hours": 24, "min_price_change": 0.05},
}

LOCAL_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "anomaly_rules.json"


def _merge(base: dict, override: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in override.items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def load_config(path: str | Path | None = None) -> dict:
    """Đọc ngưỡng từ file JSON, khoá thiếu lấy theo DEFAULT_CONFIG. File không có hoặc hỏng thì báo lỗi:
    chạy với ngưỡng sai còn tệ hơn không chạy."""
    p = Path(path) if path else LOCAL_CONFIG_PATH
    return _merge(DEFAULT_CONFIG, json.loads(p.read_text(encoding="utf-8")))


@dataclass(frozen=True)
class Baseline:
    """Một dòng Gold price_baseline (chỉ các cột luật dùng)."""
    status: str
    median_price: float | None
    mad: float | None
    median_price_original: float | None = None

    @property
    def usable(self) -> bool:
        return self.status == "ok" and self.median_price is not None and self.median_price > 0


@dataclass
class Verdict:
    is_anomaly: bool = False
    score: float = 0.0
    reasons: list[str] = field(default_factory=list)
    market_median: float | None = None       # trung vị giá sàn khác đã dùng cho luật 2 (để giải thích)
    market_platforms: int = 0

    @property
    def reason_str(self) -> str:
        return ",".join(self.reasons)


def evaluate(price: int | None, original: int | None, discount_pct: float | None,
             baseline: Baseline | None, market: list[int] | None, config: dict) -> Verdict:
    """Chấm một sự kiện.

    baseline: None nếu SKU chưa có trong price_baseline (luật 1, 3 không chấm).
    market:   giá còn tươi ở các sàn khác của cùng master_id (đã lọc bằng fresh_market_prices);
              None nếu sản phẩm chưa ghép được (cluster_size = 1), luật 2 không chấm.
    """
    v = Verdict()
    if price is None or price <= 0:
        return v
    rules = config["rules"]
    scores: list[float] = []

    if baseline is not None and baseline.usable:
        m = float(baseline.median_price)

        r1 = rules["history_deviation"]
        if r1["enabled"]:
            scale = MAD_SCALE * max(float(baseline.mad or 0.0), r1["mad_floor_ratio"] * m)
            z = (price - m) / scale
            if abs(z) >= r1["z_threshold"] and abs(price - m) / m >= r1["min_relative_dev"]:
                v.reasons.append(HISTORY_DOWN if price < m else HISTORY_UP)
                scores.append(min(1.0, abs(z) / 10))

        r3 = rules["fake_discount"]
        mo = baseline.median_price_original
        if (r3["enabled"] and discount_pct is not None and original is not None and mo is not None and mo > 0
                and discount_pct >= r3["min_claimed_discount_pct"]):
            real = (m - price) / m
            if real <= r3["max_real_discount"] and original >= r3["original_inflation_ratio"] * mo:
                v.reasons.append(FAKE_DISCOUNT)
                scores.append(max(0.0, min(1.0, discount_pct / 100 - real)))

    r2 = rules["cheaper_than_market"]
    if r2["enabled"] and market:
        v.market_median = float(statistics.median(market))
        v.market_platforms = len(market)
        ratio = price / v.market_median
        if ratio <= r2["max_ratio"]:
            v.reasons.append(CHEAPER)
            scores.append(min(1.0, (1 - ratio) / CHEAPER_SCORE_DIVISOR))

    if v.reasons:
        v.is_anomaly = True
        v.score = round(max(scores), 4)
    return v


# --- Redis price:last:{master_id}: trường = sàn, giá trị = "<giá>|<event_time ISO UTC>" (gold_schema.md mục 6)

def iso_utc(ts: datetime) -> str:
    """datetime -> '2026-11-15T17:13:00Z' (đúng định dạng daily_stats.seed_redis ghi). Chuỗi cùng định dạng
    so sánh theo thứ tự chữ cũng là so sánh theo thời gian (script Lua HSET_IF_NEWER dựa vào điều này)."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(s: str) -> datetime | None:
    """'2026-11-15T17:13:00Z' hoặc '...+00:00' -> datetime UTC. Python 3.10 (image Spark) chưa đọc được 'Z'."""
    try:
        if s.endswith(("Z", "z")):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
    except (AttributeError, ValueError):
        return None
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).astimezone(timezone.utc)


def format_last_price(price: int, ts: datetime) -> str:
    return f"{int(price)}|{iso_utc(ts)}"


def parse_last_price(value: str | None) -> tuple[int, datetime] | None:
    """'21290000|2026-11-15T17:13:00Z' -> (21290000, datetime). Giá trị hỏng -> None (bỏ qua, không lỗi)."""
    if not value or "|" not in value:
        return None
    price_s, ts_s = value.split("|", 1)
    ts = parse_iso_utc(ts_s)
    try:
        price = int(float(price_s))
    except ValueError:
        return None
    if ts is None or price <= 0:
        return None
    return price, ts


def fresh_market_prices(platform_map: dict[str, str], own_platform: str, event_time: datetime,
                        freshness_hours: float) -> list[int]:
    """Giá ở các sàn KHÁC của cùng master_id, quan sát trong freshness_hours trước event_time (giá ghi sau
    event_time vẫn dùng: cùng sản phẩm, mới hơn)."""
    oldest = event_time - timedelta(hours=freshness_hours)
    out = []
    for platform, value in platform_map.items():
        if platform == own_platform:
            continue
        parsed = parse_last_price(value)
        if parsed and parsed[1] >= oldest:
            out.append(parsed[0])
    return out


# --- Chống báo lặp: Redis alert:last:{product_key}|{sku_id} = JSON lần báo gần nhất, hết hạn sau cooldown

def alert_state_key(product_key: str, sku_id: str) -> str:
    return f"alert:last:{product_key}|{sku_id}"


def format_alert_state(event_id: str, reasons: list[str], price: int, ts: datetime) -> str:
    return json.dumps({"event_id": event_id, "reasons": sorted(reasons), "price": int(price),
                       "ts": iso_utc(ts)}, separators=(",", ":"))


def should_alert(prev_state: str | None, event_id: str, reasons: list[str], price: int, event_time: datetime,
                 config: dict) -> bool:
    """Có tạo cảnh báo mới không.

    Báo khi: chưa báo SKU này trong cooldown; hoặc có luật chưa báo lần trước; hoặc giá đổi thêm
    >= min_price_change so với giá lần báo trước. Chính sự kiện đã báo (micro-batch chạy lại sau sự cố) thì
    báo lại, để ghi ClickHouse/Kafka đủ (alert_id cố định nên ClickHouse không ra dòng trùng).
    """
    if not prev_state:
        return True
    try:
        prev = json.loads(prev_state)
        prev_ts = parse_iso_utc(prev["ts"])
        prev_price = int(prev["price"])
        prev_reasons = set(prev["reasons"])
    except (TypeError, ValueError, KeyError):
        return True
    cfg = config["alert_cooldown"]
    if prev.get("event_id") == event_id:
        return True
    if prev_ts is None or event_time - prev_ts >= timedelta(hours=cfg["hours"]):
        return True
    if not set(reasons) <= prev_reasons:
        return True
    return prev_price > 0 and abs(price - prev_price) / prev_price >= cfg["min_price_change"]
