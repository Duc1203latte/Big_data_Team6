"""Kiểm thử tải (jobs/load_test.py): phần thuần, chạy offline, không cần Kafka/ClickHouse."""

from __future__ import annotations

import re
from datetime import datetime, timezone

import pytest

from common.normalize import normalize_price
from jobs import load_test as lt

T0 = datetime(2026, 12, 28, 16, 0, 0, tzinfo=timezone.utc)
SKU = {"product_key": "tiki:123456", "sku_id": "789", "name": "iPhone 16 128GB", "price": 21_990_000}


def test_parse_rates():
    assert lt.parse_rates("50, 100,200") == [50, 100, 200]
    for bad in ("", "0", "50,-1"):
        with pytest.raises(ValueError):
            lt.parse_rates(bad)


def test_make_event_is_deterministic_and_tagged():
    a = lt.make_event(SKU, "20261228T160000Z", 3, 42, T0)
    b = lt.make_event(SKU, "20261228T160000Z", 3, 42, T0)
    c = lt.make_event(SKU, "20261228T160000Z", 3, 43, T0)
    assert a == b and a["event_id"] != c["event_id"]
    assert a["platform"] == "tiki" and a["product_id"] == "123456" and a["sku_id"] == "789"
    assert a["price_current"] == 21_990_000 and a["price_original"] is None
    assert a["event_time"] == "2026-12-28T16:00:00Z"
    assert a["name_raw"].startswith(lt.run_prefix("20261228T160000Z"))
    # đúng biểu thức step_latencies dùng để tách bậc
    m = re.match(r"^\[LOADTEST \S+ s(\d+)\]", a["name_raw"])
    assert m and m.group(1) == "3"


def test_event_passes_normalize():
    # sự kiện phải qua được normalize (không bị đẩy sang dlq.invalid), nếu không thì không đo được gì
    ev = lt.make_event(SKU, "20261228T160000Z", 1, 0, T0)
    row, errors = normalize_price(ev)
    assert not errors and row["price_current"] == 21_990_000


def test_empty_sku_id_becomes_none():
    ev = lt.make_event({**SKU, "sku_id": ""}, "r", 1, 0, T0)
    assert ev["sku_id"] is None


def test_due_paces_evenly():
    assert lt.due(100, 0) == 0
    assert lt.due(100, 0.5) == 50
    assert lt.due(100, 2.999) == 299
    assert lt.due(100, -1) == 0


def test_lag_seconds_uses_worse_of_backlog_and_p95():
    assert lt.lag_seconds(1000, 1000, 100, 4.0) == 4.0
    assert lt.lag_seconds(5000, 1000, 100, 4.0) == 40.0
    assert lt.lag_seconds(1000, 1000, 100, None) == 0.0


def test_run_filter_selects_only_this_run():
    w = lt.run_filter("20261228T160000Z", "2026-12-28")
    assert "ingest_source = 'test'" in w
    assert "startsWith(name_raw, '[LOADTEST 20261228T160000Z ')" in w
    assert "date >= toDate('2026-12-28')" in w


def test_markdown_table_has_row_per_step():
    rows = [lt.StepResult(step=1, target_rate=50, send_rate=50.0, throughput=49.8, p50=10.2, p95=11.9, max=12.5,
                          peak_mem_pct={"price-stream": 70.0, "clickhouse": 60.0, "kafka": 55.0}),
            lt.StepResult(step=2, target_rate=100, stopped="lag 75s > 60s")]
    t = lt.markdown_table(rows)
    assert t.count("\n") == 3
    assert "| 1 | 50 | 50.0 | 49.8 | 10.2 | 11.9 | 12.5 | - | 70 / 60 / 55 |" in t
    assert "lag 75s > 60s" in t
