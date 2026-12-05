"""Speed layer: 3 luật (gold_schema.md mục 8), Redis price:last, chống báo lặp, phần thuần của price_stream
và verify_alerts. Chạy offline, không cần Spark/Kafka/ClickHouse/Redis."""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone

import pytest

from common import anomaly_rules as ar
from common.speed_io import RedisClient, ch_datetime
from jobs import price_stream as ps
from jobs.verify_alerts import NOT_IN_SILVER, verify_one

CFG = ar.load_config()
T0 = datetime(2026, 12, 4, 3, 0, 0, tzinfo=timezone.utc)
OK = ar.Baseline("ok", 20_000_000.0, 0.0, 25_000_000.0)


def ev(price=20_000_000, original=None, discount=None, baseline=OK, market=None):
    return ar.evaluate(price, original, discount, baseline, market, CFG)


# --- cấu hình ----------------------------------------------------------------------------------------------

def test_config_file_matches_contract_defaults():
    assert CFG == ar.DEFAULT_CONFIG


def test_config_partial_override(tmp_path):
    p = tmp_path / "rules.json"
    p.write_text(json.dumps({"rules": {"history_deviation": {"z_threshold": 5}}}))
    cfg = ar.load_config(p)
    assert cfg["rules"]["history_deviation"]["z_threshold"] == 5
    assert cfg["rules"]["history_deviation"]["min_relative_dev"] == 0.20      # khoá khác giữ mặc định
    assert cfg["alert_cooldown"]["hours"] == 24


# --- luật 1: lệch lịch sử -------------------------------------------------------------------------------------

def test_history_down_and_score():
    v = ev(price=14_000_000)            # -30%, MAD = 0 -> sàn 1% x M = 200k -> z = -6e6 / (1.4826 x 2e5)
    assert v.reasons == [ar.HISTORY_DOWN]
    assert v.score == 1.0               # |z| ~ 20 -> min(1, 2.0)


def test_history_up():
    assert ev(price=26_000_000).reasons == [ar.HISTORY_UP]


def test_history_needs_relative_dev_20pct():
    # lệch 19%: z rất lớn (MAD = 0) nhưng chưa đủ 20%
    assert not ev(price=16_200_000).is_anomaly
    assert ev(price=16_000_000).reasons == [ar.HISTORY_DOWN]          # đúng 20%


def test_history_needs_z_when_mad_large():
    noisy = ar.Baseline("ok", 20_000_000.0, 2_000_000.0)            # MAD 10% -> lệch 30% chỉ là z ~ 2
    assert not ev(price=14_000_000, baseline=noisy).is_anomaly
    assert ev(price=8_000_000, baseline=noisy).reasons == [ar.HISTORY_DOWN]   # z = -4.05


def test_score_scales_with_z():
    b = ar.Baseline("ok", 20_000_000.0, 1_000_000.0)
    v = ev(price=13_000_000, baseline=b)                              # z = -7e6 / 1.4826e6 = -4.72
    assert v.score == pytest.approx(0.4721, abs=1e-4)


@pytest.mark.parametrize("baseline", [None, ar.Baseline("insufficient", 20_000_000.0, 0.0, 25_000_000.0),
                                      ar.Baseline("ok", None, None)])
def test_rules_1_3_need_ok_baseline(baseline):
    assert not ev(price=5_000_000, original=50_000_000, discount=90.0, baseline=baseline).is_anomaly


# --- luật 3: khuyến mãi ảo ------------------------------------------------------------------------------------

def test_fake_discount():
    # giá bán = M (không giảm thật), giá gốc 30tr >= 1.15 x Mo (25tr), ghi giảm 33%
    v = ev(price=20_000_000, original=30_000_000, discount=33.33)
    assert v.reasons == [ar.FAKE_DISCOUNT]
    assert v.score == pytest.approx(0.3333)


def test_fake_discount_not_when_original_normal():
    # giảm 20% thật trên giá gốc bình thường (Mo): không phải khuyến mãi ảo (lỗi của bản cũ)
    assert not ev(price=20_000_000, original=25_000_000, discount=20.0).is_anomaly


def test_fake_discount_not_when_real_drop():
    # giảm thật 10% so với M: không phải ảo (và chưa đủ 20% cho luật 1)
    assert not ev(price=18_000_000, original=30_000_000, discount=40.0).is_anomaly


def test_fake_discount_needs_claimed_20pct_and_mo():
    assert not ev(price=20_000_000, original=29_000_000, discount=19.99).is_anomaly
    no_mo = ar.Baseline("ok", 20_000_000.0, 0.0, None)
    assert not ev(price=20_000_000, original=30_000_000, discount=33.3, baseline=no_mo).is_anomaly


# --- luật 2: rẻ hơn sàn khác ----------------------------------------------------------------------------------

def test_cheaper_than_market_uses_median():
    v = ev(price=14_000_000, baseline=None, market=[20_000_000, 21_000_000, 40_000_000])
    assert v.reasons == [ar.CHEAPER]
    assert v.market_median == 21_000_000 and v.market_platforms == 3
    assert v.score == pytest.approx((1 - 14 / 21) / 0.7, abs=1e-4)


def test_cheaper_boundary_and_not_scored_without_market():
    assert ev(price=14_000_000, baseline=None, market=[20_000_000]).reasons == [ar.CHEAPER]   # đúng 0.70
    assert not ev(price=14_100_000, baseline=None, market=[20_000_000]).is_anomaly
    assert not ev(price=1_000_000, baseline=None, market=None).is_anomaly
    assert not ev(price=1_000_000, baseline=None, market=[]).is_anomaly


def test_multiple_rules_max_score_and_reason_str():
    v = ev(price=6_000_000, market=[20_000_000])
    assert v.reasons == [ar.HISTORY_DOWN, ar.CHEAPER]
    assert v.reason_str == "HISTORY_DEVIATION_DOWN,CHEAPER_THAN_MARKET"
    assert v.score == 1.0


def test_no_price_never_anomalous():
    assert not ev(price=None).is_anomaly and not ev(price=0).is_anomaly


def test_disabled_rule(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps({"rules": {"history_deviation": {"enabled": False}}}))
    assert not ar.evaluate(5_000_000, None, None, OK, None, ar.load_config(p)).is_anomaly


# --- Redis price:last ----------------------------------------------------------------------------------------

def test_last_price_roundtrip_and_contract_format():
    s = ar.format_last_price(21_290_000, datetime(2026, 11, 15, 17, 13, tzinfo=timezone.utc))
    assert s == "21290000|2026-11-15T17:13:00Z"              # ví dụ trong gold_schema.md mục 6
    assert ar.parse_last_price(s) == (21_290_000, datetime(2026, 11, 15, 17, 13, tzinfo=timezone.utc))
    assert ar.parse_last_price("21290000.0|2026-11-15T17:13:00+00:00")[0] == 21_290_000
    for bad in (None, "", "21290000", "x|2026-11-15T17:13:00Z", "100|not-a-date", "0|2026-11-15T17:13:00Z"):
        assert ar.parse_last_price(bad) is None


def test_fresh_market_prices_excludes_own_and_stale():
    pmap = {"tgdd": ar.format_last_price(20_000_000, T0 - timedelta(hours=2)),
            "fptshop": ar.format_last_price(21_000_000, T0 - timedelta(hours=25)),       # quá 24 giờ
            "tiki": ar.format_last_price(19_000_000, T0 + timedelta(minutes=5)),         # mới hơn: vẫn dùng
            "hoangha": "hỏng"}
    assert sorted(ar.fresh_market_prices(pmap, "tiki", T0, 24)) == [20_000_000]
    assert sorted(ar.fresh_market_prices(pmap, "cellphones", T0, 24)) == [19_000_000, 20_000_000]


# --- chống báo lặp ------------------------------------------------------------------------------------------

def state(reasons, price, ts, event_id="e0"):
    return ar.format_alert_state(event_id, reasons, price, ts)


def test_should_alert_cooldown():
    prev = state([ar.HISTORY_DOWN], 10_000_000, T0)
    later = T0 + timedelta(hours=1)
    assert ar.should_alert(None, "e1", [ar.HISTORY_DOWN], 10_000_000, later, CFG)
    assert not ar.should_alert(prev, "e1", [ar.HISTORY_DOWN], 10_000_000, later, CFG)       # y như lần trước
    assert not ar.should_alert(prev, "e1", [ar.HISTORY_DOWN], 9_600_000, later, CFG)        # chỉ đổi 4%
    assert ar.should_alert(prev, "e1", [ar.HISTORY_DOWN], 9_500_000, later, CFG)            # đổi 5%
    assert ar.should_alert(prev, "e1", [ar.HISTORY_DOWN, ar.CHEAPER], 10_000_000, later, CFG)   # luật mới
    assert ar.should_alert(prev, "e1", [ar.HISTORY_DOWN], 10_000_000, T0 + timedelta(hours=24), CFG)
    assert ar.should_alert(prev, "e0", [ar.HISTORY_DOWN], 10_000_000, later, CFG)           # chạy lại batch
    assert ar.should_alert("rác", "e1", [ar.HISTORY_DOWN], 10_000_000, later, CFG)


# --- price_stream: phần thuần --------------------------------------------------------------------------------

def raw_event(event_id="e1", platform="tgdd", product_id="p1", sku_id=None, price=14_000_000, original=None,
              ts=T0):
    return json.dumps({"event_id": event_id, "event_type": "price", "platform": platform,
                       "product_id": product_id, "sku_id": sku_id, "price_current": price,
                       "price_original": original, "event_time": ar.iso_utc(ts)})


def msg(raw, source="live", offset=0, kafka_time=T0):
    topic = ps.TEST_TOPIC if source == ps.TEST_SOURCE else "raw.price"
    return ps.Message(raw, topic, 0, offset, kafka_time, source)


def test_normalize_messages_routes_invalid_and_no_price():
    msgs = [msg(raw_event("ok")), msg("{not json"), msg(raw_event("big", price=25_000_000_000)),
            msg(raw_event("none", price=None)), msg(None)]
    valid, dlq, no_price = ps.normalize_messages(msgs)
    assert [r["event_id"] for r, _ in valid] == ["ok"]
    assert no_price == 1
    assert [d["dq_errors"] for d in dlq] == [["BAD_JSON"], ["PRICE_OUT_OF_RANGE"], ["BAD_JSON"]]
    assert dlq[1]["event_id"] == "big" and dlq[1]["platform"] == "tgdd"


GOLD = ps.GoldRef(
    master={"tgdd:p1": ps.MasterInfo("m_1", 2), "fptshop:q1": ps.MasterInfo("m_1", 2),
            "tiki:solo": ps.MasterInfo("m_solo", 1)},
    baseline={("tgdd:p1", ""): OK},
)


def test_score_events_market_and_redis_updates():
    other = {"m_1": {"fptshop": ar.format_last_price(20_000_000, T0 - timedelta(hours=1))}}
    valid, _, _ = ps.normalize_messages([
        msg(raw_event("late", ts=T0 + timedelta(minutes=1), price=19_000_000)),
        msg(raw_event("early", ts=T0, price=14_000_000)),
        msg(raw_event("solo", platform="tiki", product_id="solo")),
    ])
    scored, updates = ps.score_events(valid, GOLD, other, CFG)
    by_id = {s.row["event_id"]: s for s in scored}
    assert [s.row["event_id"] for s in scored] == ["early", "solo", "late"]      # theo event_time
    assert by_id["early"].verdict.reasons == [ar.HISTORY_DOWN, ar.CHEAPER]
    assert by_id["solo"].master.cluster_size == 1 and not by_id["solo"].verdict.is_anomaly
    # giá mới nhất của tgdd được ghi (sự kiện sau thắng), sản phẩm chưa ghép không có khoá price:last
    assert updates == {("m_1", "tgdd"): (19_000_000, ar.iso_utc(T0 + timedelta(minutes=1)))}
    assert ar.parse_last_price(other["m_1"]["tgdd"])[0] == 19_000_000


def test_score_events_does_not_overwrite_newer_or_use_test():
    newer = T0 + timedelta(hours=1)
    pmaps = {"m_1": {"tgdd": ar.format_last_price(20_000_000, newer)}}
    valid, _, _ = ps.normalize_messages([msg(raw_event("old", ts=T0)),
                                         msg(raw_event("t", ts=newer + timedelta(1)), source="test")])
    _, updates = ps.score_events(valid, GOLD, pmaps, CFG)
    assert updates == {}
    assert pmaps["m_1"]["tgdd"] == ar.format_last_price(20_000_000, newer)


def test_select_alerts_cooldown_within_batch_and_test_always():
    valid, _, _ = ps.normalize_messages([
        msg(raw_event("a1", ts=T0)), msg(raw_event("a2", ts=T0 + timedelta(minutes=30))),
        msg(raw_event("a3", ts=T0 + timedelta(minutes=40), price=12_000_000)),
        msg(raw_event("t1", ts=T0 + timedelta(minutes=50)), source="test"),
    ])
    scored, _ = ps.score_events(valid, GOLD, {}, CFG)
    alerts, new_states = ps.select_alerts(scored, {}, CFG)
    assert [s.row["event_id"] for s in alerts] == ["a1", "a3", "t1"]      # a2 cùng giá, cùng luật: không báo
    assert list(new_states) == ["alert:last:tgdd:p1|"]
    assert json.loads(new_states["alert:last:tgdd:p1|"])["event_id"] == "a3"


def test_rows_for_clickhouse():
    valid, _, _ = ps.normalize_messages([msg(raw_event("e1", sku_id=None), kafka_time=T0 + timedelta(seconds=1)),
                                         msg(raw_event("r1", sku_id="red", ts=T0 - timedelta(days=2)),
                                             source="replay", kafka_time=T0)])
    scored, _ = ps.score_events(valid, GOLD, {}, CFG)
    processed = T0 + timedelta(seconds=12)
    rows = {r["event_id"]: r for r in (ps.realtime_row(s, processed) for s in scored)}
    live = rows["e1"]
    assert live["sku_id"] == "" and live["master_id"] == "m_1" and live["date"] == "2026-12-04"
    assert live["event_time"] == "2026-12-04 03:00:00.000" and live["latency_sec"] == 12.0
    assert live["is_anomaly"] == 1 and live["anomaly_reason"] == "HISTORY_DEVIATION_DOWN"
    assert rows["r1"]["latency_sec"] == 12.0          # replay: đo từ lúc vào Kafka, không từ event_time cũ
    a = ps.alert_row(next(s for s in scored if s.row["event_id"] == "e1"), processed)
    assert a["alert_id"] == ps.alert_id("e1") == ps.alert_id("e1")
    assert a["status"] == "new" and a["baseline_median"] == 20_000_000.0 and a["sku_id"] == ""
    json.dumps(a)                                       # ghi được JSONEachRow


# --- verify_alerts ------------------------------------------------------------------------------------------

def test_verify_one():
    alert = {"alert_id": "x", "status": "new", "verify_reason": ""}
    gone = verify_one(alert, None, OK, None, CFG, T0)
    assert gone["status"] == "false_positive" and gone["verify_reason"] == NOT_IN_SILVER
    silver = {"price_current": 14_000_000, "price_original": None, "discount_pct": None}
    ok = verify_one(alert, silver, OK, [20_000_000], CFG, T0)
    assert ok["status"] == "confirmed" and ok["verify_reason"] == "HISTORY_DEVIATION_DOWN,CHEAPER_THAN_MARKET"
    assert ok["updated_at"] == ok["verified_at"] == ch_datetime(T0) and alert["status"] == "new"
    normal = verify_one(alert, {**silver, "price_current": 19_800_000}, OK, [20_000_000], CFG, T0)
    assert normal["status"] == "false_positive" and normal["verify_reason"] == ""


# --- client Redis --------------------------------------------------------------------------------------------

def test_redis_encode_and_read():
    assert RedisClient.encode("SET", "k", 5) == b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n5\r\n"
    c = RedisClient()
    f = io.BytesIO(b"*4\r\n$4\r\ntgdd\r\n$11\r\n1|2026-01-0\r\n:1\r\n$-1\r\n-ERR x\r\n")
    assert c._read(f) == ["tgdd", "1|2026-01-0", 1, None]
    assert str(c._read(f)) == "ERR x"
