import math

import pandas as pd
import pytest

from jobs.er_llm_label import PAIR_COLS, load_pairs
from pydantic import ValidationError

from jobs.er_llm_label import PairLabel, fmt_price, format_batch
import argparse
import json

from jobs.er_llm_label import cmd_merge, wilson


HEADER = PAIR_COLS + ["label", "note"]


def write(folder, name, rows):
    """Ghi CSV có BOM giống file thật."""
    pd.DataFrame(rows, columns=HEADER).to_csv(folder / name, index=False, encoding="utf-8-sig")


def row(pid, name_a="iPhone 15 128GB", price_a="19990000.0", label="", note=""):
    return [pid, "tgdd", name_a, price_a, "tiki", "Apple iPhone 15 128GB", "19500000.0", label, note]


def test_bo_trung_cap_chung(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1"), row("p2"), row("p9")])
    write(tmp_path, "labeler_2.csv", [row("p3"), row("p4"), row("p9")])
    df = load_pairs(tmp_path)
    assert len(df) == 5
    assert df["pair_id"].is_unique
    assert df["pair_id"].tolist() == ["p1", "p2", "p3", "p4", "p9"]


def test_bo_cot_nhan(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1", label="1", note="abc")])
    df = load_pairs(tmp_path)
    assert list(df.columns) == PAIR_COLS


def test_gia_trong_la_nan_khong_phai_0(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1", price_a=""), row("p2")])
    df = load_pairs(tmp_path).set_index("pair_id")
    assert math.isnan(df.loc["p1", "price_a"])
    assert df.loc["p2", "price_a"] == 19990000.0
    assert pd.api.types.is_float_dtype(df["price_a"])


def test_doc_duoc_file_co_bom(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1")])
    assert "pair_id" in load_pairs(tmp_path).columns


def test_cap_lech_noi_dung_thi_bao_loi(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1", name_a="iPhone 15 128GB")])
    write(tmp_path, "labeler_2.csv", [row("p1", name_a="iPhone 15 Plus 128GB")])
    with pytest.raises(ValueError, match="p1"):
        load_pairs(tmp_path)


def test_nhan_khac_nhau_khong_tinh_la_lech(tmp_path):
    # Cùng cặp, hai người gán khác nhau: không phải lỗi nội dung
    write(tmp_path, "labeler_1.csv", [row("p1", label="1")])
    write(tmp_path, "labeler_2.csv", [row("p1", label="0")])
    assert len(load_pairs(tmp_path)) == 1


def test_thu_muc_rong(tmp_path):
    with pytest.raises(SystemExit):
        load_pairs(tmp_path)


def test_fmt_price():
    assert fmt_price(19990000.0) == "19,99 triệu"
    assert fmt_price(39000.0) == "0,04 triệu"
    assert fmt_price(float("nan")) == "không rõ giá"


def test_format_batch_co_du_pair_id_va_khong_lo_nhan(tmp_path):
    write(tmp_path, "labeler_1.csv", [row("p1", label="1", note="bí mật"), row("p2", price_a="")])
    text = format_batch(load_pairs(tmp_path))
    assert "[p1]" in text and "[p2]" in text
    assert "không rõ giá" in text
    assert "bí mật" not in text
    assert text.startswith("Gán nhãn 2 cặp")


def test_schema_chi_nhan_gia_tri_hop_le():
    PairLabel(pair_id="p1", label="1", confidence="high", reason="ok")
    with pytest.raises(ValidationError):
        PairLabel(pair_id="p1", label="yes", confidence="high", reason="ok")
    with pytest.raises(ValidationError):
        PairLabel(pair_id="p1", label="1", confidence="0.9", reason="ok")


# ---- Bước 3: lô, thử lại, ghi tiếp (client giả, không gọi API) ----

import json
from types import SimpleNamespace

from google.genai import errors

from jobs.er_llm_label import check_batch, label_batch, load_done, swap_ab


def lbl(pid, label="1"):
    return PairLabel(pair_id=pid, label=label, confidence="high", reason="r")


class FakeClient:
    """Trả lần lượt từng phần tử trong `replies`: một list PairLabel, None (JSON hỏng) hoặc một Exception."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.calls = 0
        self.models = self

    def generate_content(self, **kwargs):
        self.calls += 1
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return SimpleNamespace(parsed=r, text="(hỏng)")


def err(code):
    body = {"error": {"code": code, "message": "x", "status": "X"}}
    return errors.ServerError(code, body) if code >= 500 else errors.ClientError(code, body)


def batch_of(tmp_path, ids):
    write(tmp_path, "labeler_1.csv", [row(i) for i in ids])
    return load_pairs(tmp_path)


def test_swap_ab_doi_cho_va_giu_pair_id(tmp_path):
    df = batch_of(tmp_path, ["p1"])
    s = swap_ab(df)
    assert s.loc[0, "platform_a"] == "tiki" and s.loc[0, "platform_b"] == "tgdd"
    assert s.loc[0, "name_b"] == "iPhone 15 128GB"
    assert s.loc[0, "price_a"] == 19500000.0
    assert s.loc[0, "pair_id"] == "p1"
    assert df.loc[0, "platform_a"] == "tgdd"          # không sửa df gốc


def test_load_done_bo_qua_dong_hong(tmp_path):
    f = tmp_path / "run.jsonl"
    assert load_done(f) == set()
    f.write_text(json.dumps({"pair_id": "p1"}) + "\n" + '{"pair_id": "p2"' + "\n", encoding="utf-8")
    assert load_done(f) == {"p1"}


def test_check_batch():
    check_batch(["p1", "p2"], [lbl("p2"), lbl("p1")])                      # khác thứ tự vẫn được
    with pytest.raises(ValueError, match="thiếu"):
        check_batch(["p1", "p2"], [lbl("p1")])
    with pytest.raises(ValueError):
        check_batch(["p1", "p2"], [lbl("p1"), lbl("p1")])                  # trùng, thiếu p2
    with pytest.raises(ValueError):
        check_batch(["p1"], [lbl("p1"), lbl("p9")])                         # thừa


def test_label_batch_thu_lai_khi_503_429_va_ket_qua_sai(tmp_path):
    batch = batch_of(tmp_path, ["p1", "p2"])
    client = FakeClient([err(503), err(429), None, [lbl("p1")], [lbl("p1"), lbl("p2")]])
    waits = []
    got = label_batch(client, batch, "m", sleep=waits.append)
    assert [r.pair_id for r in got] == ["p1", "p2"]
    assert client.calls == 5
    assert waits == [10, 20, 40, 80]                                        # chờ gấp đôi


def test_label_batch_dung_ngay_khi_loi_khong_tam(tmp_path):
    batch = batch_of(tmp_path, ["p1"])
    client = FakeClient([err(404), [lbl("p1")]])
    with pytest.raises(errors.ClientError):
        label_batch(client, batch, "m", sleep=lambda s: None)
    assert client.calls == 1


def test_label_batch_het_luot_thi_bao_loi(tmp_path):
    batch = batch_of(tmp_path, ["p1"])
    client = FakeClient([err(503)] * 3)
    with pytest.raises(errors.ServerError):
        label_batch(client, batch, "m", max_tries=3, sleep=lambda s: None)
    assert client.calls == 3


def test_label_batch_het_quota_ngay_thi_dung_ngay(tmp_path):
    batch = batch_of(tmp_path, ["p1"])
    body = {"error": {"code": 429, "message": "quota", "status": "RESOURCE_EXHAUSTED", "details": [
        {"violations": [{"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]}]}}
    client = FakeClient([errors.ClientError(429, body), [lbl("p1")]])
    with pytest.raises(SystemExit):
        label_batch(client, batch, "m", sleep=lambda s: None)
    assert client.calls == 1


def write_run(folder, run, labels):
    """labels: {pair_id: "0"/"1"/"?"} -> labeling/llm_run<run>.jsonl"""
    with open(folder / f"llm_run{run}.jsonl", "w", encoding="utf-8") as f:
        for pid, lab in labels.items():
            f.write(json.dumps({"pair_id": pid, "label": lab, "confidence": "high",
                                "reason": f"r{run} {pid}", "model": "m"}, ensure_ascii=False) + "\n")


def write_hand(folder, name, rows):
    """rows: [(pair_id, my_label, my_note)]"""
    pd.DataFrame(rows, columns=["pair_id", "my_label", "my_note"]).to_csv(
        folder / name, index=False, encoding="utf-8-sig")


def make_labeling(tmp_path, p3_label="0"):
    # p1: Gemini ổn định "1", không xem tay      -> lấy Gemini
    # p2: Gemini ổn định "0", người sửa thành "1" -> lấy người
    # p3: Gemini lệch 1/0 (unstable)              -> lấy người, chưa gán thì "?"
    # p4: spot-check, người gán mù "1"
    write(tmp_path, "labeler_1.csv", [row("p1"), row("p2")])
    write(tmp_path, "labeler_2.csv", [row("p3"), row("p4")])
    write_run(tmp_path, 1, {"p1": "1", "p2": "0", "p3": "1", "p4": "1"})
    write_run(tmp_path, 2, {"p1": "1", "p2": "0", "p3": "0", "p4": "1"})
    write_hand(tmp_path, "review.csv", [("p2", "1", "Gemini sai"), ("p3", p3_label, "")])
    write_hand(tmp_path, "review_blind.csv", [("p4", "1", "")])


def run_merge(folder, allow_empty=False):
    cmd_merge(argparse.Namespace(labels=folder, allow_empty=allow_empty))
    return pd.read_csv(folder / "labeler_final.csv", dtype=str, encoding="utf-8-sig").set_index("pair_id")


def test_merge_nhan_tay_thang_gemini(tmp_path):
    make_labeling(tmp_path)
    out = run_merge(tmp_path)
    assert len(out) == 4
    assert out["label"].to_dict() == {"p1": "1", "p2": "1", "p3": "0", "p4": "1"}
    assert out.loc["p1", "note"].startswith("gemini:")
    assert out.loc["p2", "note"] == "human: Gemini sai"


def test_merge_chuyen_file_goc_va_chay_lai_van_dung(tmp_path):
    make_labeling(tmp_path)
    first = run_merge(tmp_path)
    assert (tmp_path / "original" / "labeler_1.csv").exists()
    assert not (tmp_path / "labeler_1.csv").exists()
    assert load_pairs(tmp_path)["pair_id"].tolist() == ["p1", "p2", "p3", "p4"]   # vẫn đọc được sau khi chuyển
    second = run_merge(tmp_path)
    pd.testing.assert_frame_equal(first, second)


def test_merge_o_trong_thi_dung(tmp_path):
    make_labeling(tmp_path, p3_label="")
    with pytest.raises(SystemExit):
        run_merge(tmp_path)
    assert (tmp_path / "labeler_1.csv").exists()          # lỗi thì KHÔNG chuyển file


def test_merge_unstable_chua_gan_thi_la_dau_hoi(tmp_path):
    make_labeling(tmp_path, p3_label="")
    out = run_merge(tmp_path, allow_empty=True)
    assert out.loc["p3", "label"] == "?"


def test_merge_nhan_la_thi_dung(tmp_path):
    make_labeling(tmp_path, p3_label="l")                 # gõ nhầm chữ l thay số 1
    with pytest.raises(SystemExit):
        run_merge(tmp_path)


def test_wilson():
    lo, hi = wilson(66, 70)
    assert 0.85 < lo < 0.87 and 0.97 < hi < 0.98
    assert math.isnan(wilson(0, 0)[0])
