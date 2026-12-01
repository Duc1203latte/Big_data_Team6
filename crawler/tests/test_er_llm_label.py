import math

import pandas as pd
import pytest

from jobs.er_llm_label import PAIR_COLS, load_pairs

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
