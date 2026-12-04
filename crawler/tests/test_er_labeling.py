"""Test đánh giá nhãn (jobs/er_labeling.py): tính lại luật từ product_master khi đổi luật sau khi đã gán nhãn."""

import argparse

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from common.entity_rules import CHECKS
from jobs.er_labeling import evaluate, recompute_rules


def master(tmp_path):
    rows = [
        # Apple Watch 42mm / 46mm: luật cũ ghép nhầm, ok_size phải loại
        ("tgdd:w42", "apple watch series 12 gps 42mm viền nhôm", "apple", None, None, 11_090_000.0),
        ("cps:w46", "apple watch series 12 gps 46mm viền nhôm dây silicone", "apple", None, None, 11_490_000.0),
        # cùng iPhone 15 128GB: ghép đúng
        ("tgdd:ip15", "iphone 15 128gb", "apple", None, 128, 19_990_000.0),
        ("cps:ip15", "apple iphone 15 128gb", "apple", None, 128, 19_490_000.0),
    ]
    table = pa.table({
        "product_key": [r[0] for r in rows], "name_clean": [r[1] for r in rows], "brand": [r[2] for r in rows],
        "ram_gb": pa.array([r[3] for r in rows], pa.int32()), "storage_gb": pa.array([r[4] for r in rows], pa.int32()),
        "price_median": [r[5] for r in rows],
    })
    gold = tmp_path / "gold"
    write_deltalake(str(gold / "product_master"), table)
    return gold


def key_df():
    # Cột luật "cũ" cố ý ghi sai hết (False): recompute_rules phải ghi đè, không dùng lại
    base = {"pair_id": ["p1", "p2"], "key_a": ["tgdd:w42", "tgdd:ip15"], "key_b": ["cps:w46", "cps:ip15"],
            "score": [0.94, 0.99], "stratum": ["matched [0.9, 0.95)", "matched [0.99, 1.0)"], "weight": [1.0, 1.0]}
    return pd.DataFrame(base | {c: [False, False] for c in CHECKS if c != "ok_size"} | {"matched": [False, False]})


def test_recompute_rules_them_luat_moi(tmp_path):
    out = recompute_rules(key_df(), master(tmp_path)).set_index("pair_id")
    assert set(CHECKS) <= set(out.columns)
    assert not out.loc["p1", "ok_size"] and not out.loc["p1", "matched"]     # khác cỡ mặt
    assert out.loc["p2", "matched"]                                           # cùng iPhone 15 128GB
    assert out.loc["p1", "weight"] == 1.0 and out.loc["p1", "stratum"].startswith("matched")   # giữ tầng, trọng số


def test_recompute_rules_thieu_san_pham(tmp_path):
    key = key_df()
    key.loc[0, "key_b"] = "cps:khong-co"
    with pytest.raises(SystemExit):
        recompute_rules(key, master(tmp_path))


def test_evaluate_thieu_cot_luat_moi_thi_bao(tmp_path):
    labels = tmp_path / "labeling"
    labels.mkdir()
    key_df().to_csv(labels / "pairs_key.csv", index=False)            # không có ok_size
    pd.DataFrame({"pair_id": ["p1", "p2"], "label": ["0", "1"]}).to_csv(labels / "labeler_final.csv", index=False)
    with pytest.raises(SystemExit, match="gold-root"):
        evaluate(argparse.Namespace(labels=labels, target_precision=0.9, gold_root=None))
    evaluate(argparse.Namespace(labels=labels, target_precision=0.9, gold_root=master(tmp_path)))
    assert (labels / "report.md").exists()
