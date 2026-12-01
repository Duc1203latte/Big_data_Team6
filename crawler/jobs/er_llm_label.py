"""Gán nhãn 500 cặp sản phẩm bằng Gemini, rồi chọn cặp để người xem lại tay.

Chạy từ thư mục crawler/ (đã source .venv/bin/activate và nạp .env):
    python -m jobs.er_llm_label pairs --labels labeling      # Bước 1: đọc 500 cặp, in thống kê
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

# Chỉ những cột này được gửi cho Gemini: không có label, note (nhãn người) hay score, matched (kết quả máy)
PAIR_COLS = ["pair_id", "platform_a", "name_a", "price_a", "platform_b", "name_b", "price_b"]
PRICE_COLS = ["price_a", "price_b"]


def load_pairs(folder: Path) -> pd.DataFrame:
    """Đọc labeling/labeler_*.csv, bỏ trùng theo pair_id (30 cặp chung có ở cả 4 file).

    Không đọc pairs_key.csv. Giá trống giữ là NaN (không điền 0).
    """
    files = sorted(folder.glob("labeler_*.csv"))
    if not files:
        raise SystemExit(f"no labeler_*.csv in {folder}")

    frames = [pd.read_csv(f, encoding="utf-8-sig", dtype=str)[PAIR_COLS] for f in files]
    df = pd.concat(frames, ignore_index=True)

    # Cùng pair_id phải cùng nội dung ở mọi file; lệch thì dừng thay vì giữ đại một bản
    n_versions = df.drop_duplicates().groupby("pair_id").size()
    bad = n_versions[n_versions > 1].index.tolist()
    if bad:
        raise ValueError(f"pair_id có nội dung khác nhau giữa các file: {bad[:10]}")

    df = df.drop_duplicates(subset="pair_id")
    for c in PRICE_COLS:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df.sort_values("pair_id").reset_index(drop=True)


def cmd_pairs(args: argparse.Namespace) -> None:
    df = load_pairs(args.labels)
    print(f"Số cặp: {len(df)}")
    print("Ô giá trống:", {c: int(df[c].isna().sum()) for c in PRICE_COLS})
    print("platform_a:", df["platform_a"].value_counts().to_dict())
    print("platform_b:", df["platform_b"].value_counts().to_dict())
    print(df.head(3).to_string(index=False))


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("pairs", help="đọc 500 cặp từ labeling/, in thống kê")
    p.add_argument("--labels", type=Path, default=Path("labeling"))
    p.set_defaults(func=cmd_pairs)
    args = ap.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
