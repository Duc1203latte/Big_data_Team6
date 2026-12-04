"""Gán nhãn 500 cặp sản phẩm bằng Gemini, rồi chọn cặp để người xem lại tay.

Chạy từ thư mục crawler/ (đã source .venv/bin/activate và nạp .env):
    python -m jobs.er_llm_label pairs --labels labeling      # Bước 1: đọc 500 cặp, in thống kê
    python -m jobs.er_llm_label try --n 5                    # Bước 2: gửi thử vài cặp, xem Gemini trả gì
    python -m jobs.er_llm_label label --run 1                # Bước 3: gán 500 cặp -> labeling/llm_run1.jsonl
    python -m jobs.er_llm_label label --run 2                #         lần 2, đảo A/B   -> labeling/llm_run2.jsonl
    python -m jobs.er_llm_label review                       # Bước 4: chọn cặp xem tay -> review.csv, review_blind.csv
    python -m jobs.er_llm_label merge                        # Bước 5: gộp nhãn -> labeler_final.csv
"""

from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import pandas as pd
from pydantic import BaseModel, Field

import numpy as np


# Chỉ những cột này được gửi cho Gemini: không có label, note (nhãn người) hay score, matched (kết quả máy)
PAIR_COLS = ["pair_id", "platform_a", "name_a", "price_a", "platform_b", "name_b", "price_b"]
PRICE_COLS = ["price_a", "price_b"]


SEED = 20261202
SPOT_N = 70


MODEL = "gemini-3.8-flash"      # ghi tên model vào report.md (Bước 6)

# Luật gán: chép từ labeling/README.md, thêm các trường hợp hay gặp trong 500 cặp.
# Ví dụ tự đặt, KHÔNG lấy từ 500 cặp (để không lộ đáp án).
SYSTEM_PROMPT = """Bạn gán nhãn cặp sản phẩm điện tử từ hai sàn thương mại điện tử Việt Nam.
Mỗi cặp gồm sản phẩm A và B (tên, giá). Trả lời: A và B có phải CÙNG MỘT sản phẩm không.

label = "1" (cùng sản phẩm): cùng hãng, cùng model, cùng đời, cùng phiên bản, cùng dung lượng và RAM.
  - Khác màu vẫn là "1". Bỏ qua chữ quảng cáo: "chính hãng", "freeship", "VN/A", "trả góp 0%", tên shop.
  - Một bên KHÔNG GHI một thuộc tính (dung lượng, RAM, cỡ mặt đồng hồ...) thì không coi là khác: xem giá.
    Giá lệch dưới khoảng 15% thì "1" với confidence "medium"; lệch nhiều hơn thì "0" hoặc "?".
  - Đồng hồ: khác chất liệu dây vẫn là "1"; cả hai cùng ghi mà khác cỡ mặt (mm), hoặc GPS khác
    GPS + Cellular, thì "0".
  - Chỉ dựa vào chữ có trong tên và giá. Không tự thêm chi tiết mà tên không ghi.
label = "0" (khác sản phẩm):
  - Khác đời hoặc khác số model (iPhone 15 và 16, Galaxy A15 và A16, Flip 6 và Flip 7).
  - Khác phiên bản: thường/Plus/Pro/Pro Max/Ultra/FE/Lite/mini, Wifi và 5G/LTE, 4G và 5G.
  - Khác dung lượng hoặc RAM (128GB và 256GB, 8GB/256GB và 12GB/256GB).
  - Phụ kiện so với máy, hoặc phụ kiện khác hãng/khác loại (ốp lưng hãng X và hãng Y là "0").
  - Phụ kiện "dành cho" nhiều đời: chỉ "1" khi cùng hãng phụ kiện, cùng mã, cùng loại.
label = "?": tên quá thiếu thông tin để quyết định (ví dụ chỉ ghi "FLASH SALE").

confidence: "high" khi chắc chắn, "medium" khi phải đoán một chi tiết (thường là dung lượng theo giá),
"low" khi gần như đoán. reason: một câu ngắn tiếng Việt, nêu chi tiết quyết định.

Ví dụ:
A: iPhone 15 Pro 256GB  — giá: 25,99 triệu
B: Apple iPhone 15 Pro Max 256GB  — giá: 29,49 triệu
-> {"label": "0", "confidence": "high", "reason": "Pro khác Pro Max"}
A: Samsung Galaxy S24 8GB/256GB Xám  — giá: 18,99 triệu
B: Điện thoại Samsung Galaxy S24 256GB Tím - Hàng Chính Hãng  — giá: 18,49 triệu
-> {"label": "1", "confidence": "high", "reason": "cùng S24 256GB, chỉ khác màu"}
A: Ốp lưng silicon iPhone 15  — giá: 0,29 triệu
B: iPhone 15 128GB  — giá: 19,49 triệu
-> {"label": "0", "confidence": "high", "reason": "phụ kiện so với máy"}
A: iPhone 15  — giá: 19,90 triệu
B: Apple iPhone 15 128GB  — giá: 19,50 triệu
-> {"label": "1", "confidence": "medium", "reason": "A không ghi dung lượng, giá gần bản 128GB"}

Trả về đúng một phần tử cho mỗi pair_id được gửi, giữ nguyên pair_id."""


class PairLabel(BaseModel):
    pair_id: str
    label: Literal["1", "0", "?"]
    confidence: Literal["high", "medium", "low"]
    reason: str = Field(description="một câu ngắn tiếng Việt")


def fmt_price(v: float) -> str:
    """19990000.0 -> '19,99 triệu'; NaN -> 'không rõ giá' (không bao giờ ghi 0)."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "không rõ giá"
    return f"{v / 1e6:.2f}".replace(".", ",") + " triệu"


def format_pair(r: pd.Series) -> str:
    return (f"[{r['pair_id']}]\n"
            f"A ({r['platform_a']}): {r['name_a']}  — giá: {fmt_price(r['price_a'])}\n"
            f"B ({r['platform_b']}): {r['name_b']}  — giá: {fmt_price(r['price_b'])}")


def format_batch(batch: pd.DataFrame) -> str:
    body = "\n\n".join(format_pair(r) for _, r in batch.iterrows())
    return f"Gán nhãn {len(batch)} cặp sau:\n\n{body}"


def ask_gemini(client, batch: pd.DataFrame, model: str = MODEL) -> list[PairLabel]:
    from google.genai import types
    resp = client.models.generate_content(
        model=model,
        contents=format_batch(batch),
        config=types.GenerateContentConfig(
            system_instruction=SYSTEM_PROMPT,
            response_mime_type="application/json",
            response_schema=list[PairLabel],
        ),
    )
    if resp.parsed is None:
        raise ValueError(f"Gemini không trả JSON đúng schema: {resp.text[:300]!r}")
    return resp.parsed


def labeler_dir(folder: Path) -> Path:
    """Nơi chứa 4 file gốc labeler_1..4.csv: labeling/original/ sau khi merge, trước đó là labeling/."""
    orig = folder / "original"
    return orig if any(orig.glob("labeler_[0-9].csv")) else folder


def load_pairs(folder: Path) -> pd.DataFrame:
    """Đọc labeling/labeler_*.csv, bỏ trùng theo pair_id (30 cặp chung có ở cả 4 file).

    Không đọc pairs_key.csv. Giá trống giữ là NaN (không điền 0).
    """
    files = sorted(labeler_dir(folder).glob("labeler_[0-9].csv"))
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


# ---- Bước 3: gán cả 500 cặp theo lô, ghi dần ra .jsonl, chạy lại thì làm tiếp ----

RETRY_HTTP = {429, 500, 502, 503, 504}      # quota, lỗi tạm của server: chờ rồi thử lại


def swap_ab(df: pd.DataFrame) -> pd.DataFrame:
    """Đổi chỗ A và B (lần chạy 2): platform_a <-> platform_b, name_a <-> name_b, price_a <-> price_b."""
    out = df.copy()
    for col in ("platform", "name", "price"):
        out[f"{col}_a"], out[f"{col}_b"] = df[f"{col}_b"], df[f"{col}_a"]
    return out


def load_done(path: Path) -> set[str]:
    """pair_id đã có trong file kết quả (để chạy lại thì bỏ qua). Dòng hỏng (bị cắt khi dừng) thì bỏ."""
    if not path.exists():
        return set()
    done = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            done.add(json.loads(line)["pair_id"])
        except (json.JSONDecodeError, KeyError):
            continue
    return done


def check_batch(sent: list[str], got: list[PairLabel]) -> None:
    """Gemini phải trả đúng mỗi pair_id đã gửi một lần: không thiếu, không thừa, không trùng."""
    ids = [r.pair_id for r in got]
    if sorted(ids) != sorted(sent):
        missing = sorted(set(sent) - set(ids))
        extra = sorted(set(ids) - set(sent))
        dup = sorted({i for i in ids if ids.count(i) > 1})
        raise ValueError(f"pair_id không khớp: thiếu {missing}, thừa {extra}, trùng {dup}")


def is_daily_quota(e) -> bool:
    """429 do hết số request MỖI NGÀY (chờ vài phút vô ích), khác 429 do vượt số request mỗi phút."""
    return e.code == 429 and "PerDay" in json.dumps(e.details, default=str)


def label_batch(client, batch: pd.DataFrame, model: str, max_tries: int = 6, wait: float = 10.0,
                sleep=time.sleep) -> list[PairLabel]:
    """Gọi Gemini cho một lô, thử lại khi lỗi tạm (429, 5xx) hoặc kết quả sai (JSON hỏng, thiếu cặp).

    Thời gian chờ gấp đôi sau mỗi lần: 10, 20, 40, 80, 160 giây. Lỗi khác (key sai, model không có) thì dừng ngay.
    """
    from google.genai import errors
    sent = batch["pair_id"].tolist()
    for attempt in range(1, max_tries + 1):
        try:
            got = ask_gemini(client, batch, model)
            check_batch(sent, got)
            return got
        except errors.APIError as e:
            if is_daily_quota(e):
                raise SystemExit(f"Hết quota trong ngày của {model} (gói miễn phí). Kết quả đã lưu; "
                                 "chạy lại lệnh vào ngày mai hoặc đổi --model.") from e
            if e.code not in RETRY_HTTP or attempt == max_tries:
                raise
            why = f"HTTP {e.code}"
        except ValueError as e:                  # resp.parsed None hoặc check_batch báo sai
            if attempt == max_tries:
                raise
            why = str(e)[:120]
        delay = wait * 2 ** (attempt - 1)
        print(f"  lần {attempt} lỗi ({why}), chờ {delay:.0f} giây rồi thử lại")
        sleep(delay)
    raise AssertionError("không tới được đây")


def cmd_label(args: argparse.Namespace) -> None:
    from google import genai
    out = args.out or args.labels / f"llm_run{args.run}.jsonl"
    df = load_pairs(args.labels)
    swapped = args.run == 2
    if swapped:
        df = swap_ab(df).sample(frac=1, random_state=args.run)     # đảo A/B và đổi thứ tự cặp
    done = load_done(out)
    todo = df[~df["pair_id"].isin(done)]
    if args.limit:
        todo = todo.head(args.limit)
    print(f"{len(done)} cặp đã có trong {out}, còn {len(todo)} cặp; model {args.model}, lô {args.batch_size}")

    client = genai.Client()
    n_batches = math.ceil(len(todo) / args.batch_size)
    for i in range(n_batches):
        batch = todo.iloc[i * args.batch_size:(i + 1) * args.batch_size]
        got = label_batch(client, batch, args.model)
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with out.open("a", encoding="utf-8") as f:          # ghi ngay sau mỗi lô
            for r in got:
                rec = {**r.model_dump(), "run": args.run, "swapped": swapped, "model": args.model, "ts": now}
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        print(f"lô {i + 1}/{n_batches}: xong {len(got)} cặp")
        if i < n_batches - 1:
            time.sleep(args.pause)                          # giữ dưới giới hạn số request mỗi phút
    print(f"Tổng: {len(load_done(out))}/{len(df)} cặp trong {out}")


def cmd_try(args: argparse.Namespace) -> None:
    from google import genai
    df = load_pairs(args.labels)
    batch = df.sample(args.n, random_state=args.seed)
    print(format_batch(batch), "\n" + "-" * 60)
    for r in ask_gemini(genai.Client(), batch, args.model):
        print(f"{r.pair_id}  {r.label}  {r.confidence:<6}  {r.reason}")


def load_run(path: Path) -> pd.DataFrame:
    # Đọc bằng json thay vì pd.read_json để nhãn "0"/"1"/"?" luôn là chuỗi, không bị đổi kiểu
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    df = pd.DataFrame(rows)[["pair_id", "label", "confidence", "reason", "model"]]
    if df["pair_id"].duplicated().any():
        raise ValueError(f"{path.name}: pair_id bị trùng")
    return df

def join_runs(folder: Path) -> pd.DataFrame:
    r1 = load_run(folder / "llm_run1.jsonl").set_index("pair_id").add_suffix("_1")
    r2 = load_run(folder / "llm_run2.jsonl").set_index("pair_id").add_suffix("_2")
    both = r1.join(r2, how="inner").reset_index()
    if len(both) != len(r1) or len(both) != len(r2):
        raise ValueError("2 lần chạy không đủ cùng một tập pair_id")
    return both

def cmd_review(args: argparse.Namespace) -> None:
    pairs = load_pairs(args.labels)
    runs = join_runs(args.labels)
    key = pd.read_csv(args.labels / "pairs_key.csv", usecols=["pair_id", "matched"])
    df = pairs.merge(runs, on="pair_id").merge(key, on="pair_id")

    unstable = df["label_1"] != df["label_2"]
    unsure = (df[["confidence_1", "confidence_2"]].isin(["medium", "low"]).any(axis=1)
              | df[["label_1", "label_2"]].eq("?").any(axis=1))
    gemini_says_match = df["label_1"].map({"1": True, "0": False})
    disagree = ~unstable & (gemini_says_match != df["matched"].astype(bool))

    # Một cặp có thể dính nhiều cờ: cột group lấy cờ đầu tiên theo thứ tự ưu tiên, cột flags ghi đủ
    df["group"] = np.select([unstable, unsure, disagree],
                            ["unstable", "unsure", "disagree_machine"], default="")
    df["flags"] = [",".join(n for n, f in zip(("unstable", "unsure", "disagree_machine"), fs) if f)
                   for fs in zip(unstable, unsure, disagree)]

    pool = df[df["group"] == ""]
    spot = pool.sample(n=min(args.spot, len(pool)), random_state=SEED)
    flagged = df[df["group"] != ""]

    side = ["platform_a", "name_a", "price_a", "platform_b", "name_b", "price_b"]
    gem = ["label_1", "confidence_1", "reason_1", "label_2", "confidence_2", "reason_2"]

    review = flagged[["pair_id", "group", "flags", *side, *gem]].copy()
    review["my_label"], review["my_note"] = "", ""
    review.sort_values(["group", "pair_id"]).to_csv(
        args.labels / "review.csv", index=False, encoding="utf-8-sig")

    # File mù: KHÔNG có nhãn Gemini, KHÔNG có matched/score, thứ tự xáo trộn
    blind = spot[["pair_id", *side]].copy()
    blind["my_label"], blind["my_note"] = "", ""
    blind.to_csv(args.labels / "review_blind.csv", index=False, encoding="utf-8-sig")

    print(flagged["group"].value_counts().to_string())
    print(f"spot_check: {len(blind)} / {len(pool)} cặp ổn định")
    print(f"Tổng cần xem tay: {len(review) + len(blind)}")


# ---- Bước 5: gộp nhãn tay + nhãn Gemini thành labeling/labeler_final.csv ----

def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """Khoảng tin cậy 95% cho tỉ lệ k/n. Ổn hơn p ± 2SE khi p gần 1 và n nhỏ (70 cặp)."""
    if n == 0:
        return float("nan"), float("nan")
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (c - h) / d, (c + h) / d


def read_hand(path: Path) -> pd.DataFrame:
    """Đọc file người gán (review.csv / review_blind.csv), chỉ lấy pair_id, my_label, my_note."""
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    missing = {"pair_id", "my_label", "my_note"} - set(df.columns)
    if missing:
        raise SystemExit(f"{path.name}: thiếu cột {sorted(missing)}")
    df["my_label"] = df["my_label"].str.strip()
    df["my_note"] = df["my_note"].str.strip()
    bad = df[~df["my_label"].isin(["", "0", "1", "?"])]
    if len(bad):
        raise SystemExit(f"{path.name}: my_label lạ ở {bad['pair_id'].tolist()[:10]}")
    return df[["pair_id", "my_label", "my_note"]]


def cmd_merge(args: argparse.Namespace) -> None:
    folder = args.labels
    src = labeler_dir(folder)
    pairs = load_pairs(folder)
    runs = join_runs(folder)
    # Nhãn Gemini chỉ dùng khi 2 lần chạy giống nhau; khác nhau thì "?"
    runs["gemini"] = np.where(runs["label_1"] == runs["label_2"], runs["label_1"], "?")

    hand = pd.concat([read_hand(folder / "review.csv").assign(source="review"),
                      read_hand(folder / "review_blind.csv").assign(source="blind")], ignore_index=True)
    if hand["pair_id"].duplicated().any():
        raise SystemExit(f"Cặp nằm ở cả 2 file: {hand.loc[hand['pair_id'].duplicated(), 'pair_id'].tolist()[:10]}")
    unknown = set(hand["pair_id"]) - set(pairs["pair_id"])
    if unknown:
        raise SystemExit(f"pair_id không có trong 500 cặp: {sorted(unknown)[:10]}")
    todo = int((hand["my_label"] == "").sum())
    if todo and not args.allow_empty:
        raise SystemExit(f"Còn {todo} cặp chưa điền my_label (thêm --allow-empty nếu cố ý)")

    df = (pairs[["pair_id"]]
          .merge(runs[["pair_id", "gemini", "reason_1"]], on="pair_id", how="left", validate="1:1")
          .merge(hand, on="pair_id", how="left", validate="1:1"))
    if df["gemini"].isna().any():
        raise SystemExit("Có cặp không có nhãn Gemini")
    human = df["my_label"].fillna("") != ""
    df["label"] = np.where(human, df["my_label"], df["gemini"])
    df["note"] = np.where(human, "human: " + df["my_note"].fillna(""), "gemini: " + df["reason_1"])

    # Tỉ lệ Gemini đúng trên spot-check (cặp ổn định, người gán mù)
    sc = df[(df["source"] == "blind") & df["my_label"].isin(["0", "1"])]
    k, n = int((sc["my_label"] == sc["gemini"]).sum()), len(sc)
    lo, hi = wilson(k, n)
    rv = df[df["source"] == "review"]
    print(f"Spot-check: Gemini đúng {k}/{n}" + (f" = {k / n:.1%} (95%: {lo:.1%}–{hi:.1%})" if n else ""))
    print(f"review.csv: người sửa nhãn Gemini ở {int((rv['my_label'] != rv['gemini']).sum())}/{len(rv)} cặp "
          f"(tính cả cặp unstable, nơi nhãn Gemini là '?')")
    print(f"Nguồn nhãn: {int(human.sum())} người, {int((~human).sum())} Gemini; "
          f"nhãn cuối: {df['label'].value_counts().to_dict()}")
    if n and k / n < 0.9:
        print("⚠ Dưới 90%: nên xem tay thêm trước khi chạy evaluate")

    # Chuyển 4 file gốc (chỉ lần đầu) rồi mới ghi file cuối
    if src == folder:
        (folder / "original").mkdir(exist_ok=True)
        for f in sorted(folder.glob("labeler_[0-9].csv")):
            f.rename(folder / "original" / f.name)
    out = folder / "labeler_final.csv"
    df[["pair_id", "label", "note"]].to_csv(out, index=False, encoding="utf-8-sig")
    print(f"-> {out} ({len(df)} cặp)")


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("pairs", help="đọc 500 cặp từ labeling/, in thống kê")
    p.add_argument("--labels", type=Path, default=Path("labeling"))
    p.set_defaults(func=cmd_pairs)
    t = sub.add_parser("try", help="gửi thử vài cặp ngẫu nhiên cho Gemini, in prompt và kết quả")
    t.add_argument("--labels", type=Path, default=Path("labeling"))
    t.add_argument("--n", type=int, default=5)
    t.add_argument("--seed", type=int, default=0)
    t.add_argument("--model", default=MODEL)
    t.set_defaults(func=cmd_try)
    lb = sub.add_parser("label", help="gán cả 500 cặp bằng Gemini, ghi dần ra labeling/llm_run<N>.jsonl")
    lb.add_argument("--labels", type=Path, default=Path("labeling"))
    lb.add_argument("--run", type=int, choices=[1, 2], required=True, help="2 = đảo A/B và thứ tự cặp")
    lb.add_argument("--out", type=Path, default=None, help="mặc định labeling/llm_run<N>.jsonl")
    lb.add_argument("--model", default=MODEL)
    lb.add_argument("--batch-size", type=int, default=20)
    lb.add_argument("--pause", type=float, default=5.0, help="giây nghỉ giữa hai lô")
    lb.add_argument("--limit", type=int, default=None, help="chỉ làm N cặp (chạy thử)")
    lb.set_defaults(func=cmd_label)
    r = sub.add_parser("review", help="chọn cặp cần xem tay -> review.csv, review_blind.csv")
    r.add_argument("--labels", type=Path, default=Path("labeling"))
    r.add_argument("--spot", type=int, default=SPOT_N)
    r.set_defaults(func=cmd_review)
    m = sub.add_parser("merge", help="gộp nhãn tay + Gemini -> labeling/labeler_final.csv")
    m.add_argument("--labels", type=Path, default=Path("labeling"))
    m.add_argument("--allow-empty", action="store_true", help="cho chạy khi còn ô my_label trống")
    m.set_defaults(func=cmd_merge)
    args = ap.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
