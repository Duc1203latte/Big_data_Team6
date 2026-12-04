# Gán nhãn khớp sản phẩm (tuần 3, bước 2)

500 cặp sản phẩm ở hai sàn khác nhau, lấy mẫu phân tầng từ `er_candidates` (bản Gold dựng từ Silver 01–15/11/2026)
bằng `python -m jobs.er_labeling sample`. Mỗi người một file, khoảng 125 cặp riêng + 30 cặp chung cho cả nhóm
(để đo độ đồng thuận).

| File | Người gán |
| --- | --- |
| `labeler_1.csv` | Thành viên 1 |
| `labeler_2.csv` | Thành viên 2 |
| `labeler_3.csv` | Thành viên 3 |
| `labeler_4.csv` | Thành viên 4 |

**Không mở `pairs_key.csv`**: file này có điểm và kết quả của máy, xem trước sẽ bị ảnh hưởng khi gán.

## Cách gán

Mở file của mình bằng Excel/Numbers/Google Sheets, điền cột `label` cho từng dòng:

- `1`: **cùng một sản phẩm**: cùng hãng, cùng model, cùng đời, cùng dung lượng và RAM. Khác màu vẫn là `1`.
  Một bên không ghi dung lượng (fptshop hay bỏ) thì xem giá: giá gần nhau thì coi như cùng bản.
- `0`: khác sản phẩm (khác đời 15/16, khác bản Pro/Pro Max, khác dung lượng, phụ kiện với máy, khác hãng...).
- `?`: không chắc (ghi lý do vào cột `note`).

Không sửa cột khác, không xoá dòng. Lưu lại đúng tên file (CSV, UTF-8) rồi gửi lại hoặc commit.

## Tính kết quả (thành viên 2)

```bash
python -m jobs.er_labeling evaluate --labels labeling --target-precision 0.9
```

Ghi `labeling/report.md` (precision, recall theo ngưỡng, ngưỡng đề xuất, Cohen kappa) và `threshold_curve.csv`.
Sau đó chạy lại `entity_resolution` với `--threshold <ngưỡng đề xuất>` (và sửa ngưỡng mặc định trong DAG).

## Kết quả (03/12/2026)

Cách gán thực tế khác kế hoạch: Gemini gán 500 cặp (2 lần chạy), thành viên 2 xem tay 213 cặp
(`jobs/er_llm_label.py` lệnh `review`, `merge`). Nhãn cuối: `labeler_final.csv`; 4 file gốc trong `original/`.

Sau khi thêm luật cỡ mặt đồng hồ (`ok_size`) và hậu tố `f`, `edge`, `note`, đánh giá lại không cần gán thêm:

```bash
python -m jobs.er_labeling evaluate --labels labeling --target-precision 0.9 --gold-root datalake_local/gold
```

`--gold-root` tính lại mọi luật cho 500 cặp bằng code hiện tại (tầng, trọng số giữ nguyên).
Ngưỡng giữ **0,85**: precision 90,2%, recall 94,5%. Chi tiết và phương pháp: `report.md`.
