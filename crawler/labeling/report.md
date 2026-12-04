# Kết quả gán nhãn khớp sản phẩm

- Số cặp có nhãn dùng được: 500 (bỏ cặp '?', ô trống, hoà phiếu)
- Tỉ lệ cặp đúng trong mẫu (chưa trọng số): 39.8%
- Độ đồng thuận giữa người gán (Cohen kappa, trung bình các đôi): chưa đủ cặp chung

## Precision, recall theo ngưỡng (đã trọng số theo tầng, các luật khác giữ nguyên)

| threshold | precision | recall | f1 | pairs_predicted |
| --- | --- | --- | --- | --- |
| 0.800 | 0.752 | 0.945 | 0.837 | 229 |
| 0.810 | 0.752 | 0.945 | 0.837 | 229 |
| 0.820 | 0.902 | 0.945 | 0.923 | 228 |
| 0.830 | 0.902 | 0.945 | 0.923 | 228 |
| 0.840 | 0.902 | 0.945 | 0.923 | 228 |
| 0.850 | 0.902 | 0.945 | 0.923 | 228 |
| 0.860 | 0.912 | 0.943 | 0.927 | 222 |
| 0.870 | 0.918 | 0.930 | 0.924 | 214 |
| 0.880 | 0.918 | 0.906 | 0.912 | 203 |
| 0.890 | 0.922 | 0.899 | 0.910 | 198 |
| 0.900 | 0.928 | 0.886 | 0.907 | 190 |
| 0.910 | 0.931 | 0.878 | 0.904 | 187 |
| 0.920 | 0.929 | 0.847 | 0.886 | 179 |
| 0.930 | 0.935 | 0.819 | 0.873 | 170 |
| 0.940 | 0.942 | 0.796 | 0.863 | 162 |
| 0.950 | 0.953 | 0.748 | 0.838 | 147 |
| 0.960 | 0.953 | 0.678 | 0.792 | 127 |
| 0.970 | 0.960 | 0.630 | 0.760 | 112 |
| 0.980 | 0.970 | 0.600 | 0.741 | 102 |
| 0.990 | 0.968 | 0.574 | 0.721 | 95 |
| 1.000 | 0.967 | 0.368 | 0.533 | 61 |

## Ngưỡng đề xuất

Ngưỡng **0.85**: precision 90.2%, recall 94.5% (recall cao nhất trong các ngưỡng đạt precision >= 90%).

## Cặp đúng (nhãn 1) mà máy loại, theo luật gây loại

ok_score: 0, ok_brand: 0, ok_storage: 1, ok_ram: 0, ok_variant: 0, ok_model: 0, ok_chip: 0, ok_price: 0, ok_size: 0

Recall tính trên các cặp ứng viên Qdrant tìm ra (top-k), không phải mọi cặp có thể có.
## Cải thiện luật sau khi gán nhãn (03/12/2026)

Các cặp máy ghép nhầm ở ngưỡng 0,85 chủ yếu là Apple Watch khác cỡ mặt (40/44mm, 42/46mm) và một số
model khác hậu tố (OPPO Reno15 F / Reno15, Galaxy S25 Edge / S25, Redmi Note 17 / Redmi 17). Đã thêm:

- `ok_size` (`common/entity_rules.py`): cả hai tên ghi cỡ mặt 38-49mm thì phải có cỡ chung; cỡ mặt cũng
  là thuộc tính phải thống nhất trong cụm (chặn bắc cầu 42mm - không ghi cỡ - 46mm).
- Hậu tố `f`, `edge`, `note` trong `VARIANT_WORDS` (`common/product_text.py`).

Đánh giá lại trên cùng 500 cặp và nhãn (`evaluate --gold-root`, tính lại luật, giữ tầng và trọng số):

| Luật | Ngưỡng | Precision | Recall |
| --- | --- | --- | --- |
| Luật cũ | 0,85 | 83,3% | 94,5% |
| Luật cũ | 0,95 (cách chỉ đổi ngưỡng) | 93,5% | 74,8% |
| + `ok_size` | 0,85 | 88,8% | 94,5% |
| + `ok_size` + hậu tố `f`, `edge`, `note` | **0,85 (giữ nguyên)** | **90,2%** | **94,5%** |

Không cặp đúng (nhãn 1) nào trong mẫu bị luật mới loại. Phần tính lại luật đã được đối chiếu: với 8 luật cũ,
kết quả khớp 100% cột đã lưu trong `pairs_key.csv`. Từ 0,82 đến 0,85 số đo như nhau, chọn 0,85 (an toàn hơn).
Lỗi còn lại: khác tên model cùng hãng (loa Marshall Stockwell / Acton, JBL Clip / Go), một bên không ghi dung
lượng mà giá lệch 10-15%, AirPods sạc có dây / không dây.

## Phương pháp gán nhãn (khác kế hoạch)

Kế hoạch: 4 thành viên gán tay ~125 cặp mỗi người, 30 cặp chung để đo kappa.
Thực tế: gán bằng LLM, người xem lại có chọn lọc (`jobs/er_llm_label.py`).

- Model gemini-3.5-flash-lite, 2 lần chạy (lần 2 đảo A/B và thứ tự cặp). Hai lần khác nhãn: 24/500 cặp.
- Thành viên 2 xem tay 213 cặp: unstable 24, unsure 73 (Gemini trả medium), disagree_machine 46
  (Gemini khác kết quả máy), spot-check mù 70 cặp ngẫu nhiên trong 357 cặp không bị gắn cờ.
- Spot-check mù: nhãn người và Gemini lệch 4/70 (Gemini đúng 94,3%, KTC 95%: 86,2-97,8%).
  Đối chiếu lại: cả 4 cặp lệch đều do người gán nhầm (khác dung lượng, giá lệch).
- Nhãn cuối (`labeler_final.csv`): 213 cặp người gán, 287 cặp Gemini; 0 cặp '?'.
- Định nghĩa "cùng sản phẩm": cùng model, dung lượng, RAM; đồng hồ cùng cỡ mặt, bản kết nối, chất liệu viền.
  Khác màu hoặc khác dây vẫn là cùng sản phẩm. Gemini không theo hẳn luật dây (vài cặp chỉ khác dây bị
  gán 0); đã sửa tay 11 cặp như vậy và 1 cặp khác model (p0471).

Hạn chế:
- Chỉ một người xem tay nên không đo được độ đồng thuận giữa người gán (không có kappa).
- Recall ước lượng từ rất ít cặp dương ở các tầng bị máy loại (trọng số 50-350 mỗi cặp): đổi nhãn một cặp
  có thể làm recall lệch hơn 20 điểm, nên 94,5% có sai số lớn.
- Luật mới được chọn sau khi xem chính 500 cặp này, nên precision 90,2% có thể hơi lạc quan; cần mẫu mới
  để kiểm tra độc lập.
