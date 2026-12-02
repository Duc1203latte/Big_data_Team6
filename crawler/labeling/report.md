# Kết quả gán nhãn khớp sản phẩm

- Số cặp có nhãn dùng được: 500 (bỏ cặp '?', ô trống, hoà phiếu)
- Tỉ lệ cặp đúng trong mẫu (chưa trọng số): 39.8%
- Độ đồng thuận giữa người gán (Cohen kappa, trung bình các đôi): chưa đủ cặp chung

## Precision, recall theo ngưỡng (đã trọng số theo tầng, các luật khác giữ nguyên)

| threshold | precision | recall | f1 | pairs_predicted |
| --- | --- | --- | --- | --- |
| 0.800 | 0.704 | 0.945 | 0.807 | 251 |
| 0.810 | 0.704 | 0.945 | 0.807 | 251 |
| 0.820 | 0.833 | 0.945 | 0.886 | 250 |
| 0.830 | 0.833 | 0.945 | 0.886 | 250 |
| 0.840 | 0.833 | 0.945 | 0.886 | 250 |
| 0.850 | 0.833 | 0.945 | 0.886 | 250 |
| 0.860 | 0.842 | 0.943 | 0.890 | 244 |
| 0.870 | 0.846 | 0.930 | 0.886 | 236 |
| 0.880 | 0.844 | 0.906 | 0.874 | 225 |
| 0.890 | 0.847 | 0.899 | 0.872 | 220 |
| 0.900 | 0.851 | 0.886 | 0.869 | 212 |
| 0.910 | 0.857 | 0.878 | 0.868 | 208 |
| 0.920 | 0.859 | 0.847 | 0.853 | 198 |
| 0.930 | 0.877 | 0.819 | 0.847 | 185 |
| 0.940 | 0.897 | 0.796 | 0.843 | 173 |
| 0.950 | 0.935 | 0.748 | 0.831 | 151 |
| 0.960 | 0.948 | 0.678 | 0.790 | 128 |
| 0.970 | 0.960 | 0.630 | 0.760 | 112 |
| 0.980 | 0.970 | 0.600 | 0.741 | 102 |
| 0.990 | 0.968 | 0.574 | 0.721 | 95 |
| 1.000 | 0.967 | 0.368 | 0.533 | 61 |

## Ngưỡng đề xuất

Ngưỡng **0.95**: precision 93.5%, recall 74.8% (recall cao nhất trong các ngưỡng đạt precision >= 90%).

## Cặp đúng (nhãn 1) mà máy loại, theo luật gây loại

ok_score: 0, ok_brand: 0, ok_storage: 1, ok_ram: 0, ok_variant: 0, ok_model: 0, ok_chip: 0, ok_price: 0

Recall tính trên các cặp ứng viên Qdrant tìm ra (top-k), không phải mọi cặp có thể có.