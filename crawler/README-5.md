# Tuần 5 — Serving (ClickHouse) + Grafana + Kiểm tra dữ liệu

Phần việc của thành viên 4: dựng view `price_serving` gộp batch với speed layer, làm dashboard Grafana và chạy đối soát chất lượng dữ liệu trên bản snapshot ngày `05/12/2026`.

## 1. File đã thêm / sửa

- `infra/clickhouse/init/03_serving.sql`: tạo view `bigdata.price_serving` nối `price_batch_daily` (`date < cutoff`) với `price_realtime` (`event_time >= cutoff`, bỏ `ingest_source = 'test'`).
- `infra/docker-compose.yml`: thêm service `grafana` (cổng `3000`, kèm plugin ClickHouse) vào profile `serving`.
- `infra/grafana/provisioning/`: cấu hình datasource ClickHouse, provider `dashboards.yml` và 3 dashboard JSON xuất sẵn (`ag79ryi9lw2yob.json`, `dg79s9gp9olj4a.json`, `dg79ss4f779q8d.json`).

## 2. Cách bật trên máy chính

Sau khi `git pull`, chạy lệnh sau trong thư mục `crawler/infra`:

    docker compose --profile serving up -d

Mở `http://localhost:3000` (user/pass mặc định: `admin` / `admin`), datasource và 3 trang dashboard tự nạp sẵn:
1. **Tổng quan thị trường**: số SKU theo dõi, lượng event theo giờ, giá trung vị theo sàn/danh mục, % chênh lệch giá giữa các sàn (`daily_price_spread`, lọc `n_platforms >= 2`).
2. **Cảnh báo giá bất thường**: tỉ lệ `confirmed`, phân bố trạng thái, phân bố theo sàn + luật, bảng 50 cảnh báo mới nhất (đã đổi sang giờ VN).
3. **Sức khoẻ hệ thống**: event/phút, độ trễ `p50` và `p95`, tổng event thực tế (`ingest_source != 'test'`).

*(Trang "Shop và đánh giá" bỏ qua vì bảng ClickHouse hiện chưa có dữ liệu seller/rating chi tiết).*

## 3. Kết quả kiểm tra dữ liệu (snapshot 05/12/2026)

- **Kiểm tra trùng view `price_serving`**: 0 dòng trùng khoá `(date, platform, product_key, sku_id)` ở ngày chuyển giao `05/12/2026` (batch 359.699 dòng, realtime 5.386 dòng).
- **Khoảng trống crawl (35 ngày, 01/11 – 05/12/2026)**: CellphoneS và Hoàng Hà đủ 35/35 ngày; Tiki, FPT Shop và TGDD có 34/35 ngày (bắt đầu từ `02/11/2026`). Các ngày thiếu giữ nguyên `NULL` chứ không điền giá cũ.
- **Đối soát `price_alerts` (bỏ `test`)**: tổng 270 cảnh báo — 158 `confirmed` (58,52%), 112 `new` (41,48%), chưa có `false_positive`. Độ trễ xử lý từ lúc crawl tới khi ra cảnh báo: `p50 = 7,86s`, `p95 = 12,00s`.
- **Ghép `master_id`**: phủ 12.480 / 12.491 sản phẩm (98,94% – 99,97% tuỳ sàn). Có 590 mã bán trên từ 2 đến 5 sàn, chênh lệch giá trung bình giữa sàn rẻ nhất và đắt nhất khoảng 7% – 11,8%. Độ chính xác ghép cặp chi tiết xem trong `labeling/report.md` (ngưỡng `0.85`: precision `90.2%`, recall `94.5%`).
- **Chưa làm được**: test tải `jobs.replay_producer` và số liệu `dq_flags` / dung lượng HDFS do cần chạy trực tiếp trên cụm máy chính.
