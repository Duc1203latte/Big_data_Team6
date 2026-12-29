# Tuần 5 — Serving (ClickHouse) + Grafana + Kiểm tra dữ liệu

Phần việc của thành viên 4: dựng view `price_serving` gộp batch với speed layer, làm dashboard Grafana và đối soát
chất lượng dữ liệu. Dashboard làm lại ngày 26/12; số liệu kiểm tra ở mục 3 là snapshot ngày 26/12/2026.

## 1. File đã thêm / sửa

- `infra/clickhouse/init/03_serving.sql`: view `bigdata.price_serving` nối `price_batch_daily` (`date < cutoff`) với
  `price_realtime` (`event_time >= cutoff`, bỏ `ingest_source = 'test'`). Đây là chỗ gộp batch view và real-time view
  của Lambda.
- `infra/docker-compose.yml`: service `grafana` (cổng `3000`, plugin ClickHouse) trong profile `serving`.
- `infra/grafana/provisioning/`: datasource ClickHouse, provider `dashboards.yml`, 4 dashboard JSON.
- `infra/grafana/gen_dashboards.py`: sinh 4 file JSON trên. **Sửa dashboard thì sửa script này** rồi chạy
  `python3 infra/grafana/gen_dashboards.py`; Grafana tự nạp lại sau khoảng 20 giây (F5). Không sửa JSON bằng tay.

## 2. Cách bật trên máy chính

Trong thư mục `crawler/infra`:

    docker compose --profile serving up -d

ClickHouse chỉ chạy các file `init/` khi volume còn trống. Máy đã có dữ liệu thì tạo view bằng tay một lần:

    docker exec -i clickhouse clickhouse-client --multiquery < clickhouse/init/03_serving.sql

Mở http://localhost:3000, tài khoản `admin`. Mật khẩu lần đầu là `admin` (hoặc `GRAFANA_ADMIN_PASSWORD` trong
`infra/.env`), Grafana bắt đổi ngay. Bốn trang, nối với nhau bằng nút ở đầu trang, giữ nguyên khoảng thời gian:

1. **Tổng quan thị trường** (mặc định từ 01/11): số sản phẩm, số sản phẩm bán ở ≥ 2 sàn, cảnh báo, chênh giá trung
   bình; top 20 sản phẩm chênh giá giữa các sàn; chênh giá theo ngày; giá trung vị và số sản phẩm theo danh mục, sàn.
2. **So giá một sản phẩm** (mặc định từ 01/11): gõ tên, chọn sản phẩm đã ghép; giá từng sàn theo ngày, mỗi sàn đắt
   hơn sàn rẻ nhất bao nhiêu %, giá từng lần crawl, cảnh báo của sản phẩm. Bấm tên sản phẩm ở các bảng trang 1, 3 để
   mở trang này.
3. **Cảnh báo và biến động giá** (mặc định từ 01/12): số cảnh báo theo trạng thái đối soát, theo ngày, sàn, luật;
   bảng chi tiết; 20 sản phẩm giảm và tăng giá mạnh nhất.
4. **Sức khoẻ hệ thống** (mặc định 24 giờ): sự kiện mỗi giờ, độ trễ p50/p95, phút kể từ sự kiện cuối, batch dựng tới
   ngày nào, độ tươi dữ liệu từng sàn.

Bộ lọc: sàn, danh mục, thương hiệu; trang 1 và 3 có thêm *Giá sản phẩm* (mặc định từ 1 triệu, vì phụ kiện vài trăm
nghìn chiếm 2/3 số sản phẩm và có % chênh rất cao). Dữ liệu batch tới ngày `serving_cutoff`, sau đó lấy từ speed
layer; Grafana tự tải lại mỗi phút. Biểu đồ để trống những ngày máy tắt, không nối qua.

Trang *Shop và đánh giá* bỏ: chưa có dữ liệu shop, nội dung đánh giá (README gốc mục 2).

## 3. Kết quả kiểm tra dữ liệu (snapshot 26/12/2026)

Silver lấy từ bản `exports/silver_20261226` (dữ liệu 01/11 – 21/12 UTC), các bảng khác đọc trực tiếp trên máy chính.

**Silver khớp `landing/`.** 40/40 ngày có dữ liệu, so từng ngày và từng sàn, số `event_id` khác nhau trong `landing/`
bằng đúng số dòng Silver: 7.879.822 sự kiện giá (landing có 7.880.021 dòng, 199 dòng trùng `event_id` do crawler gửi
lại, đã bỏ), 23.760 sự kiện sản phẩm. Silver không có `event_id` trùng. Quarantine: 0 dòng (`/datalake/quarantine`
trống). Hai lần cụm tắt quá 3 ngày (08/12, 21/12), Kafka xoá 60 và 160 message Bronze chưa đọc; đã gửi lại từ
`landing/`, nên vẫn khớp.

**Cờ chất lượng (`dq_flags`)** theo sàn, 01/11 – 21/12:

| Sàn | Sự kiện giá | Sản phẩm | SKU | Ngày có dữ liệu | Có cờ | `MISSING_PRICE` | `ZERO_PRICE` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Tiki | 3.348.756 | 7.928 | 9.200 | 39 | 0,00% | 0 | 0 |
| Hoàng Hà | 2.888.029 | 2.577 | 3.651 | 40 | 0,74% | 21.229 | 0 |
| TGDD | 836.089 | 681 | 1.597 | 39 | 0,42% | 3.515 | 34 |
| FPT Shop | 564.038 | 1.358 | 2.787 | 39 | 0,16% | 0 | 908 |
| CellphoneS | 242.910 | 313 | 313 | 40 | 3,10% | 3.743 | 3.780 |
| **Tổng** | **7.879.822** | **12.857** | **17.548** | | **0,42%** | 28.487 | 4.722 |

`MISSING_PRICE`: sản phẩm "Liên hệ" hoặc chưa có giá; `ZERO_PRICE`: sàn ghi giá 0. Cả hai giữ lại với
`price_current = null`, không vào quarantine. `ingest_source`: 1.995.346 `replay` (nạp lại từ `landing/` trước
09/11), 5.884.476 `live`. Silver product: 47% sự kiện sản phẩm không có điểm đánh giá (`rating_avg` null), 33 thiếu thương
hiệu, 19 thiếu danh mục.

**Khoảng trống crawl** (giờ VN): Tiki, TGDD, FPT Shop bắt đầu từ 02/11; Tiki bị chặn 14–15/11 (~40 giờ); cả hệ thống
03/12 09:12 – 04/12 15:58, 08/12 12:50 – 20/12 23:05, 21/12 11:03 – 26/12 10:42 (máy tắt). `crawl_full` (trang chi
tiết, `raw.product`) không chạy từ 08/12 tới 26/12. Bảng `crawl_runs`: 5.618 lượt `crawl_hot` thành công, 48 lỗi
(sàn chặn hoặc không có dữ liệu, 3 của Lazada), 51 bị dừng do máy tắt; Lazada luôn bị chặn nên đã bỏ.

**Speed layer khớp batch.** Số sự kiện hợp lệ (không có cờ) trong Silver bằng đúng số sự kiện trong `price_realtime`
ở mọi ngày speed layer chạy trọn: 05/12 261.673, 06/12 216.331, 07/12 81.190, 20/12 5.654, 21/12 9.186; 04/12 từ lúc
bật (10:57 UTC) 149.272. Ngày 08/12 speed layer thiếu đúng 60 sự kiện, là 60 message gửi lại muộn ở trên: cũ hơn
watermark 10 phút nên speed layer bỏ qua theo thiết kế, batch vẫn có. View `price_serving`: 0 dòng trùng khoá
`(date, platform, product_key, sku_id)` trên toàn bộ dữ liệu.

**Độ trễ** (805 nghìn sự kiện, 04/12 – 26/12): từ lúc crawler lấy giá tới lúc ghi vào ClickHouse p50 8,1 giây, p95 11,9
giây, p99 12,3 giây. 1,61% sự kiện vi phạm ít nhất một luật.

**Đối soát cảnh báo** (`price_alerts`, bỏ `test`, 04/12 – 26/12):

| Sàn | Cảnh báo | Đã xác nhận | Báo nhầm | Chờ đối soát | Tỉ lệ xác nhận |
| --- | ---: | ---: | ---: | ---: | ---: |
| Tiki | 454 | 346 | 63 | 45 | 84,6% |
| FPT Shop | 255 | 197 | 22 | 36 | 90,0% |
| Hoàng Hà | 158 | 122 | 9 | 27 | 93,1% |
| TGDD | 50 | 38 | 9 | 3 | 80,9% |
| CellphoneS | 4 | 2 | 0 | 2 | 100% |
| **Tổng** | **921** | **705** | **103** | **113** | **87,3%** |

Tỉ lệ xác nhận = đã xác nhận / đã đối soát. Theo luật (một cảnh báo có thể vi phạm nhiều luật): tăng bất thường 527
(xác nhận 395, báo nhầm 79), giảm bất thường 367 (290 / 19), rẻ hơn sàn khác 25 (19 / 5), khuyến mãi ảo 12 (8 / 0).
113 cảnh báo chờ đối soát đều của ngày 26/12, sẽ được chấm ở lần chạy đêm sau.

**Ghép sản phẩm giữa sàn:** `product_master` 12.857 sản phẩm; 473 sản phẩm có giá ở từ 2 sàn trở lên (137 ở từ 3 sàn).
Trên 500 cặp đã gán nhãn tay, ngưỡng 0,85: precision 90,2%, recall 94,5% (`labeling/report.md`).

**Dung lượng:** HDFS dùng 4,1 GB (đã tính 2 bản sao): Bronze 1,1 GB (4.489 file) + bản gộp 101 MB, Silver 788 MB, Gold
32 MB. ClickHouse: `price_batch_daily` 410.026 dòng (41 MB), `price_realtime` 805.544 dòng (40 MB). Redis 482 khoá
`price:last`. `landing/` 6,2 GB.

Số liệu chốt cho báo cáo (01/11 – hết 28/12/2026, lần chạy đêm 29/12) ở README gốc mục 3; cách kiểm tra như trên, kết
quả vẫn khớp: 43/43 ngày Silver khớp `landing/` (8.538.074 sự kiện giá, 243 dòng trùng đã bỏ), speed layer khớp batch
các ngày 26, 27, 28/12, 1.279 cảnh báo đã đối soát hết, tỉ lệ xác nhận 86,6%.

## 4. Kiểm thử tải speed layer (29/12/2026)

`jobs/load_test.py` bơm sự kiện giá vào topic `test.price` theo bậc tốc độ tăng dần, đo số sự kiện đã chấm trong
ClickHouse, backlog, độ trễ `latency_sec` và RAM container (`docker stats`) mỗi 10 giây. Sự kiện dùng `sku_id` thật
(3.000 SKU có giá ngày gần nhất trong `price_batch_daily`), `event_id` uuid5 theo mã lần chạy, `ingest_source = 'test'`
và tiền tố `[LOADTEST <run_id>]` trong tên, nên không vào Bronze, Silver, dashboard hay `verify_alerts`. Tự dừng khi
backlog quá 60 giây hoặc RAM một container quá 90%.

```bash
cd crawler && source .venv/bin/activate
python -m jobs.load_test --dry-run                         # chỉ dựng sự kiện, không gửi
python -m jobs.load_test                                   # 50, 100, 200, 400, 800, 1600 ev/s, mỗi bậc 120 s
python -m jobs.load_test --rates 1000,2000 --step-seconds 60
python -m jobs.load_test --cleanup <run_id>                # xoá dòng test khỏi price_realtime, price_alerts
```

Kết quả lưu ở `logs/load_test_<run_id>.json`. Hai lần chạy ngày 29/12, crawler vẫn chạy thật, đã dọn dòng test:

| Lần | Mục tiêu (ev/s) | Chấm được (ev/s) | Trễ p50 / p95 / max (s) | RAM đỉnh price-stream / ClickHouse / Kafka | Kết quả |
| --- | ---: | ---: | --- | --- | --- |
| 1 | 50 | 54 | 6,5 / 11,1 / 13,1 | 79 / 64 / 61% | theo kịp |
| 1 | 100 | 109 | 6,1 / 10,2 / 12,0 | 79 / 67 / 70% | theo kịp |
| 1 | 200 | 218 | 5,6 / 10,5 / 11,6 | 80 / 66 / 65% | theo kịp |
| 1 | 400 | 410 | 5,7 / 10,3 / 11,7 | 80 / 72 / 61% | theo kịp |
| 1 | 800 | 500 | 41,6 / 74,3 / 82,6 | 81 / 72 / 70% | chạm trần, backlog tăng |
| 1 | 1.600 | 500 | 133 / 183 / 192 | 88 / 71 / 61% | dừng sau 50 s, backlog 63 s |
| 2 | 1.000 | 1.000 | 7,7 / 12,6 / 13,7 | 90 / 76 / 71% | theo kịp |
| 2 | 2.000 | – | 9,6 / 13,6 / 13,6 | 90 / 69 / 68% | dừng sau 10 s, RAM price-stream > 90% |

- Lần 1 (`20261229T031429Z`) chạy cấu hình thật: `maxOffsetsPerTrigger` 5.000 mỗi micro-batch 10 giây, nên trần là
  **500 sự kiện/giây**. Đây là giới hạn cấu hình, không phải tài nguyên: batch đầy 5.000 sự kiện xử lý trung bình
  0,75 giây. 265.991 sự kiện gửi, chấm đủ 265.991, xả backlog 204 giây.
- Lần 2 (`20261229T054019Z`) khởi động lại `price-stream` với `--max-offsets 50000`: **1.000 sự kiện/giây** vẫn theo
  kịp; giới hạn kế tiếp là RAM container `price-stream` (1,5 GB, JVM `-Xmx1g`), không phải CPU. Đo xong đã chạy lại
  `price-stream` với cấu hình cũ (lệnh ở README-4 mục 3).
- Tải thật của crawler: trung bình khoảng 3, phút cao nhất khoảng 15 sự kiện/giây.
- "Chấm được" ở bậc 1–4 nhỉnh hơn mục tiêu vì cửa sổ đo lùi 15 giây, lấn sang đầu bậc kế tiếp.
