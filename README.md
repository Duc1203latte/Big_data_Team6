# Big_data_Team6 — Hệ thống phát hiện bất thường giá và hàng giả đa sàn TMĐT

Bài tập lớn môn Lưu trữ và Xử lý Dữ liệu lớn. Thu thập giá sản phẩm từ 5 sàn TMĐT Việt Nam (Tiki, CellphoneS,
Hoàng Hà, FPT Shop, Thế Giới Di Động), đưa qua Kafka vào data lake trên HDFS (Bronze → Silver → Gold), phát hiện giá
bất thường theo kiến trúc Lambda (batch layer + speed layer), phục vụ qua ClickHouse và Redis.

## 1. Kiến trúc

```
Crawler 5 sàn ─► Kafka raw.price ─► Bronze (HDFS) ─► Silver (Delta) ─► Gold (Delta) ─► ClickHouse batch view
  (tmux)            │               kafka-to-bronze  └──── Airflow nightly_batch, 07:30 VN ───┘   price_batch_daily
     │              │
     ▼              └─► Speed layer price-stream (10 giây) ─► ClickHouse price_realtime, price_alerts
 landing/ (JSONL,                                          ─► Redis price:last, Kafka alerts.price
  bản dự phòng)
                                      ClickHouse ─► view price_serving ─► Grafana 4 trang (cổng 3000)
```

| Tầng | Công nghệ | Trạng thái trên máy chính |
| --- | --- | --- |
| Thu thập | Python (httpx), tmux | Chạy từ 01/11/2026: giá 30–60 phút/lần, toàn bộ + trang chi tiết mỗi đêm |
| Hàng đợi | Kafka 3.9 (KRaft, 1 broker) | Chạy. Topic `raw.price`, `raw.product`, `raw.review`, `alerts.price`, `dlq.invalid`, `test.price` |
| Bronze | HDFS 3.4 (1 NameNode, 2 DataNode, 2 bản sao) + Spark Structured Streaming | Chạy 24/7, ghi mỗi 5 phút, exactly-once |
| Silver | Delta Lake + Spark batch | Dựng lại mỗi đêm: bỏ trùng, chuẩn hoá, cờ chất lượng, tách bản ghi hỏng |
| Gold, batch layer | Delta Lake + Spark, Qdrant, ClickHouse | Mỗi đêm: ghép sản phẩm giữa các sàn, giá tham chiếu, thống kê ngày, batch view |
| Speed layer | Spark Structured Streaming | Chạy 24/7 từ 04/12: 3 luật giá bất thường, trễ p50 khoảng 8 giây, p95 12 giây |
| Lịch chạy đêm | Airflow 2.10 (DAG `nightly_batch`) | Thay cron từ 05/12 |
| Phục vụ | ClickHouse, Redis, Grafana | Chạy: view `price_serving` gộp batch và real-time, Grafana 4 trang (README-5) |

Hai nguyên tắc mọi tầng phải giữ:

- **Mọi job chạy lại được**: chạy 1 hay 5 lần trên cùng dữ liệu ra cùng kết quả, sập giữa chừng chỉ cần chạy lại.
- **Mọi mốc thời gian là UTC**: ngày UTC kết thúc lúc 07:00 sáng giờ VN. Chỉ đổi sang giờ VN khi hiển thị.

## 2. Tiến độ

| Tuần | Người | Nội dung | Tài liệu | Trạng thái |
| --- | --- | --- | --- | --- |
| 1 | thành viên 1 | Crawler 5 sàn | [`crawler/README.md`](crawler/README.md) | Xong 08/11 |
| 2 | thành viên 1 | Kafka, Bronze, Silver | [`README-2A`](crawler/README-2A.md), [`bronze_silver_schema`](crawler/docs/bronze_silver_schema.md) | Xong 10/11 |
| 3 | thành viên 2 | Gold, batch view, Airflow | [`README-3`](crawler/README-3.md), [`gold_schema`](crawler/docs/gold_schema.md), [`airflow/`](crawler/airflow/README.md) | Xong, chạy trên máy chính từ 04/12 |
| 4 | thành viên 3 | Speed layer, cảnh báo, đối soát đêm | [`README-4`](crawler/README-4.md) | Xong, chạy trên máy chính từ 04/12 |
| 5 | thành viên 4 | Serving, dashboard, kiểm thử tải, báo cáo chất lượng | [`README-5`](crawler/README-5.md), mục 4 dưới đây | Serving, dashboard, báo cáo chất lượng xong 26/12; kiểm thử tải xong 29/12 (README-5 mục 4) |

**Có trong đề xuất nhưng chưa ai làm (nhóm cần quyết làm tiếp hay ghi vào giới hạn của báo cáo):**
Shopee, Lazada; ảnh sản phẩm, nội dung đánh giá (topic `raw.review` trống; Silver product chỉ có số sao, số lượt đánh
giá, `seller_id` của Tiki); điểm rủi ro shop, đồ thị shop; Kafka nhiều bản sao (đang 1 broker).

**Mô hình ML: không làm** (chốt 28/12). Phát hiện bất thường chỉ dùng 3 luật thống kê (README-4,
[`gold_schema.md`](crawler/docs/gold_schema.md) mục 8). Isolation Forest, autoencoder LSTM, XGBoost đánh giá giả ghi
vào giới hạn và hướng phát triển của báo cáo.

## 3. Dữ liệu đang có (chốt hết 28/12/2026, lần chạy đêm 29/12)

| Dữ liệu | Vị trí | Số dòng, dung lượng |
| --- | --- | --- |
| `landing/` | máy chính, `crawler/landing/` | 6,5 GB JSONL, bản gốc của crawler (8.538.317 dòng giá tới hết 28/12) |
| Bronze | HDFS `/datalake/bronze` | 1,1 GB gzip (x2 bản sao), giữ thô; bản gộp file nhỏ `/datalake/bronze_compacted` 188 MB |
| Silver price / product | HDFS `/datalake/silver/{price,product}` | 8.538.074 / 25.985 (01/11 – 28/12), 854 MB; mỗi ngày, mỗi sàn khớp `landing/` |
| Gold | HDFS `/datalake/gold/*` | `product_master` 13.195 (477 sản phẩm có giá ở từ 2 sàn trở lên), `price_baseline` 15.283, `daily_price_stats` 41.580, `daily_price_spread` 13.984, `price_alerts` (bản lưu) |
| ClickHouse `bigdata` | máy chính, cổng 8123 | `price_batch_daily` 442.750, `price_realtime` 1,39 triệu (giữ 30 ngày), `price_alerts` 1.279 (đã đối soát hết, xác nhận 86,6%), view `price_serving`, `price_window_stats` |
| Redis | máy chính, cổng 6379 | `price:last:{master_id}` (521 khoá): giá mới nhất mỗi sàn của sản phẩm đã ghép |

Kết quả kiểm tra chất lượng dữ liệu: [`README-5`](crawler/README-5.md) mục 3.

- Schema: Silver [`bronze_silver_schema.md`](crawler/docs/bronze_silver_schema.md); Gold, ClickHouse, Redis
  [`gold_schema.md`](crawler/docs/gold_schema.md); bảng speed layer [`README-4`](crawler/README-4.md) mục 2.
- **Khoảng trống dữ liệu** (máy tắt, sàn chặn): ghi trong bảng `crawl_runs` (`crawler/state/crawler.db`), xem nhanh
  `python -m jobs.status --hours 24`. Lớn nhất (giờ VN): Tiki 14–15/11 (~40 giờ); cả hệ thống 03/12 09:12 – 04/12
  15:58, 08/12 12:50 – 20/12 23:05, 21/12 11:03 – 26/12 10:42, 28/12 09:34 – 18:03. `crawl_full` (trang chi tiết,
  `raw.product`) không chạy từ 08/12 tới 26/12.
  Khi tính trung bình, đừng coi khoảng trống là "giá không đổi".
- `ingest_source`: `replay` (nạp lại từ `landing/`, trước 15:28 UTC 09/11), `live` (crawler gửi thẳng), `test` (sự
  kiện tiêm thử, chỉ có trong bảng speed layer, **luôn lọc bỏ** khi hiển thị).

## 4. Phần của thành viên 4 (tuần 5)

**Trạng thái 29/12:** xong cả 4 việc: 1 và 2 (dashboard làm lại 26/12, bỏ trang *Shop và đánh giá*), 4
([`README-5`](crawler/README-5.md) mục 3), 3 (kiểm thử tải, 29/12, [`README-5`](crawler/README-5.md) mục 4).

Theo đề xuất mục 7 và 9. Mọi đầu vào đã có trong ClickHouse; tài liệu bắt buộc đọc: [`gold_schema.md`](crawler/docs/gold_schema.md)
mục 5–6 và [`README-4`](crawler/README-4.md) mục 2.

| Có sẵn | Mỗi dòng | Do ai ghi |
| --- | --- | --- |
| `price_batch_daily` | một SKU một ngày UTC: giá min/max/avg/median/last, giá gốc, `master_id`, danh mục, thương hiệu | `daily_stats` mỗi đêm |
| `serving_cutoff` | mốc cắt: batch phủ `[đầu, cutoff)`, real-time phủ `[cutoff, bây giờ)` | `daily_stats` |
| `daily_price_stats`, `daily_price_spread` | thống kê ngày theo SKU; chênh lệch giá giữa các sàn của cùng sản phẩm | `daily_stats` |
| `price_realtime` | một sự kiện giá đã chấm (giữ 30 ngày): `is_anomaly`, `anomaly_reason`, `latency_sec` | `price_stream` |
| `price_alerts` (đọc `FINAL`) | một cảnh báo: luật, điểm, `status` `new` → `confirmed` / `false_positive` sau đối soát đêm | `price_stream`, `verify_alerts` |
| `price_window_stats` (view) | một SKU x cửa sổ 1h/24h: trung vị, dao động, % đổi giá, số lần đổi giá | view |

**Việc cần làm:**

1. **View `price_serving`** (file `crawler/infra/clickhouse/init/03_serving.sql`): `price_batch_daily` với
   `date < cutoff`, `UNION ALL` `price_realtime` (lọc `ingest_source != 'test'`, `event_time >= cutoff`) gom theo
   `(date, platform, product_key, sku_id)` ra cùng cột giá. Đây là chỗ "gộp batch view và real-time view" của Lambda.
2. **Dashboard Grafana** (thêm service vào profile `serving` của `crawler/infra/docker-compose.yml`, plugin ClickHouse),
   4 trang theo đề xuất mục 9:
   - *Tổng quan thị trường*: số sản phẩm theo dõi, số sự kiện mỗi giờ, giá trung vị theo danh mục và sàn, chênh lệch
     giá giữa các sàn (`price_serving`, `daily_price_stats`, `daily_price_spread`).
   - *Cảnh báo giá bất thường*: cảnh báo mới nhất, chuỗi giá của sản phẩm được chọn kèm điểm bất thường, phân bố theo
     sàn, danh mục, luật, tỉ lệ `confirmed` (`price_alerts`, `price_realtime`, `price_window_stats`).
   - *Shop và đánh giá*: đề xuất cần điểm rủi ro shop, tỉ lệ đánh giá giả, đồ thị tài khoản; **chưa có** (mục 2).
     Hiện chỉ có trong Silver product: `rating_avg`, `rating_count`, phân bố sao, `review_count`, `sold_count`, và
     `seller_id` (chỉ Tiki). Nhóm chọn: bỏ trang này, hoặc làm bản rút gọn (phân bố sao, shop Tiki theo số cảnh báo).
   - *Sức khoẻ hệ thống*: sự kiện mỗi phút, độ trễ p50/p95 (`latency_sec`), số sự kiện lỗi, dung lượng HDFS.
3. **Kiểm thử tải** (xong 29/12): `python -m jobs.load_test` bơm vào `test.price` (không vào Bronze, Silver, dashboard)
   theo bậc tốc độ tăng dần, đo thông lượng, độ trễ, RAM. Cấu hình thật chịu 500 sự kiện/giây (trần
   `maxOffsetsPerTrigger`), nới trần chịu ít nhất 1.000 sự kiện/giây, giới hạn tiếp theo là RAM `price-stream`.
   Chi tiết [`README-5`](crawler/README-5.md) mục 4. Chốt với người giữ máy chính trước khi chạy lại trên máy chính.
4. **Báo cáo chất lượng dữ liệu**: tỉ lệ `dq_flags` và quarantine theo sàn, khoảng trống crawl, Silver khớp `landing/`
   theo ngày, đối soát speed layer với batch (`price_alerts.status`), độ chính xác ghép sản phẩm (`crawler/labeling/`).

**Làm trên máy riêng** với gói `clickhouse_YYYYMMDD.tar.gz` (mục 5): mọi bảng ClickHouse của máy chính, kể cả
real-time và cảnh báo, không cần Kafka hay Spark:

```bash
cd crawler/infra && docker compose --profile serving up -d && cd ..     # cần CLICKHOUSE_PASSWORD trong infra/.env
tar xzf clickhouse_20261205.tar.gz -C ~/data
bash infra/clickhouse/load_export.sh ~/data/clickhouse_20261205          # xoá bảng cũ, nạp lại, in số dòng
```

Đây là ảnh chụp lúc đóng gói: view `price_window_stats` tính theo `now()` nên vài giờ sau sẽ trống; khi phát triển,
thay `now()` bằng mốc cuối của dữ liệu. Xong thì đưa file SQL, cấu hình Grafana lên repo; bản chạy thật nằm trên máy
chính, đọc ClickHouse ở đó.

## 5. Lấy dữ liệu về máy riêng

HDFS chỉ mở cho máy chính. Máy chính đóng gói mỗi sáng (mục 7), người giữ máy chính tải lên
**Drive: https://drive.google.com/drive/folders/1Sr4t0evhgkbKsQN8cgKpmJM1x1eazA6G**

| File | Nội dung | Ai cần |
| --- | --- | --- |
| `silver_YYYYMMDD.tar.gz` (~600 MB) | Nguyên bảng Silver `price/`, `product/` (Delta) + `MANIFEST.txt` | Mọi người, chỉ cần file mới nhất |
| `gold_YYYYMMDD.tar.gz` (~8 MB) | Nguyên các bảng Gold + `MANIFEST.txt` | Thành viên 3, 4 |
| `clickhouse_YYYYMMDD.tar.gz` (~60 MB) | Mọi bảng ClickHouse `bigdata` (mỗi bảng một file Parquet, đọc được cả bằng pandas) + `MANIFEST.txt` | Thành viên 4 |
| `landing_YYYY-MM-DD.tar.gz` (~20 MB) | JSONL gốc của một ngày UTC | Ai cần bơm lại Kafka (`replay_producer`) |

```bash
mkdir -p ~/data && tar xzf silver_20261205.tar.gz -C ~/data     # Windows: tar -xzf ... -C D:\data
```

Giữ nguyên cấu trúc thư mục, **không** xoá hay chép riêng file trong `_delta_log/`. File mới về thì xoá thư mục cũ rồi
giải nén lại. Đọc **dưới dạng Delta**, không đọc thẳng `.parquet` (sẽ ra dòng trùng):

```python
from datetime import date
from deltalake import DeltaTable                     # pip install deltalake pyarrow pandas
df = DeltaTable("data/silver_20261205/price").to_pandas(
    filters=[("date", "=", date(2026, 12, 1)), ("platform", "=", "tiki")])
```

Spark 3.5: `spark.read.format("delta").load(...)` với package `io.delta:delta-spark_2.12:3.3.2`.

## 6. Cài đặt (dựng toàn bộ trên một máy)

Môi trường: Windows + WSL2 Ubuntu (bật systemd), Docker Engine trong Ubuntu, Python 3.11. Cần khoảng **10 GB RAM**
cho WSL (`.wslconfig`: `memory=10GB`, `swap=4GB`).

```bash
git clone https://github.com/Duc1203latte/Big_data_Team6.git && cd Big_data_Team6/crawler
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pytest -q
cp .env.example .env && cp infra/.env.example infra/.env     # infra/.env: đổi CLICKHOUSE_PASSWORD

docker build -t bigdata-spark:3.5.8-gold infra/spark           # image Spark có thư viện Gold
cd infra
docker compose --profile kafka up -d && bash kafka/create_topics.sh
docker compose --profile hdfs up -d && docker exec namenode hdfs dfsadmin -safemode wait && bash hdfs/init_dirs.sh
docker compose --profile spark up -d
docker compose --profile serving up -d                         # Qdrant, ClickHouse (tự tạo bảng), Redis
cd ..
bash spark/submit.sh --name kafka-to-bronze --detach --conf spark.cores.max=1 jobs/kafka_to_bronze.py
```

Tiếp theo: crawler (`crawler/README.md`, chạy trong tmux), dựng Silver và Gold lần đầu (README-3 mục 2), speed layer
(README-4 mục 3), Airflow (`crawler/airflow/README.md`).

## 7. Vận hành máy chính

| Việc | Lệnh (trong `crawler/`) |
| --- | --- |
| Tình trạng crawler | `python -m jobs.status --hours 24` |
| Bronze, speed layer | `docker logs --tail 5 kafka-to-bronze`, `docker logs --tail 5 price-stream` |
| Lịch chạy đêm, log từng job | Airflow UI http://localhost:8088 (DAG `nightly_batch`, trang Grid). Tài khoản `admin`, mật khẩu: `cat airflow/home/standalone_admin_password.txt` |
| Thử speed layer | `python -m jobs.inject_test_events` (36 sự kiện thử, in kết quả và độ trễ) |
| Đóng gói gửi nhóm | tự chạy cuối DAG; tay: `bash spark/export_for_team.sh` → `exports/` |
| Message crawler gửi Kafka lỗi | `python -m jobs.replay_producer --failed` |
| Dashboard | Grafana http://localhost:3000 (4 trang, README-5). Sửa dashboard: sửa `infra/grafana/gen_dashboards.py` rồi chạy lại |

Mỗi sáng: xem DAG xanh trong Airflow, tải file mới trong `crawler/exports/` lên Drive (từ Windows:
`\\wsl$\Ubuntu\home\<user>\projects\bigdata-crawler\crawler\exports`). `exports/` giữ 3 file Silver, 3 Gold, 3 ClickHouse, 7 landing.

**Tắt cụm lấy RAM** (crawler, Kafka vẫn chạy):

```bash
docker stop price-stream kafka-to-bronze
cd infra && docker compose stop spark-master spark-worker namenode datanode1 datanode2 qdrant clickhouse redis
```

**Bật lại:**

```bash
cd infra && docker compose --profile hdfs --profile spark --profile serving up -d
docker exec namenode hdfs dfsadmin -safemode wait
docker start kafka-to-bronze price-stream          # đọc tiếp từ checkpoint, không mất, không trùng
```

Kafka giữ `raw.price` 3 ngày: tắt dưới 3 ngày thì Bronze tự đuổi kịp. Đêm nào cụm tắt, task `check_cluster` của DAG
báo lỗi; bật cụm xong vào Airflow **Clear** lần chạy đó, các đêm lỡ được chạy bù lần lượt. Máy ngủ giữa lúc DAG chạy
thì lần chạy quá 4 giờ và bị đánh dấu lỗi: Clear lại các task chưa chạy.

**Tắt hẳn máy** (dừng theo thứ tự để crawler đóng file, Bronze đọc hết Kafka):

```bash
tmux send-keys -t crawler C-c; tmux send-keys -t crawl_full C-c   # đợi tới khi `pgrep -af jobs.crawl` không in gì
sleep 300                                       # đợi kafka-to-bronze chạy thêm một batch (5 phút)
docker stop price-stream kafka-to-bronze
docker stop grafana spark-worker spark-master qdrant clickhouse redis datanode1 datanode2 namenode kafka
systemctl --user stop airflow
```

Bật lại: `docker compose --profile kafka --profile hdfs --profile spark --profile serving up -d` (trong `infra/`), đợi
safemode tắt, `docker start kafka-to-bronze price-stream`, `systemctl --user start airflow`, rồi chạy lại **cả hai**
tiến trình crawler, mỗi cái một phiên tmux:

```bash
tmux new -s crawler      # source .venv/bin/activate && python -m jobs.crawl_hot --platform tiki --platform hoangha \
                         #   --platform fptshop --platform cellphones --platform tgdd   (bỏ lazada: bị chặn)
tmux new -s crawl_full   # source .venv/bin/activate && python -m jobs.crawl_full --daily-at 17:00
```

Tắt quá 3 ngày mà Bronze chưa đọc hết thì Kafka xoá phần chưa đọc ngay khi bật, `kafka-to-bronze` dừng với lỗi "Some
data may have been lost". Dữ liệu không mất (còn trong `landing/`); cách bù ghi ở đầu `crawler/jobs/kafka_to_bronze.py`.

ClickHouse chỉ giữ log nội bộ (`system.*_log`) 3–7 ngày, cấu hình ở `crawler/infra/clickhouse/config.d/system_logs.xml`
(từ 28/12; trước đó log không tự xoá, chiếm hơn 5 GB và làm ClickHouse hết RAM khi export). Đổi file này thì phải tạo
lại container (`docker stop price-stream`, `docker compose --profile serving up -d clickhouse`, đợi healthy,
`docker start price-stream`), rồi xoá các bảng `system.*_log_0` mà ClickHouse để lại.

**Không được:** xoá `/checkpoints` trên HDFS; sửa hay xoá `landing/`, `/datalake/bronze`; commit `landing/`,
`state/`, `logs/`, `exports/`, `.env`; `wsl --shutdown` khi crawler đang chạy; bật cron `nightly_batch.sh` cùng lúc
với Airflow. **Chỉ một crawler chạy thật** (máy chính): crawl song song dễ bị sàn chặn và sinh quan sát trùng.
