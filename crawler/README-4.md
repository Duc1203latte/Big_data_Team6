# Tuần 4: Speed layer và cảnh báo giá bất thường

README bàn giao cho tuần 5 (serving, dashboard, kiểm thử tải). Hợp đồng cột, khoá Redis, công thức 3 luật:
[`docs/gold_schema.md`](docs/gold_schema.md) (mục 5, 6, 8). Gold do batch layer dựng: [`README-3.md`](README-3.md).

## 1. Thành phần

```
Kafka raw.price ─┐                                   ┌─► ClickHouse price_realtime (mọi sự kiện có giá)
Kafka test.price ┴─► price_stream (Spark, 10 giây) ──┼─► ClickHouse price_alerts + Kafka alerts.price
                     normalize_price (như batch)     ├─► Kafka dlq.invalid (sự kiện lỗi)
                     Gold product_master, baseline   └─► Redis price:last:{master_id}, alert:last:*
                     Redis price:last (luật 2)
mỗi đêm: verify_alerts (Spark) ─► price_alerts: new -> confirmed / false_positive ─► HDFS /datalake/gold/price_alerts
```

| File | Việc |
| --- | --- |
| `jobs/price_stream.py` | Đọc `raw.price` và `test.price`, bỏ trùng `event_id` trong watermark 10 phút, chuẩn hoá bằng `common/normalize.py`, chấm 3 luật, ghi ClickHouse, Kafka, Redis |
| `common/anomaly_rules.py` | 3 luật đúng công thức `gold_schema.md` mục 8, đọc/ghi giá `price:last`, chống báo lặp. Hàm thuần, dùng chung cho stream và đối soát |
| `config/anomaly_rules.json` | Ngưỡng 3 luật, watermark, chu kỳ nạp lại Gold, chống báo lặp (JSON vì image Spark không có PyYAML) |
| `common/speed_io.py` | Client ClickHouse (HTTP, có tài khoản) và Redis (RESP) chỉ dùng thư viện chuẩn; script Lua "chỉ ghi khi mới hơn" cho `price:last` |
| `jobs/verify_alerts.py` | Mỗi đêm chấm lại cảnh báo `new` bằng Silver, Gold vừa dựng; lưu bản sao lên HDFS |
| `jobs/inject_test_events.py` | Tiêm 36 sự kiện giả vào `test.price`, đối chiếu kết quả, in số đo trễ |
| `infra/clickhouse/init/02_speed_layer.sql` | `price_realtime`, `price_alerts`, view `price_window_stats` |

## 2. Bảng và khoá cho tuần 5

Chi tiết cột: comment trong `02_speed_layer.sql`. Luôn đọc bằng `FINAL` (micro-batch chạy lại sau sự cố có thể
ghi trùng, ReplacingMergeTree gộp theo khoá). Mọi thời gian là UTC.

| Đối tượng | Mỗi dòng | Ghi chú cho serving |
| --- | --- | --- |
| `bigdata.price_realtime` | một sự kiện có giá đã chấm | Giữ 30 ngày (TTL), ngày cũ hơn xem `price_batch_daily`. `sku_id = ''` khi null (như `price_batch_daily`). `price_serving` = gom bảng này theo `(date, platform, product_key, sku_id)` với `event_time >= cutoff`, `UNION ALL` `price_batch_daily` với `date < cutoff` (`serving_cutoff`). **Lọc `ingest_source != 'test'`** |
| `bigdata.price_alerts` | một cảnh báo (`alert_id`) | `status`: `new` (speed layer), `confirmed` / `false_positive` (đối soát đêm). `anomaly_reason`: mã luật cách nhau dấu phẩy. Cảnh báo tiêm thử có `ingest_source = 'test'` |
| `bigdata.price_window_stats` (view) | một SKU x cửa sổ `1h` / `24h` tính tới hiện tại | `event_count`, `price_min/max/avg/median`, `price_range_pct` (dao động), `price_first/last`, `price_change_pct` (đầu -> cuối cửa sổ), `n_price_changes` (số lần đổi giá giữa hai sự kiện liên tiếp), `anomaly_count`; đã bỏ sự kiện test |
| Kafka `alerts.price` | JSON giống một dòng `price_alerts` | key `product_key`; cho ai muốn nhận cảnh báo theo luồng |
| Redis `price:last:{master_id}` | hash sàn -> `"giá\|ISO UTC"` | như `gold_schema.md` mục 6; speed layer và `daily_stats` chỉ ghi khi mới hơn |
| HDFS `/datalake/gold/price_alerts` | như `price_alerts` (Delta, partition `date`) | bản lưu lâu dài trên kho phân tán, có trong `gold_YYYYMMDD.tar.gz` |

**Chống báo lặp:** `price_realtime.is_anomaly` đánh dấu từng sự kiện, nhưng `price_alerts` chỉ có dòng mới khi
cùng SKU có luật chưa báo, hoặc giá đổi thêm >= 5% so với lần báo trước, trong 24 giờ (`alert_cooldown`).
Ước lượng trên Silver ngày 01/12 (luật 1, 3): 3.150 / 174.468 sự kiện bất thường (1,8%), 195 SKU, khoảng 200
cảnh báo/ngày (bản đầu của nhánh speed layer ra 25.134 sự kiện, 99% do luật khuyến mãi ảo sai công thức).

## 3. Chạy trên máy chính

Cần trước: cụm (Kafka, HDFS, Spark, `kafka-to-bronze`) và profile `serving` (README-3 mục 2), Gold đã dựng.
Gold chưa có thì `price_stream` vẫn chạy nhưng chỉ ghi `price_realtime`, không chấm luật (log báo).

```bash
cd crawler
bash infra/kafka/create_topics.sh                  # thêm topic test.price (chạy lại an toàn)
# Bảng speed layer: tự tạo nếu volume clickhouse còn trống; volume đã có dữ liệu thì chạy tay:
docker exec -i clickhouse clickhouse-client -u bigdata --password "$(grep ^CLICKHOUSE_PASSWORD= infra/.env | cut -d= -f2-)" \
    --multiquery < infra/clickhouse/init/02_speed_layer.sql

# Chạy 24/7, tự bật lại khi WSL khởi động. Local mode: không lấy executor của worker.
bash spark/submit.sh --name price-stream --detach --ui-port 4043 --mem 1536m \
    --conf spark.master=local[2] --conf spark.driver.memory=1g jobs/price_stream.py
docker logs -f price-stream                       # mỗi micro-batch một dòng: số sự kiện, cảnh báo, trễ
```

| Tiến trình | Cổng Spark UI | RAM |
| --- | --- | --- |
| `kafka-to-bronze` | 4040 | executor 640 MB trên worker |
| `nightly-batch` (cron), DAG `nightly_batch` | 4042 | |
| `price-stream` | 4043 | container 1,5 GB (local mode) |
| `verify_alerts` (cron) | 4044 | container 1,5 GB, vài phút mỗi đêm |

- Lần đầu (chưa có checkpoint) đọc từ offset **mới nhất**, không chấm lại 3 ngày tồn trong `raw.price`.
  Sau đó đi theo checkpoint `/checkpoints/price_stream` trên HDFS (không xoá).
- Dừng lâu hơn 3 ngày (retention `raw.price`): chạy tiếp từ offset còn lại; phần mất đã có batch layer.
- Sự kiện cũ hơn watermark 10 phút (ví dụ `replay_producer --failed` gửi lại event ngày trước) bị bỏ ở speed
  layer: batch dựng lại từ Bronze là đủ.
- Đổi ngưỡng: sửa `config/anomaly_rules.json`, `docker restart price-stream`.

**Đối soát mỗi đêm:** đã có trong cả `spark/nightly_batch.sh` (cron, chỉ chạy khi ClickHouse bật và Gold đã có)
và DAG `nightly_batch` (task `verify_alerts` sau `daily_stats`). Chạy tay:
`bash spark/submit.sh --ui-port 4044 --mem 1536m jobs/verify_alerts.py`.

## 4. Kiểm tra bằng sự kiện tiêm thử (việc 8)

```bash
cd crawler && source .venv/bin/activate
python -m jobs.inject_test_events                 # tiêm, chờ tối đa 90 giây, in bảng đối chiếu (exit 1 nếu sai)
python -m jobs.inject_test_events --summary-only  # trễ p50/p95 theo nguồn, cảnh báo 24 giờ theo luật, trạng thái
```

| Nhóm | Sự kiện | Mong đợi |
| --- | --- | --- |
| `hist` | 10 điện thoại, giá giảm 70% so với trung vị 30 ngày | `HISTORY_DEVIATION_DOWN` |
| `fake` | 10 điện thoại có giá gốc: giá bán giữ nguyên, giá gốc nâng 1,5 lần | `FAKE_DISCOUNT` |
| `cheap` | 10 sản phẩm đã ghép có giá sàn khác trong 24 giờ: giá = 60% trung vị sàn khác | `CHEAPER_THAN_MARKET` (thường kèm luật 1) |
| `bad` | 6 điện thoại, giá x 1000 (> 2 tỉ) | không vào `price_realtime`, vào `dlq.invalid` (`PRICE_OUT_OF_RANGE`) |

Sự kiện tiêm đi qua topic riêng `test.price`: không vào Bronze, Silver, gói gửi nhóm; không ghi Redis.
Sản phẩm lấy từ `price_batch_daily`, nên cần `daily_stats` đã chạy và Redis có `price:last` (cho nhóm `cheap`).

## 5. Chỗ khác kế hoạch và bản đầu của nhánh `feat/speed-layer`

- `price_stream` chạy **Spark local mode** trong container riêng thay vì trên worker: worker 1536 MB chỉ đủ 2
  executor 640 MB, `kafka_to_bronze` đã giữ một; job streaming thứ hai giữ nốt executor còn lại thì lịch chạy
  đêm chờ mãi. Lưu trữ vẫn phân tán (checkpoint, Gold, bản sao cảnh báo trên HDFS); xử lý của speed layer
  nằm trong một JVM.
- Bỏ `alert_sink` (Spark job thứ hai đọc `alerts.price` ghi ClickHouse): `price_stream` ghi thẳng
  `price_alerts`, vẫn đẩy `alerts.price` cho bên khác. Bỏ `dlq_sink`: nó ghi vào `/datalake/quarantine/price`,
  bảng mà `rebuild_silver` ghi đè theo ngày; sự kiện lỗi vẫn vào quarantine qua Bronze và batch.
- Bỏ `build_gold_baseline.py` (ghi đè Gold của batch layer), `docker-compose.speed.yml` (ClickHouse, Redis thứ
  hai, không mật khẩu), tuỳ chọn `--merge-silver` (stream ghi vào Silver, trái Lambda).
- `price_window_stats` là view ClickHouse thay vì bảng do Spark ghi: bản đầu ghi đè thống kê mỗi micro-batch.

## 6. Lỗi còn biết

- `master_id` có thể đổi giữa các đêm (README-3 mục 6): khoá `price:last` của cụm cũ còn lại trong Redis tới khi
  bị ghi đè; cảnh báo lưu `product_key` nên không ảnh hưởng.
- `verify_alerts` dùng `price_baseline` mới nhất, đã gồm cả ngày có cảnh báo; giá bất thường kéo dài cả ngày ít
  làm lệch trung vị 30 ngày nhưng không phải bằng không.
- Luật 2 chỉ có tác dụng với sản phẩm đã ghép (khoảng 8% sản phẩm, 54% điện thoại).
- Đã chạy thử `price_stream` + `verify_alerts` trong image cụm với ClickHouse 25.8, Redis 7.4 thật (nguồn Kafka,
  Silver, Gold giả): bỏ trùng, 3 luật, Lua không ghi đè giá mới hơn, view cửa sổ, đối soát và bản sao Delta đều
  đúng. Test thuần: `pytest -q tests/test_speed_layer.py`.
- Chạy thật trên máy chính từ 04/12 18:00 VN: khoảng 150 sự kiện mỗi micro-batch 10 giây, trễ live p50 7,2 s,
  p95 11,7 s; 36/36 sự kiện tiêm đúng (trễ 6,6 s); khoảng 18 cảnh báo thật trong 5 phút đầu, phần lớn
  `HISTORY_DEVIATION_UP` (giá về lại giá niêm yết sau đợt giảm giá).
