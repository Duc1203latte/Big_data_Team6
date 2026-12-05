#!/usr/bin/env bash
# Nạp gói clickhouse_YYYYMMDD.tar.gz (do spark/export_for_team.sh tạo trên máy chính) vào ClickHouse máy riêng,
# để làm serving/dashboard (tuần 5) với dữ liệu thật mà không cần Kafka, Spark.
#
#   cd crawler/infra && docker compose --profile serving up -d       # cần CLICKHOUSE_PASSWORD trong infra/.env
#   tar xzf clickhouse_20261205.tar.gz -C ~/data
#   bash infra/clickhouse/load_export.sh ~/data/clickhouse_20261205   # chạy trong thư mục crawler/
#
# KHÔNG chạy trên máy chính: script xoá sạch bảng rồi nạp lại.
# Mỗi bảng: xoá sạch rồi nạp lại từ file Parquet cùng tên (chạy lại nhiều lần được). Bảng chưa có thì tạo từ
# infra/clickhouse/init/*.sql trước (mọi lệnh ở đó là IF NOT EXISTS).
# Dữ liệu là ảnh chụp lúc đóng gói: view price_window_stats tính theo now(), nên vài giờ sau cửa sổ 1h/24h trống.

set -euo pipefail
DIR="${1:?usage: bash infra/clickhouse/load_export.sh <thư mục clickhouse_YYYYMMDD đã giải nén>}"
CH_CONTAINER="${CH_CONTAINER:-clickhouse}"   # đổi khi chạy thử vào container khác
INIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/init"
[[ -f "$DIR/MANIFEST.txt" ]] || { echo "Không thấy $DIR/MANIFEST.txt" >&2; exit 1; }
[[ "$(docker inspect -f '{{.State.Running}}' "$CH_CONTAINER" 2>/dev/null)" == "true" ]] \
  || { echo "Container $CH_CONTAINER chưa chạy: cd infra && docker compose --profile serving up -d" >&2; exit 1; }

ch() {   # clickhouse-client trong container, dùng tài khoản của chính container
  docker exec -i "$CH_CONTAINER" sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' _ "$@"
}

for f in "$INIT_DIR"/*.sql; do
  ch --multiquery < "$f"
done

for f in "$DIR"/*.parquet; do
  t="$(basename "$f" .parquet)"
  ch -q "TRUNCATE TABLE bigdata.$t"
  ch -q "INSERT INTO bigdata.$t FORMAT Parquet" < "$f"
  echo "  $t: $(ch -q "SELECT count() FROM bigdata.$t") dong"
done
echo "Đối chiếu với $DIR/MANIFEST.txt:"
grep "dong$" "$DIR/MANIFEST.txt"
